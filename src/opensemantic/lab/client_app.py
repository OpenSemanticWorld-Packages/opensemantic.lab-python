"""OPC UA client app: one client, its TSDB recording and a live Panel GUI.

The asyncua client, the Panel server, the periodic flush and the offline sync
run in one asyncio event loop. Configure it with a ``ClientAppConfig`` built
from constants in a script; ``config_from_env`` applies ``OSL_CLIENT_*``
environment variables on top (for containers). There is no command line
interface.
"""

import asyncio
import dataclasses
import logging
import os
import signal
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, List, Mapping, Optional, Union

_logger = logging.getLogger(__name__)

PathLike = Union[str, Path]

ENV_PREFIX = "OSL_CLIENT_"
CLIENT_STOP_TIMEOUT_S = 10.0
OFFLINE_SYNC_STOP_TIMEOUT_S = 10.0

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


@dataclass
class ClientAppConfig:
    """Configuration of the client app. Not a pydantic model on purpose."""

    source: str = "file"
    """``"file"`` or ``"osl"``."""
    server_iri: Optional[str] = None
    """IRI of the server definition. Required."""
    document_store_path: Optional[PathLike] = None
    """oold JSON file. Required for ``"file"``."""
    osl_domain: str = "wiki-dev.open-semantic-lab.org"
    osl_credentials_path: Optional[PathLike] = None
    """``accounts.pwd.yaml``. Required for ``"osl"``."""
    opcua_url: Optional[str] = None
    """Replaces the ``url`` of the definition when set."""
    pgrst_url: Optional[str] = None
    """PostgREST base URL. None: no recording, the record toggle is disabled."""
    pgrst_token: Optional[str] = None
    """Bearer token."""
    pgrst_token_file: Optional[PathLike] = None
    """File that holds the token. Used when ``pgrst_token`` is None."""
    offline_buffer_path: PathLike = "buffered_data.sqlite"
    """SQLite buffer for rows while the PostgREST server is unreachable."""
    record_on_start: bool = False
    """Recording state at start. Applied by ``start()`` after the client task
    has started. When the TSDB is unreachable, recording stays on and the rows
    go to the offline buffer."""
    flush_interval_s: float = 5.0
    """Interval of the time-based flush of the memory buffer."""
    gui_address: str = "127.0.0.1"
    """``"0.0.0.0"`` in a container."""
    gui_port: int = 5006
    websocket_origins: Optional[List[str]] = None
    """Passed to ``pn.serve(websocket_origin=...)``."""
    title: Optional[str] = None
    """GUI title. None: the server ``name``."""

    def _token(self) -> Optional[str]:
        """Return the PostgREST token, from ``pgrst_token`` or the token file."""
        if self.pgrst_token is not None:
            return self.pgrst_token.strip() or None
        if self.pgrst_token_file is not None:
            try:
                text = Path(self.pgrst_token_file).read_text(encoding="utf-8")
            except OSError as e:
                raise ValueError(
                    f"pgrst_token_file cannot be read: {self.pgrst_token_file} ({e})"
                ) from e
            return text.strip() or None
        return None

    def validate(self) -> None:
        """Raise ``ValueError`` when the configuration is incomplete."""
        if not self.server_iri:
            raise ValueError("server_iri is required")
        if self.source == "file":
            if self.document_store_path is None:
                raise ValueError("document_store_path is required for source 'file'")
        elif self.source == "osl":
            if self.osl_credentials_path is None:
                raise ValueError("osl_credentials_path is required for source 'osl'")
        else:
            raise ValueError(f"source must be 'file' or 'osl', not {self.source!r}")
        if self.pgrst_url is not None and self._token() is None:
            raise ValueError(
                "pgrst_url is set, but neither pgrst_token nor pgrst_token_file "
                "gives a non-empty token"
            )
        if self.record_on_start and self.pgrst_url is None:
            raise ValueError("record_on_start requires pgrst_url")


def _parse_bool(name: str, value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise ValueError(
        f"{name} must be one of 1/true/yes/on or 0/false/no/off, not {value!r}"
    )


def _parse_int(name: str, value: str) -> int:
    try:
        return int(value.strip())
    except ValueError:
        raise ValueError(f"{name} must be an integer, not {value!r}") from None


def _parse_float(name: str, value: str) -> float:
    try:
        return float(value.strip())
    except ValueError:
        raise ValueError(f"{name} must be a number, not {value!r}") from None


def _parse_list(name: str, value: str) -> Optional[List[str]]:
    entries = [entry.strip() for entry in value.split(",")]
    entries = [entry for entry in entries if entry]
    return entries or None


def _parse_optional_str(name: str, value: str) -> Optional[str]:
    return value or None


def _parse_required_str(name: str, value: str) -> str:
    if not value.strip():
        raise ValueError(f"{name} must not be empty")
    return value


_PARSERS = {
    "record_on_start": _parse_bool,
    "flush_interval_s": _parse_float,
    "gui_port": _parse_int,
    "websocket_origins": _parse_list,
    "source": lambda name, value: value,
    "osl_domain": lambda name, value: value,
    "gui_address": lambda name, value: value,
    "offline_buffer_path": _parse_required_str,
}


def config_from_env(
    defaults: ClientAppConfig, environ: Mapping[str, str] = os.environ
) -> ClientAppConfig:
    """Return a copy of ``defaults`` with every set ``OSL_CLIENT_*`` variable.

    Bool values accept ``1/true/yes/on`` and ``0/false/no/off`` (any case).
    An empty value sets an optional field to None. Raises ``ValueError`` with
    the variable name for a value that does not parse.
    """
    changes = {}
    for field in dataclasses.fields(ClientAppConfig):
        name = ENV_PREFIX + field.name.upper()
        if name not in environ:
            continue
        parse = _PARSERS.get(field.name, _parse_optional_str)
        changes[field.name] = parse(name, environ[name])
    return dataclasses.replace(defaults, **changes)


class ClientApp:
    """Runs one OPC UA client, its TSDB recording and a Panel live GUI."""

    def __init__(
        self,
        config: ClientAppConfig,
        on_data_change: Optional[Callable[[Any], Awaitable[None]]] = None,
    ):
        self.config = config
        self.controller = None
        """The v1 ``OpcUaServer`` controller. None before ``start()``."""
        self._on_data_change = on_data_change
        self._archive = None
        self._client_task: Optional[asyncio.Future] = None
        self._flush_task: Optional[asyncio.Future] = None
        self._stop_task: Optional[asyncio.Future] = None
        self._flush_stop = asyncio.Event()
        self._serve_stop = asyncio.Event()

    def load_controller(self):
        """Load the v1 ``OpcUaServer`` from the document store file or OSL."""
        from opensemantic.base import load_controller
        from opensemantic.lab.v1 import OpcUaServer

        cfg = self.config
        if cfg.source == "osl":
            from osw.express import OswExpress

            OswExpress(cfg.osl_domain, cred_filepath=cfg.osl_credentials_path)
            ctrl = load_controller(OpcUaServer, cfg.server_iri)
        elif cfg.source == "file":
            ctrl = load_controller(
                OpcUaServer, cfg.server_iri, document_store_path=cfg.document_store_path
            )
        else:
            raise ValueError(f"source must be 'file' or 'osl', not {cfg.source!r}")
        if cfg.opcua_url is not None:
            ctrl.url = cfg.opcua_url
        ctrl.auto_archive = False
        # an archive error must not reconnect OPC UA
        ctrl.reset_opcua_connection_on_error = False
        return ctrl

    def _create_archive(self, ctrl):
        from oold.backend.auth import TokenCredential, set_credential
        from pydantic import SecretStr

        from opensemantic.base.v1 import Database, DatabaseServer
        from opensemantic.core.v1 import Label

        cfg = self.config
        set_credential(
            TokenCredential(iri=cfg.pgrst_url, token=SecretStr(cfg._token()))
        )
        db = Database(
            name="client_archive",
            label=[Label(text="Client archive")],
            server=DatabaseServer(
                name="pgrst", label=[Label(text="PostgREST")], url=cfg.pgrst_url
            ),
        )
        archive = ctrl.create_archive_database(
            db, buffer_offline_location=Path(cfg.offline_buffer_path)
        )
        if archive is None:
            raise RuntimeError(f"No archive database for {cfg.pgrst_url}")
        return archive

    async def _handle_data_change(self, params) -> None:
        if self._on_data_change is None:
            return
        try:
            await self._on_data_change(params)
        except Exception as e:
            _logger.exception("Error in on_data_change: %s", e)

    async def _flush_loop(self) -> None:
        # Never cancelled: flush_buffer clears the buffer before the insert,
        # and a cancel would skip the SQLite fallback and lose rows.
        while True:
            try:
                await asyncio.wait_for(
                    self._flush_stop.wait(), self.config.flush_interval_s
                )
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self.controller.flush_buffer()
            except Exception as e:
                _logger.error("Periodic flush failed: %s", e)

    async def start(self) -> None:
        """Load the controller, set up recording and start the client."""
        cfg = self.config
        cfg.validate()
        self.controller = ctrl = self.load_controller()
        if cfg.pgrst_url is not None:
            self._archive = self._create_archive(ctrl)
            ctrl.archive_database = self._archive
            await self._archive.start_offline_sync()
        _logger.info("Server IRI: %s", cfg.server_iri)
        _logger.info("OPC UA URL: %s", ctrl.url)
        if cfg.pgrst_url is not None:
            _logger.info("PostgREST URL: %s", cfg.pgrst_url)
            _logger.info("Offline buffer: %s", Path(cfg.offline_buffer_path).resolve())
        else:
            _logger.info("No PostgREST URL, recording is disabled")
        # Always start without recording: an enable error in run_as_client
        # would end the client before it connects.
        params = type(ctrl).RunAsClientParams(
            channel_datachange_notification_callback=self._handle_data_change,
            auto_archive=False,
        )
        self._client_task = asyncio.ensure_future(ctrl.run_as_client(params))
        self._client_task.add_done_callback(self._on_client_done)
        self._flush_task = asyncio.ensure_future(self._flush_loop())
        # run_as_client stores the callback before its first await. A view
        # created after this point wraps the app callback. Compare with the
        # callback itself: before run_as_client the private attribute of the
        # v1 model is the class-level PrivateAttr, not None.
        while (
            ctrl._channel_datachange_notification_callback != self._handle_data_change
            and not self._client_task.done()
        ):
            await asyncio.sleep(0.01)
        # Apply record_on_start here, not after the connect, so that start()
        # does not wait for an unreachable OPC UA server. run_as_client has
        # already set auto_archive False before it stored the callback, so it
        # does not overwrite the value set here.
        if cfg.record_on_start and not self._client_task.done():
            try:
                await self.set_recording(True)
            except Exception as e:
                # auto_archive stays True: rows go to the offline buffer
                _logger.error("Failed to start recording: %s", e)

    def _on_client_done(self, task: asyncio.Future) -> None:
        """Request a stop when the client ends with an error on its own."""
        if task.cancelled() or task.exception() is None:
            return
        if self._stop_task is not None or self._serve_stop.is_set():
            return
        _logger.error(
            "Client ended with an error, stopping: %s",
            task.exception(),
            exc_info=task.exception(),
        )
        self.request_stop()

    async def set_recording(self, enable: bool) -> None:
        """Start or stop recording to the TSDB."""
        ctrl = self.controller
        if ctrl is None or ctrl.archive_database is None:
            raise RuntimeError("Recording needs an archive database (pgrst_url)")
        await ctrl.configure_auto_archive(type(ctrl).AutoArchiveParams(enable=enable))

    def create_view(self):
        """Create a live view for one browser session."""
        from opensemantic.lab.view import LiveDataToolView

        return LiveDataToolView(
            controllers=[self.controller],
            title=self.config.title or self.controller.name,
            auto_start_clients=False,
        )

    async def stop(self) -> None:
        """Stop flush, client and offline sync. Safe to call more than once."""
        if self._stop_task is None:
            self._stop_task = asyncio.ensure_future(self._stop())
        await self._stop_task

    async def _stop(self) -> None:
        self._flush_stop.set()
        if self._flush_task is not None:
            await self._flush_task
        if self.controller is not None:
            try:
                await self.controller.stop()
            except Exception as e:
                _logger.error("Error while stopping the client: %s", e)
        if self._client_task is not None:
            try:
                await asyncio.wait_for(self._client_task, CLIENT_STOP_TIMEOUT_S)
            except asyncio.TimeoutError:
                _logger.warning(
                    "Client did not stop within %s s", CLIENT_STOP_TIMEOUT_S
                )
            except Exception as e:
                _logger.error("Client ended with an error: %s", e)
        if self._archive is not None:
            # rows that arrived after the controller's stop flush
            try:
                await self.controller.flush_buffer()
            except Exception as e:
                _logger.error("Final flush failed: %s", e)
            await self._archive.stop_offline_sync(timeout_s=OFFLINE_SYNC_STOP_TIMEOUT_S)

    def request_stop(self) -> None:
        """Request ``serve()`` to stop. Use ``loop.call_soon_threadsafe`` from
        a signal handler."""
        self._serve_stop.set()

    async def serve(self) -> None:
        """Start, serve the GUI until a stop is requested, then stop."""
        import panel as pn

        cfg = self.config
        server = None
        try:
            await self.start()
            server = pn.serve(
                lambda: self.create_view().panel(),
                address=cfg.gui_address,
                port=cfg.gui_port,
                websocket_origin=cfg.websocket_origins,
                show=False,
                start=False,
            )
            server.start()
            _logger.info("GUI at http://%s:%s/", cfg.gui_address, cfg.gui_port)
            await self._serve_stop.wait()
        finally:
            try:
                if server is not None:
                    await server.stop_async()
            finally:
                await self.stop()


def main(config: ClientAppConfig) -> None:
    """Run the client app until SIGINT or SIGTERM."""
    app = ClientApp(config)

    async def run() -> None:
        loop = asyncio.get_running_loop()
        stopping = False

        def on_signal() -> None:
            nonlocal stopping
            if stopping:
                return
            stopping = True
            _logger.info("Stop requested")
            app.request_stop()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, on_signal)
            except NotImplementedError:
                # Windows: no add_signal_handler on the event loop
                signal.signal(
                    sig, lambda _sig, _frame: loop.call_soon_threadsafe(on_signal)
                )
        await app.serve()

    asyncio.run(run())
