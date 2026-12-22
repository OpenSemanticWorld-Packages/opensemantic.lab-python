"""Client app: config, recording control, offline sync and one event loop."""

import asyncio
import contextlib
import logging
import sys
import time

import httpx
import pytest
from oold.backend.auth import get_credential

from opensemantic.base import register_document_store, store_to_document_store
from opensemantic.base._controller_mixin import DataToolMixin
from opensemantic.lab._controller import ControllerState
from opensemantic.lab.client_app import ClientApp, ClientAppConfig, config_from_env
from tests.test_client_stop import free_port, make_client

PGRST_URL = "http://127.0.0.1:1/pgrst"

needs_server = pytest.mark.skipif(
    sys.platform != "win32",
    reason="OPC UA server tests unreliable on CI Linux/macOS",
)


def write_store(path, url="opc.tcp://127.0.0.1:4840/"):
    """Write a v1 server definition to an oold JSON file; return its IRI."""
    entity = make_client(url)
    entity.auto_archive = True
    entity.reset_opcua_connection_on_error = True
    store_to_document_store(register_document_store(path), [entity])
    return entity.get_iri()


def file_cfg(path, **kwargs):
    iri = write_store(path)
    return ClientAppConfig(server_iri=iri, document_store_path=str(path), **kwargs)


def pgrst_cfg(tmp_path, **kwargs):
    values = dict(
        opcua_url=f"opc.tcp://127.0.0.1:{free_port()}/",
        pgrst_url=PGRST_URL,
        pgrst_token="tok",
        offline_buffer_path=str(tmp_path / "b.sqlite"),
    )
    values.update(kwargs)
    return file_cfg(tmp_path / "store.json", **values)


class StubArchive:
    """Stands in for the PostgREST archive controller. Never contacts a TSDB."""

    def __init__(self, block_first_flush=False):
        self.block_first_flush = block_first_flush
        self.release = asyncio.Event()
        self.sync_started = 0
        self.sync_stopped = 0
        self.flushed = 0
        self.flush_running = False
        self.flush_completed = 0
        self.flush_cancelled = False

    async def start_offline_sync(self):
        self.sync_started += 1

    async def stop_offline_sync(self, timeout_s=10.0):
        self.sync_stopped += 1

    async def get_tools_list(self):
        return []

    async def create_tool(self, params):
        pass

    async def flush_buffer(self):
        self.flushed += 1
        if self.block_first_flush and self.flushed == 1:
            self.flush_running = True
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.flush_cancelled = True
                raise
            self.flush_completed += 1


@pytest.fixture
def stub(monkeypatch):
    archive = StubArchive()
    archive.calls = []

    def fake_create(self, db, buffer_offline_location=None):
        archive.calls.append((db, buffer_offline_location))
        return archive

    monkeypatch.setattr(DataToolMixin, "create_archive_database", fake_create)
    return archive


async def wait_for(predicate, timeout_s):
    t0 = time.monotonic()
    while not predicate():
        if time.monotonic() - t0 > timeout_s:
            raise TimeoutError("condition not met")
        await asyncio.sleep(0.05)


@needs_server
def test_serve_answers_http_while_client_runs(tmp_path):
    async def run():
        opc_port = free_port()
        gui_port = free_port()
        url = f"opc.tcp://127.0.0.1:{opc_port}/"
        server = make_client(url)

        async def generate(_params):
            return time.monotonic() % 10

        server_task = asyncio.ensure_future(
            server.run_as_server(
                type(server).RunAsServerParams(get_channel_value_callback=generate)
            )
        )
        notifications = 0

        async def on_change(_params):
            nonlocal notifications
            notifications += 1

        cfg = file_cfg(tmp_path / "store.json", opcua_url=url, gui_port=gui_port)
        app = ClientApp(cfg, on_data_change=on_change)
        task = asyncio.ensure_future(app.serve())
        try:
            await wait_for(
                lambda: app.controller is not None
                and app.controller._state == ControllerState.connected,
                10,
            )
            async with httpx.AsyncClient() as http:
                response = await http.get(f"http://127.0.0.1:{gui_port}/", timeout=10)
            await wait_for(lambda: notifications > 0, 5)
            app.request_stop()
            await asyncio.wait_for(task, 15)
            return response.status_code, notifications, app.controller._state
        finally:
            for t in (task, server_task):
                if not t.done():
                    t.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await t
            with contextlib.suppress(Exception):
                await server.stop()

    status, notifications, state = asyncio.run(run())
    assert status == 200
    assert notifications > 0
    assert state == ControllerState.stopped


def test_config_from_env_overrides():
    cfg = config_from_env(
        ClientAppConfig(server_iri="Item:OSW1"),
        {"OSL_CLIENT_GUI_PORT": "5010", "OSL_CLIENT_RECORD_ON_START": "Yes"},
    )
    assert cfg.gui_port == 5010 and cfg.record_on_start is True
    assert cfg.server_iri == "Item:OSW1"


def test_config_from_env_does_not_change_defaults():
    defaults = ClientAppConfig()
    cfg = config_from_env(
        defaults,
        {
            "OSL_CLIENT_FLUSH_INTERVAL_S": "0.5",
            "OSL_CLIENT_WEBSOCKET_ORIGINS": " a.example:5006, ,b.example ",
        },
    )
    assert cfg.flush_interval_s == 0.5
    assert cfg.websocket_origins == ["a.example:5006", "b.example"]
    assert defaults.flush_interval_s == 5.0 and defaults.websocket_origins is None


def test_config_from_env_rejects_bad_bool():
    with pytest.raises(ValueError, match="OSL_CLIENT_RECORD_ON_START"):
        config_from_env(ClientAppConfig(), {"OSL_CLIENT_RECORD_ON_START": "ja"})


def test_config_from_env_rejects_bad_int():
    with pytest.raises(ValueError, match="OSL_CLIENT_GUI_PORT"):
        config_from_env(ClientAppConfig(), {"OSL_CLIENT_GUI_PORT": "5006x"})


def test_config_from_env_rejects_bad_float():
    with pytest.raises(ValueError, match="OSL_CLIENT_FLUSH_INTERVAL_S"):
        config_from_env(ClientAppConfig(), {"OSL_CLIENT_FLUSH_INTERVAL_S": "fast"})


@pytest.mark.parametrize(
    "cfg, match",
    [
        (ClientAppConfig(), "server_iri"),
        (ClientAppConfig(server_iri="Item:OSW1"), "document_store_path"),
        (
            ClientAppConfig(server_iri="Item:OSW1", source="osl"),
            "osl_credentials_path",
        ),
        (
            ClientAppConfig(
                server_iri="Item:OSW1", source="ftp", document_store_path="x"
            ),
            "source",
        ),
        (
            ClientAppConfig(
                server_iri="Item:OSW1", document_store_path="x", record_on_start=True
            ),
            "pgrst_url",
        ),
    ],
)
def test_validate_rejects(cfg, match):
    with pytest.raises(ValueError, match=match):
        cfg.validate()


def test_validate_requires_token(tmp_path):
    base = dict(server_iri="Item:OSW1", document_store_path="x", pgrst_url=PGRST_URL)
    with pytest.raises(ValueError, match="token"):
        ClientAppConfig(**base).validate()
    empty = tmp_path / "token"
    empty.write_text("\n")
    with pytest.raises(ValueError, match="token"):
        ClientAppConfig(**base, pgrst_token_file=str(empty)).validate()
    with pytest.raises(ValueError, match="token"):
        ClientAppConfig(**base, pgrst_token_file=str(tmp_path / "missing")).validate()


def test_validate_accepts_file_config():
    ClientAppConfig(server_iri="Item:OSW1", document_store_path="x").validate()


def test_load_controller_from_file_applies_overrides(tmp_path):
    cfg = file_cfg(tmp_path / "store.json", opcua_url="opc.tcp://127.0.0.1:1/")
    ctrl = ClientApp(cfg).load_controller()
    assert type(ctrl).__module__.startswith("opensemantic.lab.v1")
    assert str(ctrl.url) == "opc.tcp://127.0.0.1:1/"
    assert ctrl.auto_archive is False
    assert ctrl.reset_opcua_connection_on_error is False


def test_controller_is_none_before_start(tmp_path):
    assert ClientApp(file_cfg(tmp_path / "store.json")).controller is None


def test_start_with_pgrst_creates_archive_and_sync(tmp_path, stub):
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        started = stub.sync_started
        callback_set = (
            app.controller._channel_datachange_notification_callback
            == app._handle_data_change
        )
        # the credential store is a context variable of this task
        token = get_credential(PGRST_URL).token.get_secret_value()
        await app.stop()
        return started, callback_set, token

    started, callback_set, token = asyncio.run(run())
    assert started == 1
    assert callback_set
    assert token == "tok"
    assert app.controller.archive_database is stub
    db, offline_path = stub.calls[0]
    assert str(offline_path) == str(tmp_path / "b.sqlite")
    assert db.server.url == PGRST_URL
    assert stub.sync_stopped == 1
    assert app._client_task.done()
    assert app._flush_task.done() and not app._flush_task.cancelled()
    assert app.controller._state == ControllerState.stopped


def test_token_file_is_read(tmp_path, stub):
    token_file = tmp_path / "token"
    token_file.write_text("tok-from-file\n")
    app = ClientApp(
        pgrst_cfg(tmp_path, pgrst_token=None, pgrst_token_file=str(token_file))
    )

    async def run():
        await app.start()
        token = get_credential(PGRST_URL).token.get_secret_value()
        await app.stop()
        return token

    assert asyncio.run(run()) == "tok-from-file"


def test_set_recording(tmp_path, stub):
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        await app.set_recording(True)
        on = app.controller.auto_archive
        flushed = stub.flushed
        await app.set_recording(False)
        off = app.controller.auto_archive
        flushed_after = stub.flushed
        await app.stop()
        return on, off, flushed_after - flushed

    on, off, flushes = asyncio.run(run())
    assert on is True and off is False
    assert flushes >= 1


def test_set_recording_without_archive_raises(tmp_path):
    app = ClientApp(file_cfg(tmp_path / "store.json"))
    with pytest.raises(RuntimeError):
        asyncio.run(app.set_recording(True))


def test_periodic_flush(tmp_path, stub):
    app = ClientApp(pgrst_cfg(tmp_path, flush_interval_s=0.2))

    async def run():
        await app.start()
        await asyncio.sleep(1.0)
        flushed = stub.flushed
        await app.stop()
        return flushed

    assert asyncio.run(run()) >= 3


def test_periodic_flush_survives_errors(tmp_path, stub, caplog):
    calls = []

    async def failing_flush():
        calls.append(1)
        raise RuntimeError("flush failed")

    stub.flush_buffer = failing_flush
    app = ClientApp(pgrst_cfg(tmp_path, flush_interval_s=0.1))

    async def run():
        await app.start()
        await asyncio.sleep(0.5)
        await app.stop()

    asyncio.run(run())
    assert len(calls) >= 3
    assert "flush failed" in caplog.text


def test_stop_waits_for_running_flush(tmp_path, stub):
    stub.block_first_flush = True
    app = ClientApp(pgrst_cfg(tmp_path, flush_interval_s=0.1))

    async def run():
        await app.start()
        while not stub.flush_running:
            await asyncio.sleep(0.02)
        stop_task = asyncio.ensure_future(app.stop())
        await asyncio.sleep(0.3)
        stopped_early = stop_task.done()
        stub.release.set()
        await asyncio.wait_for(stop_task, 15)
        return stopped_early

    assert asyncio.run(run()) is False
    assert stub.flush_completed == 1
    assert not stub.flush_cancelled


def test_stop_is_idempotent(tmp_path, stub):
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        await app.stop()
        await app.stop()

    asyncio.run(run())
    assert stub.sync_stopped == 1


def test_on_data_change_errors_are_logged(tmp_path, caplog):
    async def failing(_params):
        raise RuntimeError("callback broke")

    app = ClientApp(file_cfg(tmp_path / "store.json"), on_data_change=failing)
    asyncio.run(app._handle_data_change(object()))
    assert "callback broke" in caplog.text


def test_token_never_logged(tmp_path, stub, caplog):
    caplog.set_level(logging.DEBUG)
    app = ClientApp(pgrst_cfg(tmp_path, pgrst_token="secret-token"))

    async def run():
        await app.start()
        await app.stop()

    asyncio.run(run())
    assert PGRST_URL in caplog.text
    assert "secret-token" not in caplog.text


def test_config_from_env_rejects_empty_offline_buffer_path():
    with pytest.raises(ValueError, match="OSL_CLIENT_OFFLINE_BUFFER_PATH"):
        config_from_env(ClientAppConfig(), {"OSL_CLIENT_OFFLINE_BUFFER_PATH": ""})


class TsdbDownArchive(StubArchive):
    """The TSDB is unreachable: ``get_tools_list`` raises, writes are kept."""

    def __init__(self):
        super().__init__()
        self.writes = 0

    async def get_tools_list(self):
        raise ConnectionError("TSDB unreachable")

    async def write_tool_channel_raw(self, params):
        self.writes += 1


@needs_server
def test_record_on_start_with_tsdb_down_still_connects(tmp_path, monkeypatch):
    archive = TsdbDownArchive()
    monkeypatch.setattr(
        DataToolMixin,
        "create_archive_database",
        lambda self, db, buffer_offline_location=None: archive,
    )

    async def run():
        url = f"opc.tcp://127.0.0.1:{free_port()}/"
        server = make_client(url)

        async def generate(_params):
            return time.monotonic() % 10

        server_task = asyncio.ensure_future(
            server.run_as_server(
                type(server).RunAsServerParams(get_channel_value_callback=generate)
            )
        )
        notifications = 0

        async def on_change(_params):
            nonlocal notifications
            notifications += 1

        app = ClientApp(
            pgrst_cfg(tmp_path, opcua_url=url, record_on_start=True),
            on_data_change=on_change,
        )
        try:
            await app.start()
            await wait_for(
                lambda: app.controller._state == ControllerState.connected, 10
            )
            await wait_for(lambda: notifications > 0, 5)
            return app.controller.auto_archive, app._serve_stop.is_set()
        finally:
            await app.stop()
            server_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await server_task
            with contextlib.suppress(Exception):
                await server.stop()

    recording, stop_requested = asyncio.run(run())
    assert recording is True
    assert archive.writes > 0
    assert stop_requested is False


def test_client_task_error_requests_stop(tmp_path, stub, monkeypatch, caplog):
    from opensemantic.lab.v1 import OpcUaServer

    async def failing_run_as_client(self, params=None):
        raise RuntimeError("client broke")

    monkeypatch.setattr(OpcUaServer, "run_as_client", failing_run_as_client)
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        await asyncio.sleep(0.05)
        requested = app._serve_stop.is_set()
        await app.stop()
        return requested

    assert asyncio.run(run()) is True
    assert "client broke" in caplog.text


def test_client_task_end_after_stop_does_not_request_stop(tmp_path, stub):
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        await app.stop()
        await asyncio.sleep(0.05)
        return app._serve_stop.is_set()

    assert asyncio.run(run()) is False


def test_rows_after_controller_stop_are_flushed(tmp_path, stub, monkeypatch):
    from opensemantic.lab.v1 import OpcUaServer

    events = []
    original_stop = OpcUaServer.stop

    async def stop_then_row(self):
        await original_stop(self)
        # a notification that arrives after the controller's stop flush
        events.append("row")

    monkeypatch.setattr(OpcUaServer, "stop", stop_then_row)

    async def flush():
        events.append("flush")

    async def stop_sync(timeout_s=10.0):
        events.append("stop_offline_sync")

    stub.flush_buffer = flush
    stub.stop_offline_sync = stop_sync
    app = ClientApp(pgrst_cfg(tmp_path))

    async def run():
        await app.start()
        await app.stop()

    asyncio.run(run())
    row = events.index("row")
    assert "flush" in events[row:]
    assert events[-1] == "stop_offline_sync"
    assert events.index("flush", row) < events.index("stop_offline_sync")
