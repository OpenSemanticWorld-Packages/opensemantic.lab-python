"""Browser reproduction: one click on the Record toggle of LiveDataToolView.

Serves the view with ``pn.serve(..., start=False)`` in its own asyncio loop,
the same way ``ClientApp.serve()`` does, clicks the Record toggle once in
headless Chromium and records the browser state, the server widget state and
``ctrl.auto_archive`` for 4 s.

Variants:
- ``direct``: ``pn.serve`` of ``LiveDataToolView(...).panel()``
- ``direct_slow_db``: as ``direct``, ``get_tools_list`` takes 0.2 s
- ``client_app``: ``ClientApp.serve()`` with a stub controller source and
  archive, ``run_as_client`` and the flush loop running, ``get_tools_list``
  takes 0.2 s
"""

import asyncio
import socket
import threading
import time

import pytest

pytest.importorskip("playwright")

import panel as pn  # noqa: E402
from playwright.sync_api import sync_playwright  # noqa: E402

from opensemantic.base.view._channel_utils import _t  # noqa: E402
from opensemantic.lab.client_app import ClientApp, ClientAppConfig  # noqa: E402
from opensemantic.lab.v1 import OpcUaServer  # noqa: E402
from opensemantic.lab.view import LiveDataToolView  # noqa: E402
from tests.test_live_view_recording import make_ctrl  # noqa: E402

OBSERVE_SECONDS = 4.0
SAMPLE_INTERVAL = 0.25


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Timeline:
    def __init__(self):
        self.t0 = time.monotonic()
        self.lock = threading.Lock()
        self.lines = []

    def now(self) -> float:
        return time.monotonic() - self.t0

    def add(self, source: str, text: str) -> None:
        with self.lock:
            self.lines.append((self.now(), source, text))

    def dump(self) -> None:
        print("\n--- timeline (s since test start) ---")
        for t, source, text in sorted(self.lines, key=lambda line: line[0]):
            print(f"{t:7.3f}  {source:<8} {text}")


class LoopThread:
    """Run ``serve_coro_factory(stop_event)`` in a thread with its own loop."""

    def __init__(self, serve_coro_factory):
        self.serve_coro_factory = serve_coro_factory
        self.ready = threading.Event()
        self.loop = None
        self._stop = None
        self.error = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self._main())
        except Exception as e:  # reported by the test
            self.error = e
            self.ready.set()

    async def _main(self):
        self._stop = asyncio.Event()
        await self.serve_coro_factory(self._stop, self.ready)

    def start(self):
        self.thread.start()
        assert self.ready.wait(30), "GUI server did not start"
        assert self.error is None, self.error

    def stop(self):
        if self.loop is not None and self._stop is not None:
            self.loop.call_soon_threadsafe(self._stop.set)
        self.thread.join(30)


def direct_server(factory, port):
    async def serve(stop, ready):
        server = pn.serve(
            factory,
            address="127.0.0.1",
            port=port,
            websocket_origin=[f"127.0.0.1:{port}", f"localhost:{port}"],
            show=False,
            start=False,
        )
        server.start()
        ready.set()
        try:
            await stop.wait()
        finally:
            await server.stop_async()

    return LoopThread(serve)


def client_app_server(app, port):
    async def serve(stop, ready):
        task = asyncio.ensure_future(app.serve())

        async def wait_ready():
            # serve() logs the GUI address after server.start()
            while app.controller is None or app._client_task is None:
                await asyncio.sleep(0.05)
            await asyncio.sleep(0.5)
            ready.set()

        asyncio.ensure_future(wait_ready())
        await stop.wait()
        app.request_stop()
        await task

    return LoopThread(serve)


def watch_view(view, timeline, views):
    def on_change(*events):
        for event in events:
            timeline.add("watch", f"toggle.{event.name}: {event.old} -> {event.new}")

    view._record_toggle.param.watch(on_change, ["value", "disabled"])
    views.append(view)
    return view


@pytest.mark.parametrize("variant", ["direct", "direct_slow_db", "client_app"])
def test_record_toggle_single_click_in_browser(variant, monkeypatch):
    timeline = Timeline()
    ctrl, stub = make_ctrl()
    # Nothing listens on this port, run_as_client in client_app fails fast
    ctrl.url = f"opc.tcp://127.0.0.1:{free_port()}"
    tools_list_delay = 0.0 if variant == "direct" else 0.2

    original_tools_list = stub.get_tools_list

    async def tools_list():
        timeline.add("db", "get_tools_list start")
        if tools_list_delay:
            await asyncio.sleep(tools_list_delay)
        result = await original_tools_list()
        timeline.add("db", "get_tools_list end")
        return result

    stub.get_tools_list = tools_list

    async def start_offline_sync():
        pass

    async def stop_offline_sync(timeout_s=None):
        pass

    stub.start_offline_sync = start_offline_sync
    stub.stop_offline_sync = stop_offline_sync

    # Record every configure_auto_archive call, still run the real one
    calls = []
    original_configure = OpcUaServer.configure_auto_archive

    async def configure_spy(self, params):
        calls.append((params.enable, timeline.now()))
        timeline.add("ctrl", f"configure_auto_archive(enable={params.enable}) start")
        try:
            await original_configure(self, params)
        finally:
            timeline.add(
                "ctrl",
                f"configure_auto_archive(enable={params.enable}) end, "
                f"auto_archive={self.auto_archive}",
            )

    monkeypatch.setattr(OpcUaServer, "configure_auto_archive", configure_spy)

    views = []
    port = free_port()
    if variant == "client_app":
        config = ClientAppConfig(
            server_iri="Item:OSWtest",
            document_store_path="unused.json",
            pgrst_url="http://127.0.0.1:1",
            pgrst_token="token",
            gui_port=port,
            websocket_origins=[f"127.0.0.1:{port}", f"localhost:{port}"],
        )
        monkeypatch.setattr(ClientApp, "load_controller", lambda self: ctrl)
        monkeypatch.setattr(ClientApp, "_create_archive", lambda self, c: stub)
        original_create_view = ClientApp.create_view
        monkeypatch.setattr(
            ClientApp,
            "create_view",
            lambda self: watch_view(original_create_view(self), timeline, views),
        )
        server = client_app_server(ClientApp(config), port)
    else:

        def factory():
            view = LiveDataToolView(controllers=[ctrl], auto_start_clients=False)
            return watch_view(view, timeline, views).panel()

        server = direct_server(factory, port)

    server.start()
    samples = []
    click_time = None
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page()
            page.goto(f"http://127.0.0.1:{port}/", wait_until="networkidle")
            assert len(views) == 1
            view = views[0]
            record_label = _t("record", view.lang)
            live_label = _t("live", view.lang)

            page.locator(".bk-tab", has_text=live_label).first.click()
            button = page.get_by_role("button", name=record_label, exact=True)
            button.wait_for(state="visible", timeout=20000)

            def browser_state():
                return button.evaluate(
                    "el => ({active: el.classList.contains('bk-active'),"
                    " ariaPressed: el.getAttribute('aria-pressed'),"
                    " disabled: el.disabled})"
                )

            toggle = view._record_toggle
            timeline.add("browser", f"before click: {browser_state()}")
            timeline.add(
                "server",
                f"before click: value={toggle.value} disabled={toggle.disabled} "
                f"auto_archive={ctrl.auto_archive}",
            )
            click_time = timeline.now()
            timeline.add("browser", "click")
            button.click()
            end = time.monotonic() + OBSERVE_SECONDS
            while time.monotonic() < end:
                state = browser_state()
                samples.append((state, toggle.value, toggle.disabled))
                timeline.add(
                    "sample",
                    f"browser active={state['active']} "
                    f"aria={state['ariaPressed']} disabled={state['disabled']} | "
                    f"server value={toggle.value} disabled={toggle.disabled} | "
                    f"auto_archive={ctrl.auto_archive}",
                )
                page.wait_for_timeout(SAMPLE_INTERVAL * 1000)
            final_auto_archive = ctrl.auto_archive
            browser.close()
    finally:
        server.stop()
        print(f"\nvariant: {variant}")
        timeline.dump()
        print(f"configure_auto_archive calls (enable, t): {calls}")

    click_calls = [c for c in calls if c[1] >= click_time]
    state, value, disabled = samples[-1]
    assert len(click_calls) == 1, click_calls
    assert final_auto_archive is True
    assert value is True
    assert state["active"] is True
    assert disabled is False
    assert state["disabled"] is False
