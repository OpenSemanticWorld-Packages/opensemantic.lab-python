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
- ``client_app_live``: ``ClientApp.serve()`` against an in-process OPC UA
  server with 32 channels; in the browser all channels are selected and Live
  is switched on before the Record click, so notifications arrive and the
  periodic live plot update runs
- ``edge_live``: as ``client_app_live``, in the installed Microsoft Edge in
  a visible window, observed for 4 s with a screenshot of the toggle area
  per sample. Runs only with ``RUN_EDGE_BROWSER_TEST=1``. Screenshots go to
  the directory in ``EDGE_SHOT_DIR``, else to the pytest ``tmp_path``.

Result on 2026-12-17: no variant reproduces the bug (the browser kept the
toggle on in every run), so all variants pass.
"""

import asyncio
import datetime as dt
import os
import random
import re
import socket
import threading
import time
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest

pytest.importorskip("playwright")

import panel as pn  # noqa: E402
from playwright.sync_api import sync_playwright  # noqa: E402

from opensemantic import compute_scoped_uuid  # noqa: E402
from opensemantic.base.view._channel_utils import _t  # noqa: E402
from opensemantic.characteristics.quantitative.v1 import (  # noqa: E402
    Time,
    TimeUnit,
    Voltage,
    VoltageUnit,
)
from opensemantic.core.v1 import Label  # noqa: E402
from opensemantic.lab._controller import ControllerMode  # noqa: E402
from opensemantic.lab.client_app import ClientApp, ClientAppConfig  # noqa: E402
from opensemantic.lab.v1 import (  # noqa: E402
    OpcUaClientMode,
    OpcUaDataChannel,
    OpcUaDataType,
    OpcUaServer,
)
from opensemantic.lab.view import LiveDataToolView  # noqa: E402
from tests.test_live_view_recording import (  # noqa: E402
    StubArchiveDatabase,
    make_ctrl,
)

RECORDING_TEXT = _t("recording", "en")


def record_button(page, lang):
    """The record toggle in any of its labels (the label shows the state)."""
    labels = [_t(k, lang) for k in ("record", "recording", "starting", "stopping")]
    pattern = re.compile("^(" + "|".join(re.escape(x) for x in labels) + ")$")
    return page.get_by_role("button", name=pattern)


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
            live_label = _t("live", view.lang)

            page.locator(".bk-tab", has_text=live_label).first.click()
            button = record_button(page, view.lang)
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
            button_text = button.inner_text()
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
    assert button_text == RECORDING_TEXT


LIVE_OBSERVE_SECONDS = 6.0
EDGE_OBSERVE_SECONDS = 4.0
LIVE_SERVER_UUID = uuid5(NAMESPACE_URL, "Record Toggle Live Server")


def make_live_definition(url: str) -> OpcUaServer:
    """32 channels ai0..ai31, shaped like the NI 9205 server definition."""
    channels = []
    for i in range(32):
        node_id = f"ns=2;s=ai{i}"
        channels.append(
            OpcUaDataChannel(
                uuid=compute_scoped_uuid(LIVE_SERVER_UUID, node_id),
                node_id=node_id,
                name=f"ai{i}",
                label=[Label(text="Voltage")],
                opcua_data_type=OpcUaDataType.Double,
                client_mode=OpcUaClientMode.Subscription,
                sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
                refresh_interval=Time(value=1000, unit=TimeUnit.milli_second),
                characteristic=Voltage.get_cls_iri(),
                unit=VoltageUnit.volt,
            )
        )
    return OpcUaServer(
        uuid=LIVE_SERVER_UUID,
        name="Record Toggle Live Server",
        label=[Label(text="Record Toggle Live Server")],
        url=url,
        data_channels=channels,
        auto_archive=False,
    )


def opcua_server_thread(server_ctrl):
    async def serve(stop, ready):
        async def value(params):
            return random.uniform(-10.0, 10.0)

        task = asyncio.ensure_future(
            server_ctrl.run_as_server(
                OpcUaServer.RunAsServerParams(get_channel_value_callback=value)
            )
        )
        await asyncio.sleep(1.5)
        ready.set()
        await stop.wait()
        server_ctrl._state = None  # ends the server loop
        try:
            await asyncio.wait_for(task, 10)
        except Exception:
            task.cancel()

    return LoopThread(serve)


@pytest.mark.parametrize("variant", ["client_app_live", "edge_live"])
def test_record_toggle_single_click_with_live_data(variant, monkeypatch, tmp_path):
    # client_app_live does not reproduce the bug: passes in 3 of 3 runs on
    # 2026-12-17
    edge = variant == "edge_live"
    if edge and os.environ.get("RUN_EDGE_BROWSER_TEST") != "1":
        pytest.skip("opens an Edge window, set RUN_EDGE_BROWSER_TEST=1")
    observe_seconds = EDGE_OBSERVE_SECONDS if edge else LIVE_OBSERVE_SECONDS
    shot_dir = None
    if edge:
        stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        # screenshots go to EDGE_SHOT_DIR when set, else to tmp_path
        shot_root = Path(os.environ.get("EDGE_SHOT_DIR") or tmp_path)
        shot_dir = shot_root / f"run-{stamp}"
        shot_dir.mkdir(parents=True, exist_ok=True)
    timeline = Timeline()
    url = f"opc.tcp://127.0.0.1:{free_port()}"
    opcua = opcua_server_thread(make_live_definition(url))

    ctrl = make_live_definition(url)
    ctrl._mode = ControllerMode.client
    stub = StubArchiveDatabase(
        [ctrl.get_osw_id()] + [d.get_osw_id() for d in ctrl.get_subdevices()]
    )
    ctrl.archive_database = stub

    original_tools_list = stub.get_tools_list

    async def tools_list():
        timeline.add("db", "get_tools_list start")
        await asyncio.sleep(0.2)
        result = await original_tools_list()
        timeline.add("db", "get_tools_list end")
        return result

    async def start_offline_sync():
        pass

    async def stop_offline_sync(timeout_s=None):
        pass

    stub.get_tools_list = tools_list
    stub.start_offline_sync = start_offline_sync
    stub.stop_offline_sync = stop_offline_sync

    calls = []
    original_configure = OpcUaServer.configure_auto_archive

    async def configure_spy(self, params):
        if self is not ctrl:
            return await original_configure(self, params)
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
    live_runs = []

    def create_view(self):
        view = watch_view(original_create_view(self), timeline, views)
        original_update = view._update_live_plot

        def update_live_plot():
            n = sum(len(b) for b in view._live_buffers.values())
            live_runs.append((timeline.now(), n))
            timeline.add(
                "live",
                f"_update_live_plot: buffered={n} "
                f"fig_built={getattr(view, '_live_fig_built', False)} "
                f"toggle_id={id(view._record_toggle)}",
            )
            return original_update()

        view._update_live_plot = update_live_plot
        return view

    port = free_port()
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
    monkeypatch.setattr(ClientApp, "create_view", create_view)
    server = client_app_server(ClientApp(config), port)

    samples = []
    edge_table = []
    click_time = None
    final_auto_archive = None
    opcua.start()
    timeline.add("opcua", f"server started at {url}")
    try:
        server.start()
        with sync_playwright() as p:
            if edge:
                browser = p.chromium.launch(channel="msedge", headless=False)
                timeline.add("browser", f"Edge {browser.version}")
            else:
                browser = p.chromium.launch(headless=True)
            page = browser.new_page(viewport={"width": 1920, "height": 1080})
            page.on(
                "console",
                lambda msg: timeline.add("console", f"{msg.type}: {msg.text}"),
            )
            page.on("pageerror", lambda err: timeline.add("pageerror", str(err)))
            page.goto(f"http://127.0.0.1:{port}/", wait_until="networkidle")
            assert len(views) == 1
            view = views[0]
            live_label = _t("live", view.lang)

            page.locator(".bk-tab", has_text=live_label).first.click()
            timeline.add("browser", "Live tab opened")

            # Root checkbox of the channel tree, selectMode "hier" selects all.
            # The sidebar with the tree starts collapsed in headless Chromium.
            root_checkbox = page.locator(".wb-row .wb-checkbox").first
            if not root_checkbox.is_visible():
                page.locator(".left-navbar-button button").first.click()
                timeline.add("browser", "sidebar opened")
            root_checkbox.click()
            deadline = time.monotonic() + 15
            while not view._selected and time.monotonic() < deadline:
                page.wait_for_timeout(100)
            timeline.add("browser", f"channels selected: {len(view._selected)}")
            assert view._selected, "no channel selected"

            page.get_by_role("button", name=live_label, exact=True).click()
            timeline.add("browser", "Live toggle clicked")
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline and not (
                getattr(view, "_live_fig_built", False)
                and any(view._live_buffers.values())
            ):
                page.wait_for_timeout(100)
            assert getattr(view, "_live_fig_built", False) and any(
                view._live_buffers.values()
            )
            page.wait_for_timeout(3000)

            button = record_button(page, view.lang)

            def browser_state():
                return button.evaluate(
                    "el => ({active: el.classList.contains('bk-active'),"
                    " ariaPressed: el.getAttribute('aria-pressed'),"
                    " disabled: el.disabled,"
                    " color: getComputedStyle(el).backgroundColor,"
                    " classes: el.className,"
                    " parentClasses: (el.parentElement"
                    " ? el.parentElement.className"
                    " : 'host:' + el.getRootNode().host.className)})"
                )

            def toggle_shot(t_rel):
                box = button.bounding_box()
                clip = {
                    "x": max(box["x"] - 20, 0),
                    "y": max(box["y"] - 10, 0),
                    "width": box["width"] + 40,
                    "height": box["height"] + 20,
                }
                name = f"t{t_rel:+06.2f}s.png"
                page.screenshot(path=str(shot_dir / name), clip=clip)
                return name

            def toggle_shot_named(t_rel, suffix):
                name = toggle_shot(t_rel)
                new = name.replace(".png", f"-{suffix}.png")
                (shot_dir / name).replace(shot_dir / new)
                return new

            toggle_id = id(view._record_toggle)
            toggle = view._record_toggle
            timeline.add("browser", f"before click: {browser_state()}")
            timeline.add(
                "server",
                f"before click: value={toggle.value} disabled={toggle.disabled} "
                f"auto_archive={ctrl.auto_archive} toggle_id={toggle_id}",
            )
            click_time = timeline.now()
            if edge:
                state = browser_state()
                shot = toggle_shot_named(-0.01, "before")
                edge_table.append((-0.01, state, view._record_toggle.value, shot))
            timeline.add("browser", "Record click")
            button.click()
            end = time.monotonic() + observe_seconds
            while time.monotonic() < end:
                state = browser_state()
                if edge:
                    t_rel = timeline.now() - click_time
                    shot = toggle_shot(t_rel)
                    edge_table.append((t_rel, state, view._record_toggle.value, shot))
                toggle = view._record_toggle
                if id(toggle) != toggle_id:
                    timeline.add(
                        "server",
                        f"record toggle object changed: {toggle_id} -> {id(toggle)}",
                    )
                    toggle_id = id(toggle)
                samples.append((state, toggle.value, toggle.disabled))
                timeline.add(
                    "sample",
                    f"browser active={state['active']} "
                    f"aria={state['ariaPressed']} disabled={state['disabled']} | "
                    f"server value={toggle.value} disabled={toggle.disabled} | "
                    f"auto_archive={ctrl.auto_archive} toggle_id={id(toggle)}",
                )
                page.wait_for_timeout(SAMPLE_INTERVAL * 1000)
            final_auto_archive = ctrl.auto_archive
            button_text = button.inner_text()
            if edge:
                after_shot = toggle_shot_named(timeline.now() - click_time, "after")
                print(f"after-call screenshot: {shot_dir / after_shot}")
                # Diagnostic only: the look without the mouse over the button
                page.mouse.move(5, 500)
                page.wait_for_timeout(500)
                t_rel = timeline.now() - click_time
                state = browser_state()
                shot = toggle_shot_named(t_rel, "mouse-away")
                edge_table.append((t_rel, state, view._record_toggle.value, shot))
            browser.close()
    finally:
        server.stop()
        opcua.stop()
        print(f"\nvariant: {variant}")
        timeline.dump()
        print(f"configure_auto_archive calls (enable, t): {calls}")
        print(f"_update_live_plot runs: {len(live_runs)}")
        if edge:
            print(f"screenshots: {shot_dir}")
            print("t_after_click | bk-active | color | classes | parent | server")
            for t_rel, st, val, shot in edge_table:
                print(
                    f"{t_rel:6.2f} | {st['active']} | {st['color']} | "
                    f"{st['classes']} | {st['parentClasses']} | value={val} "
                    f"| {shot}"
                )

    click_calls = [c for c in calls if c[1] >= click_time]
    state, value, disabled = samples[-1]
    assert len(click_calls) == 1, click_calls
    assert final_auto_archive is True
    assert value is True
    assert state["active"] is True
    assert disabled is False
    assert state["disabled"] is False
    assert button_text == RECORDING_TEXT
