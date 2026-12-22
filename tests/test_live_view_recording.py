"""Record toggle and callback chain handling in LiveDataToolView."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from opensemantic.lab._controller import ControllerMode
from opensemantic.lab.view import LiveDataToolView
from tests.test_client_stop import make_client


class StubArchiveDatabase:
    def __init__(self, tool_ids):
        self.tool_ids = list(tool_ids)
        self.created = 0
        self.flushed = 0
        self.fail_tools_list = False
        self.fail_flush = False
        self.tools_list_gate = None

    async def get_tools_list(self):
        if self.tools_list_gate is not None:
            await self.tools_list_gate.wait()
        if self.fail_tools_list:
            raise RuntimeError("tools list failed")
        return self.tool_ids

    async def create_tool(self, params):
        self.created += 1

    async def flush_buffer(self):
        self.flushed += 1
        if self.fail_flush:
            raise RuntimeError("flush failed")


def make_ctrl(auto_archive=False, with_db=True):
    ctrl = make_client("opc.tcp://127.0.0.1:4840")
    ctrl._mode = ControllerMode.client
    ctrl.auto_archive = auto_archive
    stub = None
    if with_db:
        stub = StubArchiveDatabase(
            [ctrl.get_osw_id()] + [d.get_osw_id() for d in ctrl.get_subdevices()]
        )
        ctrl.archive_database = stub
    return ctrl, stub


def make_view(ctrl, **kwargs):
    return LiveDataToolView(controllers=[ctrl], embeddable=True, **kwargs)


def test_auto_start_disabled():
    ctrl, _ = make_ctrl()
    ctrl.run_as_client = Mock()
    make_view(ctrl, auto_start_clients=False)
    ctrl.run_as_client.assert_not_called()


def test_record_toggle_initial_and_disabled():
    ctrl, _ = make_ctrl(auto_archive=True)
    assert make_view(ctrl, auto_start_clients=False)._record_toggle.value is True
    ctrl, _ = make_ctrl(with_db=False)
    assert make_view(ctrl, auto_start_clients=False)._record_toggle.disabled is True


def test_record_toggle_enables_and_disables():
    ctrl, stub = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    asyncio.run(view._apply_recording(True))
    assert ctrl.auto_archive is True
    asyncio.run(view._apply_recording(False))
    assert ctrl.auto_archive is False
    assert stub.flushed == 1


def spy_apply(view):
    calls = []
    original = view._apply_recording

    def spy(enable):
        calls.append(enable)
        return original(enable)

    view._apply_recording = spy
    return calls


async def drive_toggle(view, *values):
    """Change the widget while the loop runs, then await scheduled tasks."""
    for value in values:
        view._record_toggle.value = value
    current = asyncio.current_task()
    pending = [t for t in asyncio.all_tasks() if t is not current]
    await asyncio.gather(*pending)


def test_record_toggle_shows_real_state_after_enable_error():
    ctrl, stub = make_ctrl()
    stub.fail_tools_list = True
    view = make_view(ctrl, auto_start_clients=False)
    calls = spy_apply(view)
    asyncio.run(drive_toggle(view, True))
    assert calls == [True]
    # configure_auto_archive sets the flag before the failing call
    assert ctrl.auto_archive is True
    assert view._record_toggle.value is ctrl.auto_archive
    assert view._record_toggle.disabled is False


def test_record_toggle_shows_real_state_after_disable_error():
    ctrl, stub = make_ctrl(auto_archive=True)
    stub.fail_flush = True
    view = make_view(ctrl, auto_start_clients=False)
    calls = spy_apply(view)
    asyncio.run(drive_toggle(view, False))
    assert calls == [False]
    assert ctrl.auto_archive is False
    assert view._record_toggle.value is ctrl.auto_archive
    assert view._record_toggle.disabled is False


def test_record_toggle_second_change_does_not_overlap():
    ctrl, _ = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    calls = spy_apply(view)
    asyncio.run(drive_toggle(view, True, False))
    assert calls == [True]
    assert view._record_toggle.value is ctrl.auto_archive


def test_stop_live_keeps_other_view_chain():
    ctrl, _ = make_ctrl()
    original_callback = AsyncMock()
    ctrl._channel_datachange_notification_callback = original_callback
    view_a = make_view(ctrl, auto_start_clients=False)
    view_b = make_view(ctrl, auto_start_clients=False)
    channel = ctrl.data_channels[0]
    for view in (view_a, view_b):
        view._selected = [(ctrl, channel)]
    view_a._start_live()
    view_b._start_live()
    view_a._stop_live()
    params = SimpleNamespace(channel=channel, value=1.0, timestamp=None)
    asyncio.run(ctrl._channel_datachange_notification_callback(params))
    assert len(view_b._live_buffers) > 0
    assert len(view_a._live_buffers) == 0
    assert original_callback.await_count == 1
    view_b._stop_live()
    # A's inactive wrapper is back on top and still forwards to the original
    asyncio.run(ctrl._channel_datachange_notification_callback(params))
    assert original_callback.await_count == 2
    assert len(view_a._live_buffers) == 0
    view_a._start_live()
    view_a._stop_live()
    assert ctrl._channel_datachange_notification_callback is original_callback


def look(view):
    toggle = view._record_toggle
    return toggle.name, toggle.button_style


OFF = ("Record", "outline")
ON = ("● Recording", "solid")


def test_record_toggle_initial_look():
    ctrl, _ = make_ctrl()
    assert look(make_view(ctrl, auto_start_clients=False)) == OFF
    ctrl, _ = make_ctrl(auto_archive=True)
    assert look(make_view(ctrl, auto_start_clients=False)) == ON


def test_record_toggle_look_after_enable_and_disable():
    ctrl, _ = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    asyncio.run(drive_toggle(view, True))
    assert look(view) == ON
    asyncio.run(drive_toggle(view, False))
    assert look(view) == OFF
    assert view._record_toggle.button_type == "danger"


def test_record_toggle_look_during_call():
    ctrl, stub = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)

    async def run():
        stub.tools_list_gate = asyncio.Event()
        view._record_toggle.value = True
        for _ in range(5):
            await asyncio.sleep(0)
        during_enable = (view._record_toggle.name, view._record_toggle.disabled)
        stub.tools_list_gate.set()
        current = asyncio.current_task()
        await asyncio.gather(*[t for t in asyncio.all_tasks() if t is not current])
        # disable: flush waits on its own gate
        gate = asyncio.Event()

        async def slow_flush():
            await gate.wait()

        stub.flush_buffer = slow_flush
        view._record_toggle.value = False
        for _ in range(5):
            await asyncio.sleep(0)
        during_disable = (view._record_toggle.name, view._record_toggle.disabled)
        gate.set()
        await asyncio.gather(*[t for t in asyncio.all_tasks() if t is not current])
        return during_enable, during_disable

    during_enable, during_disable = asyncio.run(run())
    assert during_enable == ("Starting...", True)
    assert during_disable == ("Stopping...", True)
    assert look(view) == OFF


def test_record_toggle_look_matches_real_state_after_errors():
    ctrl, stub = make_ctrl()
    stub.fail_tools_list = True
    view = make_view(ctrl, auto_start_clients=False)
    asyncio.run(drive_toggle(view, True))
    assert ctrl.auto_archive is True
    assert look(view) == ON
    ctrl, stub = make_ctrl(auto_archive=True)
    stub.fail_flush = True
    view = make_view(ctrl, auto_start_clients=False)
    asyncio.run(drive_toggle(view, False))
    assert ctrl.auto_archive is False
    assert look(view) == OFF


def test_session_destroy_restores_callback():
    ctrl, _ = make_ctrl()
    original_callback = AsyncMock()
    ctrl._channel_datachange_notification_callback = original_callback
    view = make_view(ctrl, auto_start_clients=False)
    view._selected = [(ctrl, ctrl.data_channels[0])]
    view._start_live()
    view._on_session_destroyed(None)
    assert ctrl._channel_datachange_notification_callback is original_callback
    assert view._live_active is False
    assert view._periodic_callback is None


def test_session_destroy_below_other_view_only_forwards():
    ctrl, _ = make_ctrl()
    original_callback = AsyncMock()
    ctrl._channel_datachange_notification_callback = original_callback
    view_a = make_view(ctrl, auto_start_clients=False)
    view_b = make_view(ctrl, auto_start_clients=False)
    channel = ctrl.data_channels[0]
    for view in (view_a, view_b):
        view._selected = [(ctrl, channel)]
    view_a._start_live()
    view_b._start_live()
    view_a._on_session_destroyed(None)
    params = SimpleNamespace(channel=channel, value=1.0, timestamp=None)
    asyncio.run(ctrl._channel_datachange_notification_callback(params))
    assert len(view_a._live_buffers) == 0
    assert len(view_b._live_buffers) > 0
    assert original_callback.await_count == 1
    view_b._stop_live()
    assert view_b._live_wrappers == {}


def test_session_registers_destroy_and_refresh():
    import panel as pn
    from bokeh.document import Document
    from panel.io.state import set_curdoc

    ctrl, _ = make_ctrl()
    doc = Document()
    with set_curdoc(doc):
        view = make_view(ctrl, auto_start_clients=False)
        refresh = view._record_refresh
        assert refresh is not None and refresh.running
        assert refresh.period == 1000
        callbacks = list(doc.session_destroyed_callbacks)
        assert len(callbacks) == 1
        callbacks[0](None)
    assert view._record_refresh is None
    assert not refresh.running
    assert pn.state.curdoc is None


def test_no_session_no_refresh():
    ctrl, _ = make_ctrl()
    assert make_view(ctrl, auto_start_clients=False)._record_refresh is None


def test_refresh_shows_external_recording_change():
    ctrl, _ = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    calls = spy_apply(view)
    ctrl.auto_archive = True
    view._refresh_record_toggle()
    assert view._record_toggle.value is True
    assert look(view) == ON
    ctrl.auto_archive = False
    view._refresh_record_toggle()
    assert view._record_toggle.value is False
    assert look(view) == OFF
    assert calls == []
    assert view._record_toggle.disabled is False


def test_refresh_skips_disabled_toggle():
    ctrl, _ = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    view._record_toggle.disabled = True
    view._set_record_look("starting")
    ctrl.auto_archive = True
    view._refresh_record_toggle()
    assert view._record_toggle.value is False
    assert view._record_toggle.name == "Starting..."
