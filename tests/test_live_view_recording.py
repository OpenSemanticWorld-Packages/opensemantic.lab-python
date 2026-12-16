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

    async def get_tools_list(self):
        return self.tool_ids

    async def create_tool(self, params):
        self.created += 1

    async def flush_buffer(self):
        self.flushed += 1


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


def test_record_toggle_reverts_on_error():
    ctrl, _ = make_ctrl()
    view = make_view(ctrl, auto_start_clients=False)
    ctrl.configure_auto_archive = AsyncMock(side_effect=ValueError("boom"))
    asyncio.run(view._apply_recording(True))
    assert view._record_toggle.value is False
    assert view._record_toggle.disabled is False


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
