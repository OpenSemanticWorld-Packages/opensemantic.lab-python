"""stop() must end run_as_client while it connects or reconnects."""

import asyncio
import contextlib
import socket
import time
from uuid import NAMESPACE_URL, uuid5

from opensemantic import compute_scoped_uuid
from opensemantic.characteristics.quantitative.v1 import (
    Time,
    TimeUnit,
    Voltage,
    VoltageUnit,
)
from opensemantic.core.v1 import Label
from opensemantic.lab._controller import ControllerState
from opensemantic.lab.v1 import (
    OpcUaClientMode,
    OpcUaDataChannel,
    OpcUaDataType,
    OpcUaServer,
)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def make_client(url: str) -> OpcUaServer:
    server_uuid = uuid5(NAMESPACE_URL, "Stop Test Server")
    node_id = "ns=2;s=ai0"
    return OpcUaServer(
        uuid=server_uuid,
        name="Stop Test Server",
        label=[Label(text="Stop Test Server")],
        url=url,
        data_channels=[
            OpcUaDataChannel(
                uuid=compute_scoped_uuid(server_uuid, node_id),
                node_id=node_id,
                name="ai0",
                label=[Label(text="Voltage")],
                opcua_data_type=OpcUaDataType.Float,
                client_mode=OpcUaClientMode.Subscription,
                sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
                refresh_interval=Time(value=500, unit=TimeUnit.milli_second),
                characteristic=Voltage.get_cls_iri(),
                unit=VoltageUnit.volt,
            )
        ],
        auto_archive=False,
    )


def params_with_callback(client: OpcUaServer):
    async def on_change(_params) -> None:
        pass

    return type(client).RunAsClientParams(
        channel_datachange_notification_callback=on_change, auto_archive=False
    )


async def cancel(task: asyncio.Future) -> None:
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await task


def test_stop_while_reconnecting():
    # connection refused: the client loops in the 2 s pause
    async def run():
        client = make_client(f"opc.tcp://127.0.0.1:{free_port()}/")
        task = asyncio.ensure_future(client.run_as_client(params_with_callback(client)))
        try:
            await asyncio.sleep(2.5)
            t0 = time.monotonic()
            await client.stop()
            await asyncio.wait_for(task, timeout=10)
            return time.monotonic() - t0, client._state
        finally:
            await cancel(task)

    elapsed, state = asyncio.run(run())
    assert elapsed < 1.0
    assert state == ControllerState.stopped


def test_stop_state_stopped_when_flush_suspends():
    # stop() sets the event, then suspends in the flush while run_as_client
    # wakes from the pause and returns. stop() must not overwrite stopped.
    class SlowArchive:
        async def flush_buffer(self):
            await asyncio.sleep(0.5)

    async def run():
        client = make_client(f"opc.tcp://127.0.0.1:{free_port()}/")
        task = asyncio.ensure_future(client.run_as_client(params_with_callback(client)))
        try:
            await asyncio.sleep(2.5)
            client.archive_database = SlowArchive()
            await client.stop()
            await asyncio.wait_for(task, timeout=10)
            return client._state
        finally:
            await cancel(task)

    assert asyncio.run(run()) == ControllerState.stopped


def test_stop_while_connect_hangs():
    # the server accepts the TCP connection and never answers
    async def run():
        open_writers = []

        async def handler(_reader, writer):
            open_writers.append(writer)
            await asyncio.sleep(3600)

        port = free_port()
        server = await asyncio.start_server(handler, "127.0.0.1", port)
        client = make_client(f"opc.tcp://127.0.0.1:{port}/")
        seen_states = set()

        async def poll():
            while True:
                seen_states.add(client._state)
                await asyncio.sleep(0.01)

        poller = asyncio.ensure_future(poll())
        task = asyncio.ensure_future(client.run_as_client(params_with_callback(client)))
        try:
            await asyncio.sleep(1.0)
            t0 = time.monotonic()
            await client.stop()
            await asyncio.wait_for(task, timeout=10)
            return time.monotonic() - t0, client._state, seen_states
        finally:
            await cancel(task)
            await cancel(poller)
            for writer in open_writers:
                writer.close()
            server.close()

    elapsed, state, seen_states = asyncio.run(run())
    assert elapsed < 6.0
    assert ControllerState.connected not in seen_states
    assert state == ControllerState.stopped


def test_stop_on_fresh_controller():
    # never started: nothing to signal, stop() only sets the state
    ctrl = make_client("opc.tcp://127.0.0.1:1/")
    asyncio.run(ctrl.stop())
    assert ctrl._state == ControllerState.stopping


def test_stop_running_server():
    # run_as_server never creates a stop event
    async def wait_until_serving(port):
        for _ in range(100):
            try:
                _reader, writer = await asyncio.open_connection("127.0.0.1", port)
            except OSError:
                await asyncio.sleep(0.1)
                continue
            writer.close()
            return
        raise AssertionError("server did not start")

    async def run():
        port = free_port()
        server = make_client(f"opc.tcp://127.0.0.1:{port}/")
        task = asyncio.ensure_future(server.run_as_server())
        try:
            await wait_until_serving(port)
            await server.stop()
            await asyncio.wait_for(task, timeout=5)
        finally:
            await cancel(task)

    asyncio.run(run())
