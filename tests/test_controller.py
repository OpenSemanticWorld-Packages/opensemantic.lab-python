import asyncio
import sys
from uuid import NAMESPACE_URL, uuid5

import pytest

from opensemantic import compute_scoped_uuid
from opensemantic.characteristics.quantitative import Time, TimeUnit
from opensemantic.core._model import Label
from opensemantic.lab import OpcUaClientMode, OpcUaDataChannel, OpcUaServer
from opensemantic.lab._controller_logic import (
    calculate_queue_size,
    get_interval_ms,
    get_opcua_initial_value,
)
from opensemantic.lab.v1 import OpcUaDataChannel as OpcUaDataChannel_v1
from opensemantic.lab.v1 import OpcUaServer as OpcUaServer_v1

# Deterministic UUIDs for tests
_TEST_SERVER_UUID = uuid5(NAMESPACE_URL, "test-server")
_TEST_SUB_SERVER_UUID = uuid5(NAMESPACE_URL, "test-sub-server")
_TEST_INT_SERVER_UUID = uuid5(NAMESPACE_URL, "test-int-server")


# -- Controller logic tests --


def test_compute_scoped_uuid():
    parent = uuid5(NAMESPACE_URL, "server-a")
    child_a = compute_scoped_uuid(parent, "ns=2;s=Temperature")
    child_b = compute_scoped_uuid(parent, "ns=2;s=Pressure")
    assert child_a != child_b
    # Same input always gives same result
    assert compute_scoped_uuid(parent, "ns=2;s=Temperature") == child_a
    # Different parent gives different result for same node_id
    parent2 = uuid5(NAMESPACE_URL, "server-b")
    assert compute_scoped_uuid(parent2, "ns=2;s=Temperature") != child_a


def test_get_interval_ms_milliseconds():
    t = Time(value=1000, unit=TimeUnit.milli_second)
    assert get_interval_ms(t) == pytest.approx(1000.0)


def test_get_interval_ms_seconds():
    t = Time(value=1.5, unit=TimeUnit.second)
    assert get_interval_ms(t) == pytest.approx(1500.0)


def test_get_interval_ms_minutes():
    t = Time(value=2, unit=TimeUnit.minute)
    assert get_interval_ms(t) == pytest.approx(120000.0)


def test_get_interval_ms_none():
    assert get_interval_ms(None) is None


def test_get_opcua_initial_value():
    assert get_opcua_initial_value("Float") == 0.0
    assert get_opcua_initial_value("String") == ""
    assert get_opcua_initial_value("Int32") == 0
    assert get_opcua_initial_value("Boolean") is False


def test_calculate_queue_size():
    assert calculate_queue_size(1000, 100) == 10
    assert calculate_queue_size(1000, 0) == 101
    assert calculate_queue_size(1000, None) == 0


# -- OpcUaDataChannel tests --


def test_channel_requires_uuid():
    with pytest.raises(ValueError, match="uuid is required"):
        OpcUaDataChannel(
            node_id="ns=2;s=Temperature",
            name="Temperature",
        )


def test_channel_with_explicit_uuid():
    uid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Temperature"))
    ch = OpcUaDataChannel(
        uuid=uid,
        node_id="ns=2;s=Temperature",
        name="Temperature",
    )
    assert ch.uuid == str(uid)


def test_channel_get_osw_id():
    uid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Pressure"))
    ch = OpcUaDataChannel(
        uuid=uid,
        node_id="ns=2;s=Pressure",
        name="Pressure",
    )
    osw_id = ch.get_osw_id()
    assert osw_id.startswith("OSW")
    assert "-" not in osw_id


def test_channel_str():
    uid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Test"))
    ch = OpcUaDataChannel(
        uuid=uid,
        node_id="ns=2;s=Test",
        name="TestChannel",
        opcua_data_type="Float",
    )
    assert "TestChannel" in str(ch)


def test_channel_subchannels():
    sub = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Sub")),
        node_id="ns=2;s=Sub",
        name="SubChannel",
    )
    main = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Main")),
        node_id="ns=2;s=Main",
        name="MainChannel",
        subchannels=[sub],
    )
    assert len(main.subchannels) == 1
    assert main.subchannels[0].name == "SubChannel"


def test_channel_subchannels_as_iris():
    """Subchannels stored in the OSW backend are IRIs, not inline objects."""
    main = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Main")),
        node_id="ns=2;s=Main",
        name="MainChannel",
        subchannels=["Item:OSWaaa#OSWbbb"],
    )
    assert main.subchannels == ["Item:OSWaaa#OSWbbb"]


def test_server_resolves_subchannel_iris(server_with_channels):
    """A subchannel reference resolves to the channel object it points at."""
    server = server_with_channels
    press = server.get_channel_by_name("Pressure")
    assert server.get_channel_by_osw_id(press.osw_id) is press
    # The bare OSW<uuid> suffix resolves as well
    assert server.get_channel_by_osw_id(press.osw_id.split("#")[-1]) is press


def test_server_resolves_subchannel_iri_of_subdevice(server_with_channels):
    """Resolution spans the whole subdevice hierarchy."""
    server = server_with_channels
    sub_temp = server.get_channel_by_name("SubTemperature")
    assert server.get_channel_by_osw_id(sub_temp.osw_id) is sub_temp


def test_server_resolve_unknown_osw_id_raises(server_with_channels):
    with pytest.raises(ValueError):
        server_with_channels.get_channel_by_osw_id("Item:OSWaaa#OSWbbb")


def test_subchannel_references_roundtrip(server_with_channels):
    """Subchannel osw_ids survive serialization and still resolve on reload."""
    import json

    server = server_with_channels
    temp = server.get_channel_by_name("Temperature")
    press = server.get_channel_by_name("Pressure")
    temp.subchannels = [press.osw_id]

    reloaded = OpcUaServer(**json.loads(server.model_dump_json(exclude_none=True)))
    reloaded_temp = reloaded.get_channel_by_name("Temperature")
    assert reloaded_temp.subchannels == [press.osw_id]
    assert reloaded.get_channel_by_osw_id(reloaded_temp.subchannels[0]).name == (
        "Pressure"
    )


# -- Subobject ID tests --


def test_channel_osw_id_prefixed_by_server():
    """Channel osw_id gets server prefix when assigned to a server."""
    ch_uuid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Temperature"))
    ch = OpcUaDataChannel(
        uuid=ch_uuid,
        node_id="ns=2;s=Temperature",
        name="Temperature",
        opcua_data_type="Float",
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="TestServer",
        label=[Label(text="Test")],
        url="opc.tcp://localhost:48400",
        data_channels=[ch],
    )
    server_osw = server.get_osw_id()
    ch_base = f"OSW{str(ch_uuid).replace('-', '')}"
    assert server.data_channels[0].osw_id == f"{server_osw}#{ch_base}"


# -- OpcUaServer tests --


@pytest.fixture
def server_with_channels():
    channels = [
        OpcUaDataChannel(
            uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Temp")),
            node_id="ns=2;s=Temp",
            name="Temperature",
            opcua_data_type="Float",
            refresh_interval=Time(value=500, unit=TimeUnit.milli_second),
            sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
            client_mode=OpcUaClientMode.Subscription,
        ),
        OpcUaDataChannel(
            uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Press")),
            node_id="ns=2;s=Press",
            name="Pressure",
            opcua_data_type="Float",
            refresh_interval=Time(value=500, unit=TimeUnit.milli_second),
            sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
            client_mode=OpcUaClientMode.Subscription,
        ),
    ]
    sub_channels = [
        OpcUaDataChannel(
            uuid=str(compute_scoped_uuid(_TEST_SUB_SERVER_UUID, "ns=2;s=SubTemp")),
            node_id="ns=2;s=SubTemp",
            name="SubTemperature",
            opcua_data_type="Float",
        ),
    ]
    sub = OpcUaServer(
        uuid=_TEST_SUB_SERVER_UUID,
        name="SubDevice",
        label=[Label(text="Sub", lang="en")],
        url="opc.tcp://localhost:48401",
        data_channels=sub_channels,
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="MainDevice",
        label=[Label(text="Main", lang="en")],
        url="opc.tcp://localhost:48401",
        data_channels=channels,
        subdevices=[sub],
    )
    return server


def test_server_get_all_channels(server_with_channels):
    all_ch = server_with_channels.get_all_channels()
    assert len(all_ch) == 3


def test_server_get_subdevices(server_with_channels):
    subs = server_with_channels.get_subdevices()
    assert len(subs) == 1
    assert subs[0].name == "SubDevice"


def test_server_get_channel_owner(server_with_channels):
    all_ch = server_with_channels.get_all_channels()
    temp_ch = [c for c in all_ch if c.name == "Temperature"][0]
    sub_ch = [c for c in all_ch if c.name == "SubTemperature"][0]

    assert server_with_channels.get_channel_owner(temp_ch).name == "MainDevice"
    assert server_with_channels.get_channel_owner(sub_ch).name == "SubDevice"


def test_server_get_channel_owner_not_found(server_with_channels):
    unknown = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Unknown")),
        node_id="ns=2;s=Unknown",
        name="Unknown",
    )
    with pytest.raises(ValueError, match="not found"):
        server_with_channels.get_channel_owner(unknown)


def test_server_get_osw_id(server_with_channels):
    osw_id = server_with_channels.get_osw_id()
    assert osw_id.startswith("OSW")
    assert "-" not in osw_id


def test_server_get_iri(server_with_channels):
    iri = server_with_channels.get_iri()
    assert iri.startswith("Item:OSW")


def test_server_client_integration(server_with_channels):
    """Full integration: start server, connect client, exchange data."""
    channels = [
        OpcUaDataChannel(
            uuid=str(compute_scoped_uuid(_TEST_INT_SERVER_UUID, "ns=2;s=IntTest.Temp")),
            node_id="ns=2;s=IntTest.Temp",
            name="Temperature",
            opcua_data_type="Float",
            refresh_interval=Time(value=500, unit=TimeUnit.milli_second),
            sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
            client_mode=OpcUaClientMode.Subscription,
        ),
    ]

    server = OpcUaServer(
        uuid=_TEST_INT_SERVER_UUID,
        name="IntServer",
        label=[Label(text="Server", lang="en")],
        url="opc.tcp://localhost:48402",
        data_channels=channels,
    )
    client = OpcUaServer(
        uuid=_TEST_INT_SERVER_UUID,
        name="IntClient",
        label=[Label(text="Client", lang="en")],
        url="opc.tcp://localhost:48402",
        data_channels=channels,
    )

    received = []

    async def get_value(params):
        import random

        return random.uniform(20.0, 25.0)

    async def on_data_change(params):
        received.append((params.channel.name, params.value))

    async def timeout():
        await asyncio.sleep(5)
        await client.stop()
        await server.stop()

    async def delayed_client():
        await asyncio.sleep(1)  # let server start first
        await client.run_as_client(
            OpcUaServer.RunAsClientParams(
                channel_datachange_notification_callback=on_data_change,
            )
        )

    async def run():
        await asyncio.gather(
            server.run_as_server(
                OpcUaServer.RunAsServerParams(get_channel_value_callback=get_value)
            ),
            delayed_client(),
            timeout(),
        )

    asyncio.run(run())
    assert len(received) > 0, "No data changes received"


# -- v1 OpcUaDataChannel tests --


def test_v1_channel_subclasses_v1_model():
    from opensemantic.lab.v1._model import OpcUaDataChannel as OpcUaDataChannel_v1_model

    assert issubclass(OpcUaDataChannel_v1, OpcUaDataChannel_v1_model)


def test_v1_channel_not_subclass_of_v2_model():
    from opensemantic.lab._model import OpcUaDataChannel as OpcUaDataChannel_v2_model

    assert not issubclass(OpcUaDataChannel_v1, OpcUaDataChannel_v2_model)


def test_v2_channel_subclasses_v2_model():
    from opensemantic.lab._model import OpcUaDataChannel as OpcUaDataChannel_v2_model

    assert issubclass(OpcUaDataChannel, OpcUaDataChannel_v2_model)


def test_v2_channel_not_subclass_of_v1_model():
    from opensemantic.lab.v1._model import OpcUaDataChannel as OpcUaDataChannel_v1_model

    assert not issubclass(OpcUaDataChannel, OpcUaDataChannel_v1_model)


def test_v1_channel_requires_uuid():
    with pytest.raises(ValueError, match="uuid is required"):
        OpcUaDataChannel_v1(
            node_id="ns=2;s=V1Temp",
            name="V1Temperature",
        )


def test_v1_channel_with_explicit_uuid():
    uid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Temp"))
    ch = OpcUaDataChannel_v1(
        uuid=uid,
        node_id="ns=2;s=V1Temp",
        name="V1Temperature",
    )
    assert ch.uuid == str(uid)


def test_v1_channel_get_osw_id():
    uid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Press"))
    ch = OpcUaDataChannel_v1(
        uuid=uid,
        node_id="ns=2;s=V1Press",
        name="V1Pressure",
    )
    osw_id = ch.get_osw_id()
    assert osw_id.startswith("OSW")
    assert "-" not in osw_id


def test_v1_channel_subchannels():
    sub = OpcUaDataChannel_v1(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Sub")),
        node_id="ns=2;s=V1Sub",
        name="V1SubChannel",
    )
    main = OpcUaDataChannel_v1(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Main")),
        node_id="ns=2;s=V1Main",
        name="V1MainChannel",
        subchannels=[sub],
    )
    assert len(main.subchannels) == 1
    assert main.subchannels[0].name == "V1SubChannel"


def test_v1_channel_subchannels_as_iris():
    main = OpcUaDataChannel_v1(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Main")),
        node_id="ns=2;s=V1Main",
        name="V1MainChannel",
        subchannels=["Item:OSWaaa#OSWbbb"],
    )
    assert main.subchannels == ["Item:OSWaaa#OSWbbb"]


def test_v1_server_resolves_subchannel_iris():
    ch = OpcUaDataChannel_v1(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Press")),
        node_id="ns=2;s=V1Press",
        name="V1Pressure",
    )
    server = OpcUaServer_v1(
        uuid=_TEST_SERVER_UUID,
        name="V1Server",
        label=[Label(text="V1", lang="en")],
        url="opc.tcp://localhost:48402",
        data_channels=[ch],
    )
    assert server.get_channel_by_osw_id(ch.osw_id) is server.data_channels[0]


# -- v1 OpcUaServer tests --


def test_v1_server_subclasses_v1_model():
    from opensemantic.lab.v1._model import OpcUaServer as OpcUaServer_v1_model

    assert issubclass(OpcUaServer_v1, OpcUaServer_v1_model)


def test_v1_server_not_subclass_of_v2_model():
    from opensemantic.lab._model import OpcUaServer as OpcUaServer_v2_model

    assert not issubclass(OpcUaServer_v1, OpcUaServer_v2_model)


def test_v2_server_subclasses_v2_model():
    from opensemantic.lab._model import OpcUaServer as OpcUaServer_v2_model

    assert issubclass(OpcUaServer, OpcUaServer_v2_model)


def test_v2_server_not_subclass_of_v1_model():
    from opensemantic.lab.v1._model import OpcUaServer as OpcUaServer_v1_model

    assert not issubclass(OpcUaServer, OpcUaServer_v1_model)


def test_v1_server_get_all_channels():
    from opensemantic.core.v1._model import Label as Label_v1

    channels = [
        OpcUaDataChannel_v1(
            uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=V1Temp")),
            node_id="ns=2;s=V1Temp",
            name="V1Temperature",
            opcua_data_type="Float",
        ),
    ]
    server = OpcUaServer_v1(
        uuid=_TEST_SERVER_UUID,
        name="V1Server",
        label=[Label_v1(text="V1 Server", lang="en")],
        url="opc.tcp://localhost:48403",
        data_channels=channels,
    )
    assert len(server.get_all_channels()) == 1
    assert server.get_all_channels()[0].name == "V1Temperature"


def test_v1_server_has_async_methods():
    assert hasattr(OpcUaServer_v1, "run_as_client")
    assert hasattr(OpcUaServer_v1, "run_as_server")
    assert hasattr(OpcUaServer_v1, "read_channel")
    assert hasattr(OpcUaServer_v1, "write_channel")
    assert hasattr(OpcUaServer_v1, "stop")


# -- Auto-init archive database tests --


def test_auto_init_archive_from_storage_locations():
    from opensemantic.base import Database

    db = Database(name="test_archive", label=[Label(text="Archive")])
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="AutoInitServer",
        label=[Label(text="Server")],
        url="opc.tcp://localhost:48404",
        data_channels=[
            OpcUaDataChannel(
                uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=AutoCh")),
                node_id="ns=2;s=AutoCh",
                name="AutoChannel",
                opcua_data_type="Float",
            ),
        ],
        storage_locations=[db],
        auto_archive=True,
    )
    assert server.archive_database is not None
    assert server.archive_database.name == "test_archive"
    # Clean up the auto-created sqlite file
    import os

    db_path = server.archive_database.db_path
    if os.path.exists(db_path):
        os.unlink(db_path)


def test_auto_init_skipped_when_archive_set():
    from opensemantic.base import Database, LocalTimeSeriesDatabaseController

    db = Database(name="ignored", label=[Label(text="Ignored")])
    explicit_db = LocalTimeSeriesDatabaseController(
        name="explicit",
        label=[Label(text="Explicit")],
        db_path="./explicit.sqlite",
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="ExplicitServer",
        label=[Label(text="Server")],
        url="opc.tcp://localhost:48405",
        data_channels=[],
        storage_locations=[db],
        archive_database=explicit_db,
        auto_archive=True,
    )
    assert server.archive_database.name == "explicit"


# -- Typed read/write tests --


def test_typed_write_read_compact():
    """Write Temperature values, read back with defaults restored."""
    from opensemantic.base import LocalTimeSeriesDatabaseController
    from opensemantic.base._controller_mixin import TSDCMixin
    from opensemantic.characteristics.quantitative import (
        Temperature,
        TemperatureUnit,
    )

    ch_uuid = str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=TypedTemp"))
    ch = OpcUaDataChannel(
        uuid=ch_uuid,
        node_id="ns=2;s=TypedTemp",
        name="TypedTemp",
        opcua_data_type="Float",
        characteristic=Temperature.get_cls_iri(),
    )
    archive_db = LocalTimeSeriesDatabaseController(
        name="typed_test",
        label=[Label(text="Typed Test")],
        db_path="./typed_test.sqlite",
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="TypedServer",
        label=[Label(text="Server")],
        url="opc.tcp://localhost:48406",
        data_channels=[ch],
        archive_database=archive_db,
        auto_archive=True,
    )

    import datetime

    now = datetime.datetime.now(datetime.timezone.utc)

    async def _test():
        await archive_db.create_tool(
            TSDCMixin.CreateToolParams(tool_osw_id=server.get_osw_id())
        )
        await server.store_channel_data(
            server.StoreChannelDataParams(
                channel=server.data_channels[0],
                value=Temperature(value=300.0, unit=TemperatureUnit.kelvin),
                timestamp=now,
            )
        )
        results = await server.load_channel_data(
            server.LoadChannelDataParams(
                channel=server.data_channels[0],
                target_schema=Temperature,
            )
        )
        assert len(results) == 1
        t = results[0].value
        assert hasattr(t, "value")
        assert t.value == pytest.approx(300.0)

    asyncio.run(_test())

    import os

    if os.path.exists("./typed_test.sqlite"):
        os.unlink("./typed_test.sqlite")


def test_typed_write_full():
    """Write with include_defaults=True preserves type and unit."""
    from opensemantic.base import LocalTimeSeriesDatabaseController
    from opensemantic.characteristics.quantitative import Temperature

    ch = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=FullTemp")),
        node_id="ns=2;s=FullTemp",
        name="FullTemp",
        opcua_data_type="Float",
        characteristic=Temperature.get_cls_iri(),
    )
    archive_db = LocalTimeSeriesDatabaseController(
        name="full_test",
        label=[Label(text="Full Test")],
        db_path="./full_test.sqlite",
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="FullServer",
        label=[Label(text="Server")],
        url="opc.tcp://localhost:48407",
        data_channels=[ch],
        archive_database=archive_db,
    )

    import datetime

    from opensemantic.base._controller_mixin import TSDCMixin

    now = datetime.datetime.now(datetime.timezone.utc)

    async def _test():
        await archive_db.create_tool(
            TSDCMixin.CreateToolParams(tool_osw_id=server.get_osw_id())
        )
        await server.store_channel_data(
            server.StoreChannelDataParams(
                channel=server.data_channels[0],
                value=Temperature(value=300.0),
                timestamp=now,
            )
        )
        # Verify data stored and readable
        results = await server.load_channel_data(
            server.LoadChannelDataParams(
                channel=server.data_channels[0],
                target_schema=Temperature,
            )
        )
        assert len(results) == 1
        assert results[0].value.value == pytest.approx(300.0)

    asyncio.run(_test())

    import os

    if os.path.exists("./full_test.sqlite"):
        os.unlink("./full_test.sqlite")


# -- OPC UA + Archive integration test --
# Tests: server write -> client subscribe -> auto-archive -> read back.


def test_server_client_write_read_archive():
    """Write a value on server, verify client receives it and archives it."""
    from opensemantic.base import LocalTimeSeriesDatabaseController
    from opensemantic.base._controller_mixin import TSDCMixin

    ch = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=IntTemp")),
        node_id="ns=2;s=IntTemp",
        name="IntTemp",
        opcua_data_type="Float",
        client_mode=OpcUaClientMode.Subscription,
        sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
        refresh_interval=Time(value=500, unit=TimeUnit.milli_second),
    )

    archive_db = LocalTimeSeriesDatabaseController(
        name="int_test_archive",
        label=[Label(text="Integration Archive")],
        db_path="./int_test.sqlite",
    )

    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="int_server",
        label=[Label(text="Server")],
        url="opc.tcp://localhost:48510",
        data_channels=[ch],
    )

    client = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="int_client",
        label=[Label(text="Client")],
        url="opc.tcp://localhost:48510",
        data_channels=[ch],
        archive_database=archive_db,
        auto_archive=True,
    )

    received = {}

    async def get_value(params):
        return 23.0

    async def on_data_change(params):
        received["value"] = params.value
        received["channel"] = params.channel.node_id
        received["timestamp"] = params.timestamp

    async def run_test():
        from opensemantic.lab._controller import ControllerState

        # Wait for client to connect
        for _ in range(20):
            if client._state == ControllerState.connected:
                break
            await asyncio.sleep(0.5)

        # Write a value from server side
        await server.write_channel(
            OpcUaServer.WriteChannelParams(channel=ch, value=23.0)
        )

        # Read it from client side
        result = await client.read_channel(OpcUaServer.ReadChannelParams(channel=ch))
        assert result.value == 23.0

    async def timeout():
        await asyncio.sleep(8)
        await client.stop()
        await server.stop()

    async def main():
        await asyncio.gather(
            server.run_as_server(
                OpcUaServer.RunAsServerParams(
                    get_channel_value_callback=get_value,
                )
            ),
            client.run_as_client(
                OpcUaServer.RunAsClientParams(
                    channel_datachange_notification_callback=on_data_change,
                    auto_archive=True,
                )
            ),
            run_test(),
            timeout(),
        )

    asyncio.run(main())

    # Verify callback received data
    assert "value" in received, "No data change received"
    assert received["channel"] == "ns=2;s=IntTemp"

    # Verify archive has data
    async def check_archive():
        rows = await archive_db.read_tool_channel_raw(
            TSDCMixin.ReadToolChannelRawParams(tool_osw_id=client.get_osw_id())
        )
        assert len(rows) > 0, "No archived data found"
        assert rows[0]["data"]["value"] == 23.0

    asyncio.run(check_archive())

    import os

    if os.path.exists("./int_test.sqlite"):
        os.unlink("./int_test.sqlite")


@pytest.mark.skipif(
    sys.platform != "win32",
    reason="Server restart unreliable on CI Linux/macOS (port reuse timing)",
)
def test_client_auto_reconnect():
    """Client reconnects after server restart (issue #2)."""
    from opensemantic.lab._controller import ControllerState

    port = 48515
    url = f"opc.tcp://localhost:{port}"

    ch = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Reconnect")),
        node_id="ns=2;s=Reconnect",
        name="Reconnect",
        opcua_data_type="Float",
        refresh_interval=Time(value=200, unit=TimeUnit.milli_second),
        sampling_interval=Time(value=100, unit=TimeUnit.milli_second),
        client_mode=OpcUaClientMode.Subscription,
    )

    received_before = []
    received_after = []
    phase = {"current": "before"}

    async def get_value(params):
        return 42.0

    async def on_data_change(params):
        if phase["current"] == "before":
            received_before.append(params.value)
        else:
            received_after.append(params.value)

    async def run():
        server = OpcUaServer(
            uuid=_TEST_SERVER_UUID,
            name="reconnect_server",
            label=[Label(text="Server")],
            url=url,
            data_channels=[ch],
        )
        client = OpcUaServer(
            uuid=_TEST_SERVER_UUID,
            name="reconnect_client",
            label=[Label(text="Client")],
            url=url,
            data_channels=[ch],
        )

        # Start server
        server_task = asyncio.ensure_future(
            server.run_as_server(
                OpcUaServer.RunAsServerParams(get_channel_value_callback=get_value)
            )
        )
        await asyncio.sleep(1)

        # Start client
        client_task = asyncio.ensure_future(
            client.run_as_client(
                OpcUaServer.RunAsClientParams(
                    channel_datachange_notification_callback=on_data_change,
                )
            )
        )

        # Wait for data before restart
        await asyncio.sleep(3)
        assert len(received_before) > 0, "No data before server restart"

        # Stop only the server (client keeps its reconnect loop running)
        await server.stop()
        server_task.cancel()
        try:
            await server_task
        except (asyncio.CancelledError, Exception):
            pass

        # Restart server while client reconnect loop is running
        phase["current"] = "after"
        server_task = asyncio.ensure_future(
            server.run_as_server(
                OpcUaServer.RunAsServerParams(get_channel_value_callback=get_value)
            )
        )

        # Wait for server to start and client to reconnect
        await asyncio.sleep(15)

        # Cleanup
        client._state = ControllerState.stopped
        server._state = ControllerState.stopped
        client_task.cancel()
        server_task.cancel()
        for t in [client_task, server_task]:
            try:
                await t
            except (asyncio.CancelledError, Exception):
                pass

    asyncio.run(run())

    assert len(received_before) > 0, "No data before server restart"
    assert len(received_after) > 0, "Client did not reconnect after server restart"


# -- Typed write tests --


def _capture_raw_write(server):
    """Replace write_channel with a recorder and return the recorded list."""
    recorded = []

    async def fake_write_channel(params):
        recorded.append((params.channel.name, params.value))

    server.write_channel = fake_write_channel
    return recorded


def test_write_channel_typed_casts_to_integer_channel():
    """A converted Characteristic must be cast to int for integer channels.

    asyncua does not coerce: encoding a float into an Int32 variant raises
    "required argument is not an integer".
    """
    channel = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Duration")),
        node_id="ns=2;s=Duration",
        name="Duration",
        opcua_data_type="Int32",
        unit=TimeUnit.milli_second,
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="TestServer",
        label=[Label(text="Test")],
        url="opc.tcp://localhost:48400",
        data_channels=[channel],
    )
    recorded = _capture_raw_write(server)

    asyncio.run(
        server.write_channel_typed(
            OpcUaServer.WriteChannelParams(
                channel=server.data_channels[0],
                value=Time(value=5, unit=TimeUnit.minute),
            )
        )
    )

    assert recorded == [("Duration", 300000)]
    assert isinstance(recorded[0][1], int)


def test_write_channel_typed_keeps_float_for_float_channel():
    channel = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_TEST_SERVER_UUID, "ns=2;s=Seconds")),
        node_id="ns=2;s=Seconds",
        name="Seconds",
        opcua_data_type="Float",
        unit=TimeUnit.second,
    )
    server = OpcUaServer(
        uuid=_TEST_SERVER_UUID,
        name="TestServer",
        label=[Label(text="Test")],
        url="opc.tcp://localhost:48400",
        data_channels=[channel],
    )
    recorded = _capture_raw_write(server)

    asyncio.run(
        server.write_channel_typed(
            OpcUaServer.WriteChannelParams(
                channel=server.data_channels[0],
                value=Time(value=1.5, unit=TimeUnit.second),
            )
        )
    )

    assert recorded == [("Seconds", 1.5)]
    assert isinstance(recorded[0][1], float)
