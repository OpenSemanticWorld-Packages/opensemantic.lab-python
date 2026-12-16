import asyncio
import json
import socket
from uuid import NAMESPACE_URL, uuid5

from asyncua import Client

from opensemantic import compute_scoped_uuid
from opensemantic.core._model import Label
from opensemantic.lab import OpcUaDataChannel, OpcUaServer
from opensemantic.lab.v1 import OpcUaServer as OpcUaServer_v1

_UUID = uuid5(NAMESPACE_URL, "test-namespace-server")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def _run_server_and_inspect(**server_kwargs):
    """Start a server with one Double channel and collect what a client sees."""
    port = _free_port()
    url = f"opc.tcp://localhost:{port}"
    channel = OpcUaDataChannel(
        uuid=str(compute_scoped_uuid(_UUID, "ns=2;s=a")),
        node_id="ns=2;s=a",
        name="a",
        opcua_data_type="Double",
    )
    server = OpcUaServer(
        uuid=_UUID,
        name="NsServer",
        label=[Label(text="Server", lang="en")],
        url=url,
        data_channels=[channel],
        **server_kwargs,
    )
    result = {}

    async def get_value(params):
        return 1.5

    async def inspect():
        await asyncio.sleep(1)
        try:
            async with Client(url) as client:
                result["ns"] = {}
                for uri in (
                    "http://example.org",
                    "http://examples.freeopcua.github.io",
                ):
                    try:
                        result["ns"][uri] = await client.get_namespace_index(uri)
                    except ValueError:
                        result["ns"][uri] = None
                objects = client.nodes.objects
                children = await objects.get_children()
                names = [(await c.read_browse_name()).Name for c in children]
                result["names"] = names
                result["value"] = await client.get_node("ns=2;s=a").read_value()
        finally:
            await server.stop()

    async def run():
        await asyncio.gather(
            server.run_as_server(
                OpcUaServer.RunAsServerParams(get_channel_value_callback=get_value)
            ),
            inspect(),
        )

    asyncio.run(run())
    return result


def test_server_default_namespace_and_object():
    r = _run_server_and_inspect()
    assert r["ns"]["http://example.org"] == 2
    assert "MyObject" in r["names"]


def test_server_custom_namespace_and_object():
    uri = "http://examples.freeopcua.github.io"
    r = _run_server_and_inspect(namespace_uri=uri, object_name="NI9205")
    assert r["ns"][uri] == 2
    assert r["ns"]["http://example.org"] is None
    assert "NI9205" in r["names"]
    assert "MyObject" not in r["names"]
    assert r["value"] is not None


def test_v1_controller_has_namespace_fields():
    s = OpcUaServer_v1(
        name="x",
        label=[Label(text="x", lang="en")],
        namespace_uri="urn:a",
        object_name="B",
    )
    assert (s.namespace_uri, s.object_name) == ("urn:a", "B")


def test_namespace_fields_survive_json_roundtrip():
    s = OpcUaServer(
        name="x",
        label=[Label(text="x", lang="en")],
        namespace_uri="urn:a",
        object_name="B",
    )
    s2 = OpcUaServer(**json.loads(s.model_dump_json()))
    assert (s2.namespace_uri, s2.object_name) == (s.namespace_uri, s.object_name)
