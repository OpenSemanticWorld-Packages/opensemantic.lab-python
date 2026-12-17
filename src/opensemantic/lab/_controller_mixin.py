"""Mixin classes for OPC UA controller methods.

OpcUaServerMixin inherits generic DataTool features (channel mgmt, archiving,
identity) from DataToolMixin and adds OPC UA-specific protocol logic.
"""

import asyncio
import datetime
import logging
from typing import Any, Awaitable, Callable, Optional
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from opensemantic.base._controller_mixin import DataToolMixin
from opensemantic.lab._controller_logic import (
    calculate_queue_size,
    get_interval_ms,
    get_opcua_initial_value,
    group_channels_by_interval,
)

_logger = logging.getLogger(__name__)

_OPCUA_UUID_NAMESPACE = UUID("35a708e3-aee9-44d7-abe7-fe3f85362def")

_FIRST_INTEGER_VARIANT_TYPE = 2  # SByte
_LAST_INTEGER_VARIANT_TYPE = 9  # UInt64


def _is_integer_data_type(opcua_data_type) -> bool:
    """True if the channel's OPC UA data type encodes as an integer.

    OpcUaDataType mirrors ua.VariantType, whose numbering is fixed by the OPC
    UA specification: SByte (2) through UInt64 (9) are the integer types, with
    Boolean below and Float/Double above. Resolved against asyncua rather than
    a hard-coded name list so it cannot drift from the encoder.
    """
    if opcua_data_type is None:
        return False
    from asyncua import ua

    name = getattr(opcua_data_type, "value", opcua_data_type)
    member = getattr(ua.VariantType, str(name), None)
    if member is None:
        return False
    return _FIRST_INTEGER_VARIANT_TYPE <= member.value <= _LAST_INTEGER_VARIANT_TYPE


class OpcUaDataChannelMixin:
    """Mixin for OpcUaDataChannel controller methods."""

    def __init__(self, **data):
        if "uuid" not in data:
            raise ValueError(
                "uuid is required for OpcUaDataChannel. It must be set explicitly "
                "or computed deterministically from a stable identifier.\n"
                "Examples:\n"
                "  # Scoped to a server (recommended):\n"
                "  from opensemantic import compute_scoped_uuid\n"
                "  uuid = compute_scoped_uuid(server_uuid, node_id)\n"
                "\n"
                "  # Or using the server URL as namespace:\n"
                "  from uuid import NAMESPACE_URL, uuid5\n"
                "  uuid = uuid5(uuid5(NAMESPACE_URL,\n"
                "    'opc.tcp://myserver:4840'), 'ns=2;s=Temp')\n"
                "\n"
                "  # Or from a fixed namespace\n"
                "  # (only if node_ids are globally unique):\n"
                "  uuid = uuid5(NAMESPACE_URL, node_id)\n"
            )
        if isinstance(data["uuid"], UUID):
            data["uuid"] = str(data["uuid"])
        if "osw_id" not in data:
            data["osw_id"] = f"OSW{data['uuid'].replace('-', '')}"
        super().__init__(**data)

    # get_osw_id() inherited from OswBaseModel via the model base class

    def __str__(self):
        return f"{self.name} ({self.opcua_data_type})"


class OpcUaServerMixin(DataToolMixin):
    """OPC UA-specific controller methods.

    Inherits generic DataTool features (channel mgmt, archiving, identity)
    from DataToolMixin. Adds OPC UA client/server lifecycle, read/write
    channel operations, subscriptions, and browsing.
    """

    # -- OPC UA-specific inner classes --

    class RunAsClientParams(BaseModel):
        channel_datachange_notification_callback: Optional[
            Callable[..., Awaitable[Any]]
        ] = None
        auto_archive: bool = False
        read_all_channels_on_startup: bool = False

    class RunAsServerParams(BaseModel):
        get_channel_value_callback: Optional[
            Callable[
                ["OpcUaServerMixin.GetChannelValueCallbackParams"],
                Awaitable[Any],
            ]
        ] = None
        """Async callback: (params) -> float | dict | Characteristic | None"""

    class WriteChannelParams(BaseModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)
        channel: Any = None
        value: Any = None
        set_source_timestamp: bool = False
        set_server_timestamp: bool = False

    class WriteChannelResult(BaseModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)
        channel: Any = None
        value: Any = None
        status_code: Any = None

    class ReadChannelParams(BaseModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)
        channel: Any = None

    class ReadChannelResult(BaseModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)
        channel: Any = None
        value: Any = None
        timestamp: Optional[datetime.datetime] = None

    class GetChannelValueCallbackParams(BaseModel):
        """Parameters passed to the server's value callback.

        The callback should return one of:
        - A raw scalar (float, int, str, bool) matching the channel's
          OPC UA data type
        - A dict with arbitrary structure (written as JSON to
          a String-typed channel)
        - A Characteristic instance (e.g. Temperature(value=23.5,
          unit=TemperatureUnit.Celsius)) - automatically converted
          to a raw value for the OPC UA channel
        - None to skip writing this cycle
        """

        model_config = ConfigDict(arbitrary_types_allowed=True)
        channel: Any = None
        """The OpcUaDataChannel being queried."""
        old_value: Any = None
        """The previous value written to this channel (raw scalar)."""
        timestamp: Optional[float] = None
        """Current loop timestamp (seconds, from event loop)."""
        old_timestamp: Optional[float] = None
        """Timestamp of the previous write."""

    class BrowseParams(BaseModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)
        node: Optional[Any] = None
        depth: int = 1
        print: bool = False

    # -- OPC UA-specific hook overrides --

    def _on_archive_error(self):
        from opensemantic.lab._controller import ControllerState

        if self.reset_opcua_connection_on_error:
            self._state = ControllerState.reset

    async def configure_auto_archive(self, params):
        from opensemantic.lab._controller import ControllerMode

        if self._mode != ControllerMode.client:
            raise ValueError("Auto archiving is only supported in client mode")
        await super().configure_auto_archive(params)

    async def stop(self):
        from opensemantic.lab._controller import ControllerState

        # Set before the flush so that a connect or reconnect in progress
        # sees the request. Not an Event when run_as_client has not started
        # (unassigned private attributes of v1 models are not their default).
        if isinstance(self._stop_requested, asyncio.Event):
            self._stop_requested.set()
        await super().stop()
        # run_as_client may have returned while the flush was suspended
        if self._state != ControllerState.stopped:
            self._state = ControllerState.stopping

    # -- OPC UA protocol methods --

    def _get_ua_data_value(
        self, channel, value, set_source_timestamp, set_server_timestamp
    ):
        from asyncua import ua

        source_timestamp = None
        server_timestamp = None
        variant_type = None
        if channel.opcua_data_type is not None:
            variant_type = ua.VariantType[channel.opcua_data_type.value]
        if set_source_timestamp:
            source_timestamp = datetime.datetime.now(datetime.timezone.utc)
        if set_server_timestamp:
            server_timestamp = datetime.datetime.now(datetime.timezone.utc)
        return ua.DataValue(
            Value=ua.Variant(value, variant_type),
            SourceTimestamp=source_timestamp,
            ServerTimestamp=server_timestamp,
        )

    async def write_channel(self, params):
        from asyncua import ua

        from opensemantic.lab._controller import ControllerMode

        value = self._get_ua_data_value(
            channel=params.channel,
            value=params.value,
            set_source_timestamp=params.set_source_timestamp,
            set_server_timestamp=params.set_server_timestamp,
        )
        if self._mode == ControllerMode.server and self._server is not None:
            await self._server.write_attribute_value(
                ua.NodeId.from_string(params.channel.node_id), value
            )
        elif self._mode == ControllerMode.client and self._client is not None:
            node = self._client.get_node(ua.NodeId.from_string(params.channel.node_id))
            await node.write_value(value)
        else:
            raise ValueError("No server or client available")
        return type(self).WriteChannelResult(
            channel=params.channel,
            value=params.value,
            status_code=ua.StatusCode(value=ua.status_codes.StatusCodes.Good),
        )

    async def write_channels(self, params):
        from asyncua import ua

        from opensemantic.lab._controller import ControllerMode

        soc = self._server if self._mode == ControllerMode.server else self._client
        if soc is None:
            raise ValueError("No server or client available")
        if not params:
            return []
        nodes = [soc.get_node(ua.NodeId.from_string(p.channel.node_id)) for p in params]
        values = [
            self._get_ua_data_value(
                p.channel, p.value, p.set_source_timestamp, p.set_server_timestamp
            )
            for p in params
        ]
        status_codes = await soc.write_values(nodes, values)
        return [
            type(self).WriteChannelResult(
                channel=p.channel, value=p.value, status_code=sc
            )
            for p, sc in zip(params, status_codes)
        ]

    async def read_channel(self, params):
        from asyncua import ua

        from opensemantic.lab._controller import ControllerMode

        if self._mode == ControllerMode.server and self._server is not None:
            node = self._server.get_node(ua.NodeId.from_string(params.channel.node_id))
        elif self._mode == ControllerMode.client and self._client is not None:
            node = self._client.get_node(ua.NodeId.from_string(params.channel.node_id))
        else:
            raise ValueError("No server or client available")
        dv = await node.read_data_value()
        return type(self).ReadChannelResult(
            channel=params.channel,
            value=dv.Value.Value,
            timestamp=dv.SourceTimestamp
            or dv.ServerTimestamp
            or datetime.datetime.now(datetime.timezone.utc),
        )

    async def read_channels(self, channels):
        from asyncua import ua

        from opensemantic.lab._controller import ControllerMode

        soc = self._server if self._mode == ControllerMode.server else self._client
        if soc is None:
            raise ValueError("No server or client available")
        if not channels:
            return []
        nodes = [soc.get_node(ua.NodeId.from_string(ch.node_id)) for ch in channels]
        results = await soc.read_attributes(nodes, ua.AttributeIds.Value)
        return [
            type(self).ReadChannelResult(
                channel=ch,
                value=dv.Value.Value,
                timestamp=dv.SourceTimestamp
                or dv.ServerTimestamp
                or datetime.datetime.now(datetime.timezone.utc),
            )
            for ch, dv in zip(channels, results)
        ]

    async def write_channel_typed(self, params):
        """Write a typed value to an OPC UA channel.

        Accepts a Characteristic instance (e.g. Temperature(24, Celsius)).
        - For numeric channels (Float, Int, etc.): converts to channel's
          unit if different, extracts .value as raw scalar.
        - For String channels: serializes the full Characteristic as JSON,
          enabling complex typed data transport.
        Warns on unit mismatch for numeric channels.
        """
        import json as _json

        value = params.value
        channel = params.channel
        opcua_type = getattr(channel, "opcua_data_type", None)
        # TODO: support custom OPC UA ExtensionObject types for native
        # typed data exchange, see
        # https://github.com/FreeOpcUa/opcua-asyncio/discussions/1615
        from opensemantic.lab._model import OpcUaDataType

        is_string = opcua_type == OpcUaDataType.String

        if is_string and hasattr(value, "to_json"):
            # String channel: serialize full Characteristic as JSON
            raw_value = _json.dumps(value.to_json())
        elif hasattr(value, "value"):
            # Numeric channel: extract scalar, convert unit if needed
            ch_unit = getattr(channel, "unit", None)
            val_unit = getattr(value, "unit", None)
            if ch_unit is not None and val_unit is not None:
                try:
                    resolved = type(value)(value=0, unit=ch_unit).unit
                    if str(resolved) != str(val_unit):
                        value = value.to_unit(resolved)
                except Exception:
                    pass
            raw_value = value.value
        else:
            raw_value = value

        # A unit conversion yields a float, but asyncua does not coerce it:
        # encoding a float into an integer variant raises "required argument
        # is not an integer". Cast to match the channel's declared type.
        if isinstance(raw_value, float) and _is_integer_data_type(opcua_type):
            raw_value = int(raw_value)

        return await self.write_channel(
            type(self).WriteChannelParams(
                channel=channel,
                value=raw_value,
                set_source_timestamp=params.set_source_timestamp,
                set_server_timestamp=params.set_server_timestamp,
            )
        )

    async def read_channel_typed(self, params):
        """Read a typed value from an OPC UA channel.

        - For numeric channels: wraps raw value in the channel's
          Characteristic class with channel.unit.
        - For String channels: parses JSON and deserializes via from_json.
        Falls back to raw ReadChannelResult if no class is available.
        """
        import json as _json

        result = await self.read_channel(params)
        cls = self._resolve_characteristic_class(params.channel)
        if cls is None:
            return result

        opcua_type = getattr(params.channel, "opcua_data_type", None)
        from opensemantic.lab._model import OpcUaDataType

        is_string = opcua_type == OpcUaDataType.String

        if is_string and isinstance(result.value, str):
            # String channel: parse JSON and deserialize
            try:
                data = _json.loads(result.value)
                typed_value = cls.from_json(data)
            except Exception:
                typed_value = result.value
        else:
            # Numeric channel: wrap with class + channel unit
            ch_unit = getattr(params.channel, "unit", None)
            kwargs = {"value": result.value}
            if ch_unit is not None:
                kwargs["unit"] = ch_unit
            typed_value = cls(**kwargs)

        return type(self).ReadChannelResult(
            channel=result.channel,
            value=typed_value,
            timestamp=result.timestamp,
        )

    async def browse(self, params=None):
        from asyncua.tools import _lsprint_long

        from opensemantic.lab._controller import ControllerMode

        if params is None:
            params = type(self).BrowseParams()
        if params.node is None:
            if self._mode == ControllerMode.server and self._server is not None:
                params.node = self._server.nodes.objects
            elif self._mode == ControllerMode.client and self._client is not None:
                params.node = self._client.nodes.objects
            else:
                raise ValueError("No server or client available")
        if params.print:
            await _lsprint_long(params.node, params.depth)

    async def _handle_datachange_notification(self, node, val, data):
        node_id = node.nodeid.to_string()
        if node_id not in self._channel_dict:
            return
        channel = self._channel_dict[node_id]
        # TODO: subchannels should be added to the DataChannel model
        # instead of being defined only on the controller's OpcUaDataChannel
        subchannels = getattr(channel, "subchannels", None)
        if subchannels and len(subchannels) > 0:
            # Stored as osw_id references in the OSW backend, but inline
            # channel objects are accepted as well.
            subchannels = [
                self.get_channel_by_osw_id(sc) if isinstance(sc, str) else sc
                for sc in subchannels
            ]
            srs = await self.read_channels(subchannels)
            _val = val.isoformat() if isinstance(val, datetime.datetime) else val
            val = {channel.name: _val}
            for sr in srs:
                _v = (
                    sr.value.isoformat()
                    if isinstance(sr.value, datetime.datetime)
                    else sr.value
                )
                val[sr.channel.name] = _v

        ts = datetime.datetime.now(datetime.timezone.utc)
        if data.monitored_item.Value.ServerTimestamp is not None:
            ts = data.monitored_item.Value.ServerTimestamp
        if data.monitored_item.Value.SourceTimestamp is not None:
            ts = data.monitored_item.Value.SourceTimestamp

        # Wrap raw OPC UA scalars in the channel's characteristic class
        typed_val = self._wrap_raw_value(val, channel)

        if not hasattr(self, "_last_notified_values"):
            self._last_notified_values = {}
        if channel.uuid in self._last_notified_values:
            last_val = self._last_notified_values[channel.uuid].value
            # Compare raw values to avoid type mismatch in __eq__
            last_raw = last_val.value if hasattr(last_val, "value") else last_val
            new_raw = typed_val.value if hasattr(typed_val, "value") else typed_val
            if last_raw == new_raw:
                _logger.warning("Duplicate notification for %s, ignoring", channel.name)
                return

        self._last_notified_values[channel.uuid] = type(
            self
        ).ChannelDataChangeNotificationParams(
            channel=channel, value=typed_val, timestamp=ts
        )
        await self._handle_data_change(
            type(self).ChannelDataChangeNotificationParams(
                channel=channel, value=typed_val, timestamp=ts
            )
        )

    async def run_as_client(self, params=None):
        from asyncua import Client, ua

        from opensemantic.lab._controller import (
            ControllerMode,
            ControllerState,
            OpcUaClientMode,
            SubscriptionHandler,
        )

        self._mode = ControllerMode.client
        self._state = ControllerState.idle
        self._stop_requested = asyncio.Event()
        if params is None:
            params = type(self).RunAsClientParams()
        if self.url is None:
            raise ValueError("No URL provided for the OPC UA server")

        self._subscription_handler = None
        if params.channel_datachange_notification_callback is not None:
            self._subscription_handler = SubscriptionHandler(
                datachange_notification_callback=self._handle_datachange_notification
            )
            self._channel_datachange_notification_callback = (
                params.channel_datachange_notification_callback
            )

        await self.configure_auto_archive(
            type(self).AutoArchiveParams(enable=params.auto_archive)
        )

        while self._state == ControllerState.idle and not self._stop_requested.is_set():
            _logger.warning("Connecting")
            self._state = ControllerState.connecting
            # Clear stale dedup state from previous connection
            self._last_notified_values = {}
            self._last_values = {}
            self._client = Client(url=self.url, timeout=4)
            try:
                async with self._client:
                    if self._stop_requested.is_set():
                        break
                    _logger.warning("Connected")
                    self._state = ControllerState.connected

                    if params.read_all_channels_on_startup:
                        if self.reset_opcua_connection_on_error:
                            params.read_all_channels_on_startup = False
                        results = await self.read_channels(self.get_all_channels())
                        for r in results:
                            await self._handle_data_change(
                                type(self).ChannelDataChangeNotificationParams(
                                    channel=r.channel,
                                    value=r.value,
                                    timestamp=r.timestamp,
                                )
                            )

                    subscribe_groups = group_channels_by_interval(
                        self.get_all_channels(), mode_filter="Subscription"
                    )
                    read_groups = group_channels_by_interval(
                        self.get_all_channels(), mode_filter="Read"
                    )

                    for interval_ms, channels in subscribe_groups.items():
                        subscription = await self._client.create_subscription(
                            interval_ms, self._subscription_handler
                        )
                        for channel in channels:
                            variable = self._client.get_node(
                                ua.NodeId.from_string(channel.node_id)
                            )
                            sampling_ms = (
                                get_interval_ms(channel.sampling_interval) or 0
                            )
                            queue_size = calculate_queue_size(interval_ms, sampling_ms)
                            if self._subscription_handler is not None:
                                await subscription.subscribe_data_change(
                                    variable,
                                    queuesize=queue_size,
                                    sampling_interval=sampling_ms,
                                )

                    for interval_ms, channels in read_groups.items():
                        for channel in channels:
                            if channel.client_mode == OpcUaClientMode.RegisteredRead:
                                variable = self._client.get_node(
                                    ua.NodeId.from_string(channel.node_id)
                                )
                                await variable.register()
                                channel.node_id = variable.nodeid.to_string()

                    last_block_read_time = {ms: 0 for ms in read_groups.keys()}
                    last_connection_check = asyncio.get_event_loop().time()

                    while (
                        self._state == ControllerState.connected
                        and not self._stop_requested.is_set()
                    ):
                        for interval_ms, channels in read_groups.items():
                            current_time = asyncio.get_event_loop().time()
                            if current_time >= last_block_read_time[interval_ms] + (
                                interval_ms / 1000
                            ):
                                last_block_read_time[interval_ms] = current_time
                                if channels:
                                    results = await self.read_channels(channels)
                                    for r in results:
                                        await self._handle_data_change(
                                            type(
                                                self
                                            ).ChannelDataChangeNotificationParams(
                                                channel=r.channel,
                                                value=r.value,
                                                timestamp=r.timestamp,
                                            )
                                        )
                        if asyncio.get_event_loop().time() - last_connection_check > 3:
                            last_connection_check = asyncio.get_event_loop().time()
                            await self._client.check_connection()
                        await asyncio.sleep(0.001)

                    if (
                        self._state == ControllerState.reset
                        and not self._stop_requested.is_set()
                    ):
                        _logger.warning("Resetting connection")
                        self._state = ControllerState.idle
            except (ConnectionError, OSError, ua.UaError, asyncio.TimeoutError) as e:
                _logger.error("Connection error: %s", e)
                if self._stop_requested.is_set():
                    break
                _logger.warning("Reconnecting in 2 seconds")
                self._state = ControllerState.idle
                try:
                    await asyncio.wait_for(self._stop_requested.wait(), timeout=2)
                except asyncio.TimeoutError:
                    pass
        self._state = ControllerState.stopped

    async def run_as_server(self, params=None):
        from asyncua import Server, ua

        from opensemantic.lab._controller import ControllerMode, ControllerState

        self._mode = ControllerMode.server
        self._state = ControllerState.running
        if params is None:
            params = type(self).RunAsServerParams()
        if self.url is None:
            raise ValueError("No URL provided for the OPC UA server")

        from asyncua.server.binary_server_asyncio import BinaryServer

        # Patch BinaryServer.start to enable SO_REUSEADDR for port reuse
        # after restart (asyncua doesn't set this, causing failures on Linux)
        async def _start_with_reuse(self_bs):
            self_bs._server = await asyncio.get_running_loop().create_server(
                self_bs._make_protocol,
                self_bs.hostname,
                self_bs.port,
                reuse_address=True,
            )
            if self_bs.port == 0 and len(self_bs._server.sockets) == 1:
                sockname = self_bs._server.sockets[0].getsockname()
                self_bs.hostname = sockname[0]
                self_bs.port = sockname[1]
            self_bs.logger.info("Listening on %s:%s", self_bs.hostname, self_bs.port)
            self_bs.cleanup_task = asyncio.create_task(self_bs._close_task_loop())

        BinaryServer.start = _start_with_reuse

        self._server = Server()
        await self._server.init()
        self._server.set_endpoint(self.url)
        self._server.set_server_name("OPC UA Server")
        idx = await self._server.register_namespace(
            self.namespace_uri or "http://example.org"
        )
        objects = self._server.nodes.objects
        my_object = await objects.add_object(idx, self.object_name or "MyObject")

        variables = {}
        for channel in self.get_all_channels():
            if channel.opcua_data_type is None:
                continue
            variant_type = ua.VariantType[channel.opcua_data_type.value]
            initial_value = get_opcua_initial_value(channel.opcua_data_type.value)
            node_id = ua.NodeId.from_string(channel.node_id)
            variable = await my_object.add_variable(
                node_id, channel.name, initial_value, variant_type
            )
            await variable.set_writable()
            variables[channel.node_id] = variable

        last_write_time = {ch.node_id: 0 for ch in self.get_all_channels()}
        last_values = {ch.node_id: 0 for ch in self.get_all_channels()}

        async with self._server:
            _logger.warning("Server started at %s", self.url)
            self._state = ControllerState.running
            while self._state == ControllerState.running:
                current_time = asyncio.get_event_loop().time()
                for channel in self.get_all_channels():
                    interval_ms = get_interval_ms(channel.refresh_interval)
                    if interval_ms is None:
                        continue
                    if current_time >= last_write_time[channel.node_id] + (
                        interval_ms / 1000
                    ):
                        if params.get_channel_value_callback is None:
                            continue
                        value = await params.get_channel_value_callback(
                            type(self).GetChannelValueCallbackParams(
                                channel=channel,
                                old_value=last_values[channel.node_id],
                                timestamp=current_time,
                                old_timestamp=last_write_time[channel.node_id],
                            )
                        )
                        if value is not None:
                            # Convert Characteristic to raw value
                            raw_value = value
                            if hasattr(value, "value"):
                                raw_value = value.value
                            await self.write_channel(
                                type(self).WriteChannelParams(
                                    channel=channel,
                                    value=raw_value,
                                    set_source_timestamp=True,
                                    set_server_timestamp=True,
                                )
                            )
                            last_write_time[channel.node_id] = current_time
                            last_values[channel.node_id] = value
                await asyncio.sleep(0.1)
        self._state = ControllerState.stopped
