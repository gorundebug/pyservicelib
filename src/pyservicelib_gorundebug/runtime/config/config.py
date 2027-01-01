#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.
from .properties import Properties
from .join_storage_types import JoinStorageGroup
from .properties_model import ConfigurationProperties

from typing import Any, Union, Self, cast, Optional, ClassVar, TYPE_CHECKING

if TYPE_CHECKING:
    from .stream_types import StatementStreamConfig, SubStreamConfig, TransactionStreamConfig
from dataclasses import dataclass
from abc import ABC, abstractmethod
from itertools import count
import os
import re

from pydantic import Field, ConfigDict, StrictInt, StrictStr, field_validator, PrivateAttr

def _to_camel_case(snake: str) -> str:
    parts = snake.split('_')
    return parts[0] + ''.join(p.capitalize() for p in parts[1:])

from ...api.models.data_type import DataType
from ...api.models.transformation_type import TransformationType
from ...api.models.stream import Stream
from ...api.models.data_connector_type import DataConnectorType
from ...api.models.data_connector import DataConnector
from ...api.models.data_connector_implementation import DataConnectorImplementation
from ...api.models.endpoint import Endpoint
from ...api.models.pool import Pool
from ...api.models.type import Type
from ...api.models.service import Service
from ...api.models.link import Link
from ...api.models.module import Module
from ...api.models.call_semantics import CallSemantics
from ...api.models.project_settings import ProjectSettings as ApiProjectSettings
from ...api.models.stream_app import StreamApp


transformation_name_map = {
    TransformationType.CycleLink: "cycleLink",
    TransformationType.Sink: "sink",
    TransformationType.Filter: "filter",
    TransformationType.FlatMap: "flatMap",
    TransformationType.FlatMapIterable: "flatMapIterable",
    TransformationType.Process: "process",
    TransformationType.Input: "input",
    TransformationType.SubStream: "substream",
    TransformationType.Query: "query",
    TransformationType.Join: "join",
    TransformationType.KeyBy: "keyBy",
    TransformationType.Map: "map",
    TransformationType.Convert: "convert",
    TransformationType.Merge: "merge",
    TransformationType.MultiJoin: "multiJoin",
    TransformationType.Split: "split",
    TransformationType.Delay: "delay",
    TransformationType.Error: "error",
    TransformationType.Case: "case",
    TransformationType.When: "when",
    TransformationType.Transaction: "transaction",
    TransformationType.Statement: "statement",
    TransformationType.CallGroup: "callGroup",
}

class ConfigSettings:
    pass



class StreamConfig(Stream, ConfigurationProperties):
    join_storage: JoinStorageGroup | None = Field(default=None, alias="joinStorage")
    # Runtime references use -owner_id for virtual error outputs. Graph-model
    # Stream fields keep their original positive-ID constraints.
    id_source: StrictInt = Field(alias="idSource")
    id_sources: Optional[list[StrictInt]] = Field(default=None, alias="idSources")

    @field_validator("id_sources")
    @classmethod
    def _nonzero_source_references(cls, values: Optional[list[int]]) -> Optional[list[int]]:
        if values is not None and 0 in values:
            raise ValueError("runtime idSources must contain nonzero stream references")
        return values

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj

    @property
    def transformation_name(self) -> str:
        return transformation_name_map[self.type]

    @property
    def is_type_transformation(self) -> bool:
        return (self.type == TransformationType.Input or
                self.type == TransformationType.SubStream or
                self.type == TransformationType.Transaction or
                self.type == TransformationType.Map or
                self.type == TransformationType.CallGroup or
                self.type == TransformationType.Convert or
                self.type == TransformationType.Join or
                self.type == TransformationType.MultiJoin or
                self.type == TransformationType.FlatMap or
                self.type == TransformationType.FlatMapIterable or
                self.type == TransformationType.KeyBy or
                self.type == TransformationType.When)


class DataConnectorConfig(DataConnector, ConfigurationProperties):
    implementation: Optional[DataConnectorImplementation | str] = Field(default=None, union_mode="left_to_right")

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj

class EndpointConfig(Endpoint, ConfigurationProperties):

    @property
    def method(self) -> Optional[str]:
        m = self.properties.string('method')
        if m is not None:
            return m
        if self.http_method_type:
            return str(self.http_method_type.value)
        return None

    @property
    def format(self) -> Optional[str]:
        return self.properties.string('format')

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj


class PoolConfig(Pool, ConfigurationProperties):

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj


class ModuleConfig(Module, ConfigurationProperties):

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        normalized = dict(obj)
        if "path" in normalized and "modulePath" not in normalized:
            normalized["modulePath"] = normalized.pop("path")
        normalized.setdefault("golangVersion", "")
        result = cls(**normalized)
        return result


class TypeConfig(Type, ConfigurationProperties):
    primitive_types: ClassVar[set[str]] = {
        cast(str, DataType.int),
        cast(str, DataType.uint),
        cast(str, DataType.byte),
        cast(str, DataType.char),
        cast(str, DataType.boolean),
        cast(str, DataType.unicodeChar),
        cast(str, DataType.string),
        cast(str, DataType.unicodeString),
        cast(str, DataType.float),
        cast(str, DataType.double),
        cast(str, DataType.int8),
        cast(str, DataType.int16),
        cast(str, DataType.int32),
        cast(str, DataType.int64),
        cast(str, DataType.uint8),
        cast(str, DataType.uint16),
        cast(str, DataType.uint32),
        cast(str, DataType.uint64),
    }

    serde_type_map: ClassVar[dict[str, str]] = {
        cast(str, DataType.int): 'int',
        cast(str, DataType.uint): 'uint',
        cast(str, DataType.byte): 'int8',
        cast(str, DataType.char): 'rune',
        cast(str, DataType.boolean): 'bool',
        cast(str, DataType.unicodeChar): 'str',
        cast(str, DataType.string): 'str',
        cast(str, DataType.unicodeString): 'str',
        cast(str, DataType.float): 'float32',
        cast(str, DataType.double): 'float64',
        cast(str, DataType.int8): 'int8',
        cast(str, DataType.int16): 'int16',
        cast(str, DataType.int32): 'int32',
        cast(str, DataType.int64): 'int64',
        cast(str, DataType.uint8): 'uint8',
        cast(str, DataType.uint16): 'uint16',
        cast(str, DataType.uint32): 'uint32',
        cast(str, DataType.uint64): 'uint64',
    }

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj

    @classmethod
    def is_primitive_type(cls, value_type: str) -> bool:
        return value_type in TypeConfig.primitive_types

    @classmethod
    def get_serde_type(cls, value_type: str) -> str:
        return cls.serde_type_map[value_type]

    @property
    def serde_type(self) -> str:
        return TypeConfig.get_serde_type(cast(str, self.type))

    @property
    def is_primitive(self) -> bool:
        return TypeConfig.is_primitive_type(cast(str, self.type))

    @property
    def is_array(self) -> bool:
        return self.type == DataType.array

    @property
    def is_dict(self) -> bool:
        return self.type == DataType.map


class ServiceConfig(Service, ConfigurationProperties):

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj


class LinkConfig(Link, ConfigurationProperties):

    def __init__(self, *, var_from: int, **data: Any) -> None:
        # Pydantic accepts field names and aliases, but its mypy signature for
        # generated models exposes only the JSON alias ("from"). Passing one
        # mapping keeps the runtime alias and the static signature consistent.
        super().__init__(**{"from": var_from, **data})

    @property
    def income_call_semantics(self) -> Optional[CallSemantics]:
        value = self.properties.string('income_call_semantics')
        if value is None:
            value = self.properties.string('incomeCallSemantics')
        return None if value is None else CallSemantics(value)

    @property
    def income_pool_name(self) -> Optional[str]:
        value = self.properties.string('income_pool_name')
        if value is None:
            value = self.properties.string('incomePoolName')
        return value

    @property
    def income_priority(self) -> Optional[int]:
        value = self.properties.int('income_priority')
        if value is None:
            value = self.properties.int('incomePriority')
        return value

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        d = {("var_from" if k == "from" else k): v for k, v in obj.items()}
        _obj = cls(**d)
        return _obj


class ProjectSettings(ApiProjectSettings, ConfigurationProperties):
    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        _obj = cls(**obj)
        return _obj

_ConfigType = Union[str, int, float, bool, list[Any], dict[str, Any]]

def _replace_placeholders(config: _ConfigType,
                          values: dict[str, Any], path: tuple[str | int, ...] = ()) -> Optional[_ConfigType]:
    if isinstance(config, str):
        if config.startswith("$"):
            placeholder = config[1:]
            if placeholder in values:
                return values[placeholder]
            # Generated overrides use the same nested paths as the template.
            # Keep false, zero, empty strings and null distinct from missing.
            current: Any = values
            for key in path:
                if isinstance(current, dict) and key in current:
                    current = current[key]
                elif isinstance(current, list) and isinstance(key, int) and 0 <= key < len(current):
                    current = current[key]
                else:
                    return config
            return current
        return config
    elif isinstance(config, dict):
        return {key: _replace_placeholders(value, values, (*path, key)) for key, value in config.items()}
    elif isinstance(config, list):
        return [_replace_placeholders(item, values, (*path, index)) for index, item in enumerate(config)]
    else:
        return config

def replace_placeholders(config: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
    result = _replace_placeholders(config, values)
    if not isinstance(result, dict):
        raise ValueError("The result must be a dictionary.")
    return result


_ENV_VAR_RE = re.compile(r'\$\{([^}]+)\}')


def _apply_env_to_value(v: _ConfigType) -> Optional[_ConfigType]:
    if isinstance(v, str):
        return _ENV_VAR_RE.sub(lambda m: os.environ.get(m.group(1), m.group(0)), v)
    if isinstance(v, dict):
        return {k: _apply_env_to_value(val) for k, val in v.items()}
    if isinstance(v, list):
        return [_apply_env_to_value(item) for item in v]
    return v


def apply_environment(config: dict[str, Any]) -> dict[str, Any]:
    """Replace ``${VAR_NAME}`` placeholders with values from os.environ.

    Unknown variable references are left unchanged.
    """
    result = _apply_env_to_value(config)
    if not isinstance(result, dict):
        raise ValueError("The result must be a dictionary.")
    return result

@dataclass(frozen=True, slots=True)
class LinkId:
    from_id: int
    to_id: int

_config_generations = count(1)


class RuntimeConfig:
    streams_by_name: dict[str, StreamConfig]
    services_by_name: dict[str, ServiceConfig]
    links_by_id: dict[LinkId, LinkConfig]
    data_connectors_by_name: dict[str, DataConnectorConfig]
    endpoints_by_name: dict[str, EndpointConfig]
    streams_by_id: dict[int, StreamConfig]
    services_by_id: dict[int, ServiceConfig]
    data_connectors_by_id: dict[int, DataConnectorConfig]
    endpoints_by_id: dict[int, EndpointConfig]
    pool_by_name: dict[str, PoolConfig]
    types: dict[str, TypeConfig]
    modules: dict[str, ModuleConfig]

    def __init__(self):
        self.streams_by_name = {}
        self.services_by_name = {}
        self.links_by_id = {}
        self.data_connectors_by_name = {}
        self.endpoints_by_name = {}
        self.streams_by_id = {}
        self.services_by_id = {}
        self.data_connectors_by_id = {}
        self.endpoints_by_id = {}
        self.pool_by_name = {}
        self.types = {}
        self.modules = {}


class Config(ABC):

    @property
    @abstractmethod
    def config(self) -> "ServiceAppConfig":
        pass

class ServiceAppConfig(StreamApp, Config, ConfigurationProperties):
    _generation: int = PrivateAttr(default=0)
    runtime_config: RuntimeConfig = Field(default=None, exclude=True)  # type: ignore[assignment]
    log_level: StrictStr

    def __init__(self, **data):
        super().__init__(**data)
        self.runtime_config = RuntimeConfig()
        self.init_runtime_config()
        self._generation = next(_config_generations)

    @property
    def generation(self) -> int:
        return self._generation

    model_config = ConfigDict(arbitrary_types_allowed=True)

    @classmethod
    def _load_config(cls, obj: dict[str, Any]) -> dict[str, Any]:
        # Keep unknown root keys without allowing raw aliases to override the
        # runtime records constructed below.
        known = set(cls.model_fields)
        known.update(field.alias for field in cls.model_fields.values() if field.alias)
        data = {key: value for key, value in obj.items() if key not in known}
        data.update(cls.load_config(obj))
        data = data | {
            "services": [ServiceConfig.from_dict(service_data)
                         for service_data in obj.get('services', [])],
            "streams": [StreamConfig.from_dict(stream_data)
                        for stream_data in obj.get('streams', [])],
            "links": [LinkConfig.from_dict(link_data)
                      for link_data in obj.get('links', [])],
            "types": [TypeConfig.from_dict(type_data)
                      for type_data in obj.get('types', [])],
            "modules": [ModuleConfig.from_dict(module_data)
                        for module_data in obj.get('modules', [])],
            "pools": [PoolConfig.from_dict(pool_data)
                      for pool_data in obj.get('pools', [])],
            "data_connectors": [DataConnectorConfig.from_dict(data_connector_data)
                                for data_connector_data in obj.get('dataConnectors', [])],
            "endpoints": [EndpointConfig.from_dict(endpoint_data)
                          for endpoint_data in obj.get('endpoints', [])],
            "settings": ProjectSettings.from_dict(obj.get('settings', {})),
            "log_level": 'DEBUG'
        }
        return data

    @classmethod
    def load_config(cls, obj: dict[str, Any]) -> dict[str, Any]:
        return {}

    @classmethod
    def from_dict(cls, obj: Optional[dict[str, Any]]) -> Optional[Self]:
        if obj is None:
            return None
        cfg = cls.model_validate(cls._load_config(obj))
        cfg.init_runtime_config()
        return cfg

    def init_runtime_config(self) -> None:
        self.runtime_config = RuntimeConfig()

        for stream in self.streams:
            if stream.type in (TransformationType.Join, TransformationType.MultiJoin) and (stream.ttl is None or stream.ttl <= 0):
                raise ValueError(f"join {stream.name!r} requires a positive TTL")
            if stream.type in (TransformationType.Join, TransformationType.MultiJoin) and stream.join_storage is None:
                raise ValueError(f"join {stream.name!r} requires a storage configuration")
            if stream.name in self.runtime_config.streams_by_name:
                raise ValueError(f"duplicate stream name: {stream.name}")
            if stream.id in self.runtime_config.streams_by_id:
                raise ValueError(f"duplicate stream id: {stream.id}")
            self.runtime_config.streams_by_name[stream.name] = cast(StreamConfig, stream)
            self.runtime_config.streams_by_id[stream.id] = cast(StreamConfig, stream)

        for service in self.services:
            if service.name in self.runtime_config.services_by_name:
                raise ValueError(f"duplicate service name: {service.name}")
            if service.id in self.runtime_config.services_by_id:
                raise ValueError(f"duplicate service id: {service.id}")
            self.runtime_config.services_by_name[service.name] = cast(ServiceConfig, service)
            self.runtime_config.services_by_id[service.id] = cast(ServiceConfig, service)

        for endpoint in self.endpoints:
            if endpoint.name in self.runtime_config.endpoints_by_name:
                raise ValueError(f"duplicate endpoint name: {endpoint.name}")
            if endpoint.id in self.runtime_config.endpoints_by_id:
                raise ValueError(f"duplicate endpoint id: {endpoint.id}")
            self.runtime_config.endpoints_by_name[endpoint.name] = cast(EndpointConfig, endpoint)
            self.runtime_config.endpoints_by_id[endpoint.id] = cast(EndpointConfig, endpoint)

        for data_connector in self.data_connectors:
            if data_connector.name in self.runtime_config.data_connectors_by_name:
                raise ValueError(f"duplicate data connector name: {data_connector.name}")
            if data_connector.id in self.runtime_config.data_connectors_by_id:
                raise ValueError(f"duplicate data connector id: {data_connector.id}")
            self.runtime_config.data_connectors_by_name[data_connector.name] = (
                cast(DataConnectorConfig, data_connector))
            self.runtime_config.data_connectors_by_id[data_connector.id] = (
                cast(DataConnectorConfig, data_connector))

        for endpoint in self.endpoints:
            if endpoint.query_operation is not None:
                connector = self.runtime_config.data_connectors_by_id.get(endpoint.id_data_connector)
                if connector is None or connector.type not in (DataConnectorType.PostgreSQLSQLAlchemy, DataConnectorType.S3AWS):
                    raise ValueError(f"Query endpoint {endpoint.name!r} requires a supported storage connector")
                operations = ('Rows', 'Execute', 'Transaction') if connector.type == DataConnectorType.PostgreSQLSQLAlchemy else ('GetObject', 'HeadObject', 'ListObjects', 'PutObject', 'DeleteObject')
                if endpoint.query_operation not in operations:
                    raise ValueError(f"Query endpoint {endpoint.name!r} operation is not supported by its connector")
                if endpoint.query_operation != 'Transaction' and (endpoint.isolation_level is not None or endpoint.read_only):
                    raise ValueError(f"Query endpoint {endpoint.name!r} sets transaction options for operation {endpoint.query_operation!r}")

        for module in self.modules or []:
            if module.name in self.runtime_config.modules:
                raise ValueError(f"duplicate module name: {module.name}")
            module_config = (
                module
                if isinstance(module, ModuleConfig)
                else ModuleConfig.from_dict(module.to_dict())
            )
            if module_config is None:
                raise ValueError(f"invalid module config: {module.name}")
            self.runtime_config.modules[module.name] = module_config

        for pool in self.pools:
            if pool.name in self.runtime_config.pool_by_name:
                raise ValueError(f"duplicate pool name: {pool.name}")
            self.runtime_config.pool_by_name[pool.name] = cast(PoolConfig, pool)

        for tp in self.types:
            if tp.name in self.runtime_config.types:
                raise ValueError(f"duplicate type name: {tp.name}")
            self.runtime_config.types[tp.name] = cast(TypeConfig, tp)

        orders: set[tuple[int, int]] = set()
        for link in self.links:
            if link.order is not None:
                source = self.runtime_config.streams_by_id.get(link.var_from)
                key = (link.var_from, link.order)
                if source is None or source.type != TransformationType.Split or link.order <= 0 or key in orders:
                    raise ValueError("order must be a unique positive integer on an outgoing Split link")
                orders.add(key)
            link_id = LinkId(from_id=link.var_from, to_id=link.to)
            if link_id in self.runtime_config.links_by_id:
                raise ValueError(f"duplicate link from={link.var_from} to={link.to}")
            self.runtime_config.links_by_id[link_id] = cast(LinkConfig, link)

    def get_stream_config_by_name(self, name: str) -> Optional[StreamConfig]:
        return self.runtime_config.streams_by_name.get(name)

    def get_data_connector_by_id(self, data_connector_id: int) -> DataConnectorConfig:
        return self.runtime_config.data_connectors_by_id[data_connector_id]

    def get_endpoint_config_by_id(self, endpoint_id: int) -> EndpointConfig:
        return self.runtime_config.endpoints_by_id[endpoint_id]

    def get_service_config_by_name(self, name: str) -> Optional[ServiceConfig]:
        return self.runtime_config.services_by_name.get(name)

    def get_service_config_by_id(self, service_id: int) -> ServiceConfig:
        return self.runtime_config.services_by_id[service_id]

    def get_stream_config_by_id(self,stream_id: int) -> StreamConfig:
        if stream_id < 0:
            owner = self.runtime_config.streams_by_id.get(-stream_id)
            if owner is not None and owner.type in (
                TransformationType.Input, TransformationType.Process, TransformationType.Sink, TransformationType.Query,
                TransformationType.Statement,
            ):
                return owner
        return self.runtime_config.streams_by_id[stream_id]

    def get_pool_by_name(self, name: str) -> Optional[PoolConfig]:
        return self.runtime_config.pool_by_name.get(name)

    def get_type_by_name(self, name: str) -> Optional[TypeConfig]:
        return self.runtime_config.types.get(name)

    def get_link(self, from_id: int, to_id: int) -> Optional[LinkConfig]:
        link_id = LinkId(from_id=from_id, to_id=to_id)
        return self.runtime_config.links_by_id.get(link_id)

    def get_substream_config(self, name: str) -> "Optional[SubStreamConfig]":
        from .stream_types import SubStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return SubStreamConfig(cfg) if cfg is not None else None

    def get_input_stream_config(self, name: str):
        from .stream_types import InputStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return InputStreamConfig(cfg) if cfg is not None else None

    def get_map_stream_config(self, name: str):
        from .stream_types import MapStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return MapStreamConfig(cfg) if cfg is not None else None

    def get_convert_stream_config(self, name: str):
        from .stream_types import ConvertStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return ConvertStreamConfig(cfg) if cfg is not None else None

    def get_filter_stream_config(self, name: str):
        from .stream_types import FilterStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return FilterStreamConfig(cfg) if cfg is not None else None

    def get_flatmap_stream_config(self, name: str):
        from .stream_types import FlatMapStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return FlatMapStreamConfig(cfg) if cfg is not None else None

    def get_flatmap_iterable_stream_config(self, name: str):
        from .stream_types import FlatMapIterableStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return FlatMapIterableStreamConfig(cfg) if cfg is not None else None

    def get_join_stream_config(self, name: str):
        from .stream_types import JoinStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return JoinStreamConfig(cfg) if cfg is not None else None

    def get_multi_join_stream_config(self, name: str):
        from .stream_types import MultiJoinStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return MultiJoinStreamConfig(cfg) if cfg is not None else None

    def get_process_stream_config(self, name: str):
        from .stream_types import ProcessStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return ProcessStreamConfig(cfg) if cfg is not None else None

    def get_key_by_stream_config(self, name: str):
        from .stream_types import KeyByStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return KeyByStreamConfig(cfg) if cfg is not None else None

    def get_merge_stream_config(self, name: str):
        from .stream_types import MergeStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return MergeStreamConfig(cfg) if cfg is not None else None

    def get_split_stream_config(self, name: str):
        from .stream_types import SplitStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return SplitStreamConfig(cfg) if cfg is not None else None

    def get_delay_stream_config(self, name: str):
        from .stream_types import DelayStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return DelayStreamConfig(cfg) if cfg is not None else None

    def get_sink_stream_config(self, name: str):
        from .stream_types import SinkStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return SinkStreamConfig(cfg) if cfg is not None else None

    def get_query_stream_config(self, name: str):
        from .stream_types import QueryStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return QueryStreamConfig(cfg) if cfg is not None else None

    def get_transaction_stream_config(self, name: str) -> "Optional[TransactionStreamConfig]":
        from .stream_types import TransactionStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return TransactionStreamConfig(cfg) if cfg is not None else None

    def get_statement_stream_config(self, name: str) -> "Optional[StatementStreamConfig]":
        from .stream_types import StatementStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return StatementStreamConfig(cfg) if cfg is not None else None

    def get_call_group_stream_config(self, name: str):
        from .stream_types import CallGroupStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return CallGroupStreamConfig(cfg) if cfg is not None else None

    def get_cycle_link_stream_config(self, name: str):
        from .stream_types import CycleLinkStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return CycleLinkStreamConfig(cfg) if cfg is not None else None

    def get_case_stream_config(self, name: str):
        from .stream_types import CaseStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return CaseStreamConfig(cfg) if cfg is not None else None

    def get_when_stream_config(self, name: str):
        from .stream_types import WhenStreamConfig
        cfg = self.get_stream_config_by_name(name)
        return WhenStreamConfig(cfg) if cfg is not None else None

    @property
    def config(self) -> "ServiceAppConfig":
        return self
