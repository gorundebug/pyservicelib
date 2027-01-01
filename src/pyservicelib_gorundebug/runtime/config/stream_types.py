#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.
from __future__ import annotations

from typing import Optional

from .join_storage_types import JoinStorageGroup
from ...api.models.join_type import JoinType
from ...api.models.visual_style import VisualStyle
from .config import StreamConfig
from .properties import Properties


class _TypedStreamConfig:
    __slots__ = ('_cfg',)

    def __init__(self, cfg: StreamConfig) -> None:
        self._cfg = cfg

    @property
    def id(self) -> int:
        return self._cfg.id

    @property
    def name(self) -> str:
        return self._cfg.name

    @property
    def pipeline(self) -> Optional[str]:
        return self._cfg.pipeline

    @property
    def component(self) -> Optional[str]:
        return self._cfg.component

    @property
    def id_service(self) -> int:
        return self._cfg.id_service

    @property
    def id_source(self) -> int:
        return self._cfg.id_source

    @property
    def id_sources(self) -> list[int]:
        return self._cfg.id_sources or []

    @property
    def properties(self) -> Properties:
        return self._cfg.properties

    @property
    def raw_config(self) -> StreamConfig:
        return self._cfg

    def _require_str(self, attr: str, label: str) -> str:
        v = getattr(self._cfg, attr, None)
        if v is None:
            raise ValueError(f"{type(self).__name__} '{self.name}': {label} is required")
        return v

    def _require_int(self, attr: str, label: str) -> int:
        v = getattr(self._cfg, attr, None)
        if v is None:
            raise ValueError(f"{type(self).__name__} '{self.name}': {label} is required")
        return v


class InputStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')

    @property
    def id_endpoint(self) -> int:
        return self._require_int('id_endpoint', 'id_endpoint')


class SubStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        value = self._cfg.value_type
        if value is None:
            raise ValueError(f"SubStreamConfig '{self.name}': value_type is required")
        return value


class MapStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class ConvertStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class FilterStreamConfig(_TypedStreamConfig):
    pass


class FlatMapStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class FlatMapIterableStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class JoinStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')

    @property
    def join_type(self) -> JoinType:
        v = self._cfg.join_type
        return v if v is not None else JoinType.Inner

    @property
    def join_storage(self) -> JoinStorageGroup:
        value = self._cfg.join_storage
        if value is None:
            raise ValueError(f"join {self.name!r} requires a storage configuration")
        return value

    @property
    def ttl(self) -> int:
        v = self._cfg.ttl
        return v if v is not None else 0

    @property
    def renew_ttl(self) -> bool:
        v = self._cfg.renew_ttl
        return v if v is not None else False


class MultiJoinStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')

    @property
    def join_storage(self) -> JoinStorageGroup:
        value = self._cfg.join_storage
        if value is None:
            raise ValueError(f"join {self.name!r} requires a storage configuration")
        return value

    @property
    def ttl(self) -> int:
        v = self._cfg.ttl
        return v if v is not None else 0

    @property
    def renew_ttl(self) -> bool:
        v = self._cfg.renew_ttl
        return v if v is not None else False


class ProcessStreamConfig(_TypedStreamConfig):
    @property
    def visual_style(self) -> Optional[VisualStyle]:
        return self._cfg.visual_style

    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class KeyByStreamConfig(_TypedStreamConfig):
    @property
    def key_type(self) -> str:
        return self._require_str('key_type', 'key_type')

    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class MergeStreamConfig(_TypedStreamConfig):
    pass


class SplitStreamConfig(_TypedStreamConfig):
    pass


class DelayStreamConfig(_TypedStreamConfig):
    @property
    def duration(self) -> int:
        return self._require_int('duration', 'duration')


class CaseStreamConfig(_TypedStreamConfig):
    pass


class WhenStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class SinkStreamConfig(_TypedStreamConfig):
    @property
    def id_endpoint(self) -> int:
        return self._require_int('id_endpoint', 'id_endpoint')

    @property
    def value_type(self) -> Optional[str]:
        return getattr(self._cfg, 'value_type', None)


class QueryStreamConfig(_TypedStreamConfig):
    @property
    def id_endpoint(self) -> int:
        return self._require_int('id_endpoint', 'id_endpoint')

    @property
    def value_type(self) -> Optional[str]:
        return getattr(self._cfg, 'value_type', None)


class TransactionStreamConfig(_TypedStreamConfig):
    """A callable entry whose body runs inside a transaction of its endpoint.

    id_source is the producer of its result, as for SubStream.
    """

    @property
    def id_endpoint(self) -> int:
        return self._require_int('id_endpoint', 'id_endpoint')

    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')


class StatementStreamConfig(_TypedStreamConfig):
    """One operation on the connection of the current transaction, without an endpoint."""

    @property
    def value_type(self) -> str:
        return self._require_str('value_type', 'value_type')

    @property
    def query_operation(self) -> str:
        return self._require_str('query_operation', 'query_operation')


class CallGroupStreamConfig(_TypedStreamConfig):
    @property
    def value_type(self) -> str:
        return self._require_str("value_type", "value_type")

    @property
    def call_mode(self) -> str:
        return self._require_str("call_mode", "call_mode")

    @property
    def timeout(self) -> int:
        return self._require_int("timeout", "timeout")

    @property
    def stop_early(self) -> bool:
        return bool(self._cfg.stop_early)


class CycleLinkStreamConfig(_TypedStreamConfig):
    pass
