"""Transactions of a real graph environment over any store."""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import Mock

from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
from pyservicelib_gorundebug.dataquery import BeginRequest, BeginTransaction
from pyservicelib_gorundebug.operators.functions import MapHandler
from pyservicelib_gorundebug.operators.map import MapStream
from pyservicelib_gorundebug.operators.transaction import TransactionStream
from pyservicelib_gorundebug.runtime.common import Collect, ServiceExecutionEnvironment, Stream
from pyservicelib_gorundebug.runtime.config import MapStreamConfig, StreamConfig, TransactionStreamConfig
from pyservicelib_gorundebug.runtime.config.query import (
    PostgreSQLSQLAlchemyDataConnectorConfig, QueryEndpointConfig,
)
from pyservicelib_gorundebug.runtime.environment.metrics.metrics import NoopMetrics
from pyservicelib_gorundebug.runtime.transaction import TransactionCollectorFunc, TransactionDecision

from .test_substream import LocalEnvironment

COMMIT, ROLLBACK, CONTINUE = TransactionDecision.COMMIT, TransactionDecision.ROLLBACK, TransactionDecision.CONTINUE


class BenchEnvironment(LocalEnvironment):
    log = Mock()


# The body of a transaction as one function; it runs operations by itself.
type Body = Callable[[Any, Collect[Any]], Awaitable[None]]


class Sink:
    """Receives what an operation emits. ``then`` continues the graph inside an emission."""

    class environment:
        metrics = NoopMetrics()

    endpoint_id = None

    def __init__(self, name: str, then: Callable[[Any], Awaitable[None]] | None = None) -> None:
        self.name = name
        self.values: list[Any] = []
        self.errors: list[Any] = []
        self.error_stream = self
        self.consumer: Any = None
        self._then = then

    async def consume_result(self, value: Any) -> None:
        self.values.append(value)
        if self._then is not None:
            await self._then(value)

    async def consume(self, value: Any) -> None:
        self.errors.append(value)

    def set_query_consumer(self, consumer: Any) -> None:
        self.consumer = consumer


class QueryHandler:
    async def begin_request(self, sc: Any) -> BeginRequest[None]:
        return BeginRequest(None)

    async def end_request(self, sc: Any, error: BaseException | None, state: None) -> None:
        if error is not None:
            await sc.error_collect(error)


class Endpoint:
    """Records how every call ended."""

    def __init__(self, begin: Callable[[Any, Any], None] | None = None) -> None:
        self.ended: list[tuple[str, type[BaseException] | None]] = []
        self._begin = begin

    async def begin_request(self, tc: Any, value: Any, options: Any) -> BeginTransaction[str]:
        if self._begin is not None:
            self._begin(value, options)
        return BeginTransaction("state")

    async def end_request(self, tc: Any, outcome: Any, error: BaseException | None, state: str) -> None:
        assert state == "state" and tc.stream is not None and tc.log is not None
        self.ended.append((str(outcome), type(error) if error is not None else None))


def make_transaction(
    env: ServiceExecutionEnvironment, name: str, body: Body, bind: Callable[[Any, Any], Any],
    handler: Endpoint | None = None, **options: Any,
) -> tuple[TransactionStream[Any, Any], Endpoint]:
    """bind(stream, handler) connects the endpoint of a store."""
    cfg: Any = env.config.config
    if not cfg.data_connectors:
        cfg.data_connectors.append(PostgreSQLSQLAlchemyDataConnectorConfig(
            id=1, name="database", connectionString="postgresql://localhost/test"))
    first = len(cfg.streams) + 1
    endpoint = QueryEndpointConfig(
        id=len(cfg.endpoints) + 1, name=f"{name} options", idDataConnector=1, enabled=True,
        functionName="SaveOptions", queryOperation="Transaction", **options)
    cfg.endpoints.append(endpoint)
    entry_config = StreamConfig(
        id=first, name=name, type=TransformationType.Transaction, idService=1, idSource=first + 1,
        idEndpoint=endpoint.id, valueType="int", xPos=0, yPos=0)
    body_config = StreamConfig(
        id=first + 1, name=f"{name} body", type=TransformationType.Map, idService=1, idSource=first,
        valueType="int", xPos=0, yPos=0)
    cfg.streams.extend([entry_config, body_config])
    cfg.init_runtime_config()
    entry = TransactionStream[Any, Any](TransactionStreamConfig(entry_config), env)

    async def run(_: Stream, value: Any, out: Collect[Any]) -> None:
        await body(value, out)

    node = MapStream[Any, Any](MapStreamConfig(body_config), entry, MapHandler(run))
    entry.set_source(node)
    handler = handler or Endpoint()
    bind(entry, handler)
    entry.build()
    return entry, handler


def decide(*decisions: TransactionDecision) -> tuple[TransactionCollectorFunc[Any], list[Any]]:
    """Answer results in order; the last decision repeats."""
    seen: list[Any] = []

    async def out(value: Any) -> TransactionDecision:
        seen.append(value)
        return decisions[min(len(seen), len(decisions)) - 1]

    return TransactionCollectorFunc(out), seen
