# Copyright (c) 2026 Sergey Alexeev
# Licensed under the MIT License. See LICENSE for details.

from ..runtime.common import Consumer, RuntimeHelpers, StreamConsumer, TypedConsumedStream, TypedQueryStream, TypedStream
from ..runtime.config.stream_types import StatementStreamConfig
from ..runtime.environment.tracing import sampling_enabled, start_stream_span
from ..runtime.serde.serde import StreamSerde, StubSerde, TypedStreamSerde
from .error import ErrorStream


class StatementStream[T, R, E](TypedQueryStream[T, R, E]):
    """A Query without an endpoint: the transaction of the invocation selects the store."""

    def __init__(self, cfg: StatementStreamConfig, stream: TypedStream[T]) -> None:
        env = stream.environment
        super().__init__(stream_id=cfg.id, env=env, serde=RuntimeHelpers[R](env).make_stream_serde(cfg.value_type))
        self._source = stream
        self._query_consumer: Consumer[T] | None = None
        self._consumer: StreamConsumer[R] | None = None
        self._error_stream = ErrorStream[E](stream_id=cfg.id, env=env, serde=StreamSerde(StubSerde("error")))
        env.runtime.register_stream(self)
        tracing = env.tracing
        self._tracer = tracing.tracer(env.service_name) if tracing is not None else None
        stream.consumer = self

    @property
    def consumer(self) -> StreamConsumer[R] | None:
        return self._consumer

    @consumer.setter
    def consumer(self, value: StreamConsumer[R]) -> None:
        self._consumer = value
        self._caller = RuntimeHelpers[R](self.environment).make_caller(self)

    async def consume(self, value: T) -> None:
        if self._query_consumer is None:
            return
        if self._tracer is None or not sampling_enabled():
            await self._query_consumer.consume(value)
            return
        _, span = start_stream_span(self._tracer, "stream.statement", self)
        try:
            with span.scoped():
                await self._query_consumer.consume(value)
        finally:
            span.end()

    async def consume_result(self, value: R) -> None:
        if self._caller is not None:
            await self._caller.consume(value)

    @property
    def input_serde(self) -> TypedStreamSerde[T]:
        return self._source.serde

    @property
    def error_stream(self) -> TypedConsumedStream[E]:
        return self._error_stream

    def set_query_consumer(self, consumer: Consumer[T]) -> None:
        self._query_consumer = consumer

    @property
    def endpoint_id(self) -> None:
        return None
