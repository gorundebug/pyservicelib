# Copyright (c) 2026 Sergey Alexeev
# Licensed under the MIT License. See LICENSE for details.

import asyncio
from collections.abc import Callable
from contextvars import Context, ContextVar

from ..runtime.common import Caller, RuntimeHelpers, ServiceExecutionEnvironment, Stream, StreamConsumer, TypedStream
from ..runtime.config.stream_types import TransactionStreamConfig
from ..runtime.context.request import InContext, on_request_cancelled, request_context_error, request_time_left
from ..runtime.environment.tracing import sampling_enabled, start_stream_span
from ..runtime.transaction import (
    TransactionCollector, TransactionDecision, TransactionEndpoint, TransactionNotStarted, TypedTransaction,
)


class _TransactionCall[R]:
    def __init__(self, collector: TransactionCollector[R], context: Context, seal: Callable[[], None]) -> None:
        self.loop = asyncio.get_running_loop()
        self._collector: TransactionCollector[R] | None = collector
        self._context = context
        self._seal = seal
        self._lock = asyncio.Lock()
        self._ended: asyncio.Future[None] = self.loop.create_future()
        self.closed = False
        self.decision = TransactionDecision.CONTINUE
        self.error: BaseException | None = None

    async def deliver(self, value: R) -> None:
        """Call the collector even after the deadline: the application decides."""
        async with self._lock:
            collector = self._collector
            if self.closed or collector is None:
                return
            try:
                decision = await InContext(self._context.copy(), collector.out(value))
            except BaseException as error:
                self.error = error
                self._end()
                raise
            if decision in (TransactionDecision.COMMIT, TransactionDecision.ROLLBACK):
                self.decision = decision
                self._end()

    def _end(self) -> None:
        self.closed = True
        self._collector = None
        self._seal()
        self._wake()

    def _wake(self) -> None:
        if not self._ended.done():
            self._ended.set_result(None)

    async def wait(self) -> None:
        """Wait for a decision or for the end of the request, without a task."""
        if self.closed or request_context_error() is not None:
            return
        left = request_time_left()
        timer = self.loop.call_later(left, self._wake) if left is not None else None
        try:
            with on_request_cancelled(self._wake):
                await self._ended
        finally:
            if timer is not None:
                timer.cancel()

    async def close(self) -> TransactionDecision:
        """Wait for a running callback, whose decision wins over the end of the request."""
        async with self._lock:
            self.closed = True
            self._collector = None
            return self.decision


class _ResultLink[T, R](StreamConsumer[R]):
    def __init__(self, entry: "TransactionStream[T, R]") -> None:
        self._entry = entry

    @property
    def stream(self) -> Stream:
        return self._entry

    async def consume(self, value: R) -> None:
        call = self._entry._call.get()
        if call is None or call.closed:
            return
        if asyncio.get_running_loop() is call.loop:
            await call.deliver(value)
        else:
            # A transport can deliver on another loop; the call belongs to its own.
            await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(call.deliver(value), call.loop))


class TransactionStream[T, R](TypedTransaction[T, R]):
    """Delivers results as a SubStream does; the endpoint owns the native transaction.

    No task is started here: links alone decide where the body runs.
    """

    def __init__(self, cfg: TransactionStreamConfig, env: ServiceExecutionEnvironment) -> None:
        if cfg.id_service != env.service_config.id:
            raise ValueError("Transaction must belong to its execution service")
        super().__init__(cfg.id, env, RuntimeHelpers[T](env).make_stream_serde(cfg.value_type))
        self._endpoint_id = cfg.id_endpoint
        self._endpoint: TransactionEndpoint[T] | None = None
        self._consumer: StreamConsumer[T] | None = None
        self._caller: Caller[T] | None = None
        self._source: TypedStream[R] | None = None
        self._call: ContextVar[_TransactionCall[R] | None] = ContextVar(f"transaction:{cfg.id}", default=None)
        tracing = env.tracing
        self._tracer = tracing.tracer(env.service_name) if tracing is not None else None

    @property
    def endpoint_id(self) -> int:
        return self._endpoint_id

    @property
    def consumer(self) -> StreamConsumer[T] | None:
        return self._consumer

    @consumer.setter
    def consumer(self, value: StreamConsumer[T]) -> None:
        if value.stream.config.id_service != self.config.id_service:
            raise ValueError("Transaction body must belong to the same service")
        self._consumer = value
        self._caller = RuntimeHelpers[T](self.environment).make_caller(self)

    @property
    def consumers(self) -> list[Stream]:
        return [self._consumer.stream] if self._consumer is not None else []

    @property
    def type_name(self) -> str:
        return self.serde.value_serializer.type_name

    def set_source(self, source: TypedStream[R]) -> None:
        if source.id == self.id or source.config.id_service != self.config.id_service:
            raise ValueError("Transaction source must be a different stream in the same service")
        if self._source is not None:
            raise ValueError("Transaction source is already configured")
        if source.consumer is not None:
            raise ValueError("Transaction source already has a consumer")
        source.consumer = _ResultLink(self)
        self._source = source

    def set_transaction_endpoint(self, endpoint: TransactionEndpoint[T]) -> None:
        if self._endpoint is not None:
            raise ValueError(f"Transaction '{self.name}' already has an endpoint")
        self._endpoint = endpoint

    def build(self) -> None:
        if self._caller is None or self._source is None or self._endpoint is None:
            raise ValueError(f"Transaction '{self.name}' requires a body, a result source and an endpoint")

    async def consume(self, value: T, collector: TransactionCollector[R]) -> None:
        endpoint, caller = self._endpoint, self._caller
        try:
            self.build()
            if self.environment.is_durable_workflow:
                raise RuntimeError("a durable Workflow cannot run a transaction, call it from an Activity")
            assert endpoint is not None and caller is not None
        except Exception as error:
            raise TransactionNotStarted(self.name) from error

        async def body(context: Context, seal: Callable[[], None]) -> TransactionDecision:
            call = _TransactionCall(collector, context, seal)
            token = self._call.set(call)
            try:
                await caller.consume(value)
                await call.wait()
            finally:
                self._call.reset(token)
                decision = await call.close()
            if call.error is not None:
                raise call.error
            return decision

        if self._tracer is None or not sampling_enabled():
            await endpoint.run_transaction(value, body)
            return
        _, span = start_stream_span(self._tracer, "stream.transaction", self)
        try:
            with span.scoped():
                await endpoint.run_transaction(value, body)
        finally:
            span.end()
