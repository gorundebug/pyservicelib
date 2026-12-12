#  Copyright (c) 2026 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#  Licensed under the MIT License. See LICENSE for details.

"""Activate existing Python input graphs from Temporal Activities."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack
from contextvars import ContextVar
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Protocol, cast

from .._schedule_request import run_source_request, wait_input_result
from ...runtime.stream_grouping import stream_grouping
from ...runtime.common import (
    Consumer,
    DataSource,
    RuntimeEndpointConsumer,
    ServiceExecutionEnvironment,
    StreamContext,
    TypedInputStream,
)
from ...runtime.context import (
    Context,
    request_cancelled,
    request_deadline,
    request_priority,
    request_stream_id,
)
from ...runtime.datasource import DataSourceEndpoint, DataSourceEndpointConsumer, InputDataSource
from ...runtime.environment.tracing import (
    NOOP_SPAN,
    Tracer,
    Tracing,
    data_source_endpoint_tracing_enabled,
    sampling_enabled,
    sampling_scope,
    span_error,
    start_endpoint_span,
)
from ...runtime.durable_context import bind_durable_call_span
from ...runtime.schedule import (
    ScheduleBackend,
    ScheduleEndpointFunction,
    ScheduleTrigger,
    new_schedule_trigger,
)
from .connector import Connector, EndpointEnvelope, EndpointResult, make_connector


class _TemporalDataSource(InputDataSource):
    async def start(self, ctx: Context) -> None:
        del ctx

    async def stop(self, ctx: Context) -> None:
        del ctx


class _ResultConsumer[R](Consumer[R]):
    def __init__(self, owner: "_TemporalEndpointConsumer[Any, Any, R, Any]") -> None:
        self._owner = owner

    async def consume(self, value: R) -> None:
        self._owner.consume_result(value)


class EndpointHandler[HandlerState, T, R, E](Protocol):
    """User-owned lifecycle invoked before a Temporal value enters the graph."""

    async def begin_request(
        self, ctx: Context, sc: StreamContext[T, R, E]
    ) -> tuple[Context, HandlerState]: ...

    async def consume_message(
        self,
        ctx: Context,
        sc: StreamContext[T, R, E],
        handler_state: HandlerState,
        value: T,
    ) -> None: ...

    async def end_request(
        self,
        ctx: Context,
        sc: StreamContext[T, R, E],
        err: BaseException | None,
        handler_state: HandlerState | None,
    ) -> None: ...


class _TemporalEndpointConsumer[Input, T, R, E](
    DataSourceEndpointConsumer[T, R, E], RuntimeEndpointConsumer
):
    def __init__(
        self,
        endpoint: DataSourceEndpoint,
        stream: TypedInputStream[T, R, E],
        connector: Connector,
        decode: Callable[[EndpointEnvelope], Input],
        invoke: Callable[[Context, Input, Callable[[Context], Awaitable[EndpointResult]]], Awaitable[EndpointResult]],
        owner: Callable[[], Context],
    ) -> None:
        super().__init__(endpoint, stream)
        self._pipeline_name, self._component_name = stream_grouping(stream)
        self._connector = connector
        self._decode = decode
        self._invoke = invoke
        self._owner = owner
        tracing = stream.environment.tracing
        self._tracing: Optional[Tracing] = tracing
        self._tracer: Optional[Tracer] = (
            tracing.tracer(stream.environment.service_config.name)
            if tracing is not None
            else None
        )
        # Stream IDs correlate upstream work, not concurrent local invocations.
        self._pending: dict[asyncio.Future[R], str] = {}
        self._current_result: ContextVar[Optional[asyncio.Future[R]]] = ContextVar(
            "temporal_endpoint_result", default=None
        )
        self._next_invocation = 0
        self._result_stream = stream.get_result_stream()
        if self._result_stream is not None:
            stream.set_result_consumer(_ResultConsumer(self))

    @property
    def id(self) -> int:
        return self.endpoint.id

    def consume_result(self, value: R) -> None:
        stream_id = request_stream_id.get()
        if not stream_id:
            self.endpoint.on_missing_stream_id()
            return
        pending = self._current_result.get()
        if pending is None or pending not in self._pending:
            self.endpoint.on_late_result(stream_id)
            return
        if pending.done():
            self.endpoint.on_duplicate_message_id(stream_id, stream_id)
            return
        pending.set_result(value)

    async def activate(self, envelope: EndpointEnvelope) -> EndpointResult:
        value = self._decode(envelope)
        deadline = (
            datetime.fromtimestamp(
                envelope.deadline_unix_nano / 1_000_000_000,
                tz=timezone.utc,
            )
            if envelope.deadline_unix_nano > 0
            else None
        )
        stream_token = request_stream_id.set(envelope.stream_id or None)
        priority_token = request_priority.set(envelope.priority)
        deadline_token = request_deadline.set(deadline)
        cancelled = asyncio.Event()
        cancelled_token = request_cancelled.set(cancelled)
        started = self.endpoint.on_request_start()
        error: Optional[Exception] = None
        future: Optional[asyncio.Future[R]] = None
        pending_token = None
        durable_span = False
        span = NOOP_SPAN
        try:
            with ExitStack() as scopes:
                if self._tracer is not None:
                    scopes.enter_context(
                        sampling_scope(
                            sampling_enabled()
                            or data_source_endpoint_tracing_enabled(
                                self.endpoint.environment, self.endpoint.id,
                            )
                        )
                    )
                if self._tracer is not None and sampling_enabled():
                    _, span = start_endpoint_span(
                        self._tracer,
                        "temporal.input",
                        self.stream.name,
                        self.endpoint.name,
                        pipeline_name=self._pipeline_name,
                        component_name=self._component_name,
                    )
                durable_span = (
                    span is not NOOP_SPAN and bind_durable_call_span(span)
                )
                if span is not NOOP_SPAN:
                    scopes.enter_context(span.scoped())
                try:
                    if self._result_stream is not None:
                        future = asyncio.get_running_loop().create_future()
                        self._next_invocation += 1
                        metric_id = str(self._next_invocation)
                        self._pending[future] = metric_id
                        pending_token = self._current_result.set(future)
                        self.endpoint.on_pending_add(metric_id)
                    async def complete(work: Context) -> EndpointResult:
                        if future is None:
                            return EndpointResult()
                        result = await wait_input_result(work, future)
                        result_stream = self._result_stream
                        if result_stream is None:
                            raise RuntimeError("Temporal endpoint result stream disappeared")
                        return EndpointResult(bytes(result_stream.serde.serialize(result)))

                    ctx = self._owner()
                    if deadline is not None:
                        ctx = ctx.bounded(timedelta(seconds=max(0.0, (deadline - datetime.now(timezone.utc)).total_seconds())))
                    return await self._invoke(ctx, value, complete)
                except Exception as exc:
                    if span is not NOOP_SPAN:
                        span_error(span, exc)
                    raise
        except asyncio.CancelledError:
            cancelled.set()
            raise
        except Exception as exc:
            error = exc
            raise
        finally:
            if future is not None:
                metric_id = self._pending.pop(future)
                if pending_token is not None:
                    self._current_result.reset(pending_token)
                self.endpoint.on_pending_remove(metric_id)
            if span is not NOOP_SPAN and not durable_span:
                span.end()
            self.endpoint.on_request_end(started, error)
            request_cancelled.reset(cancelled_token)
            request_deadline.reset(deadline_token)
            request_priority.reset(priority_token)
            request_stream_id.reset(stream_token)


def _get_or_create_datasource(
    connector_id: int,
    environment: ServiceExecutionEnvironment,
) -> tuple[DataSource, Connector]:
    connector = make_connector(connector_id, environment)
    existing = environment.get_datasource(connector_id)
    if existing is not None:
        return existing, connector
    datasource = _TemporalDataSource(connector_id, environment)
    environment.add_datasource(datasource)
    return datasource, connector


def _make_endpoint_consumer[Input, T, R, E](
    stream: TypedInputStream[T, R, E],
    decode: Callable[[EndpointEnvelope], Input],
    invoke: Callable[[Context, Input, Callable[[Context], Awaitable[EndpointResult]]], Awaitable[EndpointResult]],
    workflow_class: type[Any] | None = None,
) -> Consumer[T]:
    environment = stream.environment
    cfg = environment.config.get_endpoint_config_by_id(stream.endpoint_id)
    datasource, connector = _get_or_create_datasource(
        cfg.id_data_connector, environment
    )
    if datasource.get_endpoint(cfg.id) is not None:
        raise ValueError(f"Temporal source endpoint {cfg.name!r} already exists")
    endpoint = DataSourceEndpoint(datasource, cfg.id)
    datasource.add_endpoint(endpoint)
    consumer = _TemporalEndpointConsumer(
        endpoint, stream, connector, decode, invoke, connector.request_context
    )
    endpoint.add_endpoint_consumer(consumer)
    connector.register_endpoint(
        cfg.id,
        consumer.activate,
        lambda value: bytes(stream.serde.serialize(cast(T, value))),
        workflow_class,
    )
    environment.runtime.register_endpoint_consumer(consumer)
    return consumer


def make_direct_endpoint_consumer[T, R, E](
    stream: TypedInputStream[T, R, E],
    workflow_class: type[Any] | None = None,
) -> Consumer[T]:
    """Register a direct Activity-to-existing-input adapter."""

    async def invoke(ctx: Context, value: T, complete: Callable[[Context], Awaitable[EndpointResult]]) -> EndpointResult:
        await stream.consume(value)
        return await complete(ctx)

    return _make_endpoint_consumer(
        stream,
        lambda envelope: stream.serde.deserialize(envelope.payload),
        invoke,
        workflow_class,
    )


def make_direct_endpoint_consumer_with_handler[HandlerState, T, R, E](
    stream: TypedInputStream[T, R, E],
    handler: EndpointHandler[HandlerState, T, R, E],
    workflow_class: type[Any] | None = None,
) -> Consumer[T]:
    """Register a direct Temporal adapter through the user endpoint lifecycle."""

    async def invoke(ctx: Context, value: T, complete: Callable[[Context], Awaitable[EndpointResult]]) -> EndpointResult:
        return await run_source_request(ctx, stream, handler,
            lambda work, sc, state: handler.consume_message(work, sc, state, value), complete)

    return _make_endpoint_consumer(
        stream,
        lambda envelope: stream.serde.deserialize(envelope.payload),
        invoke,
        workflow_class,
    )


def make_schedule_endpoint_consumer[State, T, R, E](
    stream: TypedInputStream[T, R, E],
    function: ScheduleEndpointFunction[State, T, R, E],
    workflow_class: type[Any] | None = None,
) -> Consumer[T]:
    """Bind scheduled and on-demand activation to one typed endpoint."""

    def decode(envelope: EndpointEnvelope) -> tuple[bool, ScheduleTrigger | T]:
        if not envelope.scheduled:
            return False, stream.serde.deserialize(envelope.payload)
        if (
            not envelope.schedule_id
            or envelope.scheduled_at_unix_nano <= 0
            or envelope.fired_at_unix_nano <= 0
        ):
            raise ValueError(
                f"invalid Temporal schedule envelope for endpoint {envelope.endpoint_id}"
            )
        return (
            True,
            new_schedule_trigger(
                envelope.endpoint_id,
                envelope.schedule_id,
                datetime.fromtimestamp(
                    envelope.scheduled_at_unix_nano / 1_000_000_000,
                    tz=timezone.utc,
                ),
                datetime.fromtimestamp(
                    envelope.fired_at_unix_nano / 1_000_000_000,
                    tz=timezone.utc,
                ),
                ScheduleBackend.TEMPORAL,
            ),
        )

    async def invoke(ctx: Context, value: tuple[bool, ScheduleTrigger | T], complete: Callable[[Context], Awaitable[EndpointResult]]) -> EndpointResult:
        scheduled, payload = value

        async def consume(work: Context, sc: StreamContext[T, R, E], state: State) -> None:
            if scheduled:
                await function.consume_message(work, sc, state, cast(ScheduleTrigger, payload))
            else:
                await sc.collect(cast(T, payload))

        return await run_source_request(ctx, stream, function, consume, complete)

    return _make_endpoint_consumer(stream, decode, invoke, workflow_class)
