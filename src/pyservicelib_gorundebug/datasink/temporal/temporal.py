#  Copyright (c) 2026 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#  Licensed under the MIT License. See LICENSE for details.

"""Submit ordinary sink values to symmetric Temporal endpoints."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from datetime import timezone
from typing import Any, Optional, Protocol, cast

from ...runtime.stream_grouping import stream_grouping
from ...runtime.common import (
    Consumer,
    DataSink,
    OutputEndpointConsumer,
    RuntimeEndpointConsumer,
    ServiceStream,
    ServiceExecutionEnvironment,
    TypedSinkStream,
    TypedSinkStreamWithResult,
)
from ...runtime.context import (
    Context,
    new_stream_id,
    priority_from_context,
    request_deadline,
    stream_id_from_context,
)
from ...runtime.datasink import DataSinkEndpoint, OutputDataSink
from ...runtime.environment.tracing import (
    sampling_enabled,
    NOOP_SPAN,
    Tracer,
    Tracing,
    span_error,
    start_endpoint_span,
)
from ...datasource.temporal.connector import Connector, EndpointEnvelope, make_connector
from ...datasource.temporal.submission_options import SubmissionOptions
from ...runtime.serde import TypedStreamSerde


class _TemporalDataSink(OutputDataSink):
    def __init__(
        self, connector_id: int, environment: ServiceExecutionEnvironment
    ) -> None:
        super().__init__(connector_id, environment)
        self._active: set[asyncio.Task[Any]] = set()

    async def start(self, ctx: Context) -> None:
        del ctx

    async def stop(self, ctx: Context) -> None:
        del ctx
        while self._active:
            await asyncio.gather(*tuple(self._active), return_exceptions=True)

    def enter(self) -> asyncio.Task[Any]:
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError("Temporal sink submission has no asyncio task")
        self._active.add(task)
        return task

    def leave(self, task: asyncio.Task[Any]) -> None:
        self._active.discard(task)


class EndpointHandler[HandlerState, T](Protocol):
    """User lifecycle and stable message identity for a Temporal submission."""

    def get_message_id(
        self,
        stream: ServiceStream,
        handler_state: HandlerState,
        value: T,
    ) -> str: ...

    async def begin_request(self, stream: ServiceStream) -> HandlerState: ...

    async def end_request(
        self,
        stream: ServiceStream,
        error: Optional[Exception],
        state: HandlerState,
    ) -> None: ...


_HANDLER_METHODS = ("begin_request", "get_message_id", "end_request")


def _require_handler(stream: ServiceStream, handler: object) -> None:
    """Report an incomplete user handler at startup, not on its first request."""

    missing = [
        name for name in _HANDLER_METHODS if not callable(getattr(handler, name, None))
    ]
    if missing:
        raise TypeError(
            f"{type(handler).__name__} of Temporal sink {stream.name!r} does not implement "
            f"{', '.join(missing)}; get_message_id returns the job identity, "
            "stream_id_from_context() or \"\" by default"
        )


class _DirectEndpointHandler[T]:
    def get_message_id(
        self, stream: ServiceStream, handler_state: None, value: T
    ) -> str:
        del stream, handler_state, value
        return stream_id_from_context() or ""

    async def begin_request(self, stream: ServiceStream) -> None:
        del stream

    async def end_request(
        self, stream: ServiceStream, error: Optional[Exception], state: None
    ) -> None:
        del stream, error, state


class _TemporalSinkConsumer[HandlerState, T, R, E](
    Consumer[T], OutputEndpointConsumer, RuntimeEndpointConsumer
):
    def __init__(
        self,
        endpoint: DataSinkEndpoint,
        datasink: _TemporalDataSink,
        connector: Connector,
        stream: TypedSinkStream[T, E] | TypedSinkStreamWithResult[T, R, E],
        handler: EndpointHandler[HandlerState, T],
        input_serde: TypedStreamSerde[T],
        result_serde: Optional[TypedStreamSerde[R]],
        emit_result: Optional[Callable[[R], Awaitable[None]]],
        options: Callable[[T], SubmissionOptions] | None = None,
    ) -> None:
        self._endpoint = endpoint
        self._datasink = datasink
        self._connector = connector
        self._pipeline_name, self._component_name = stream_grouping(stream)
        self._stream = stream
        self._handler = handler
        self._input_serde = input_serde
        self._result_serde = result_serde
        self._emit_result = emit_result
        self._options = options
        tracing = endpoint.datasink.environment.tracing
        self._tracing: Optional[Tracing] = tracing
        self._tracer: Optional[Tracer] = (
            tracing.tracer(endpoint.datasink.environment.service_name)
            if tracing is not None
            else None
        )

    @property
    def endpoint(self) -> DataSinkEndpoint:
        return self._endpoint

    @property
    def id(self) -> int:
        return self.endpoint.id

    async def consume(self, value: T) -> None:
        active_task = self._datasink.enter()
        started = self.endpoint.on_request_start()
        error: Optional[Exception] = None
        span = NOOP_SPAN
        if self._tracer is not None and sampling_enabled():
            _, span = start_endpoint_span(
                self._tracer,
                "temporal.output",
                self._stream.name,
                self.endpoint.name,
                pipeline_name=self._pipeline_name,
                component_name=self._component_name,
            )
        state: HandlerState | None = None
        begun = False
        try:
            with ExitStack() as scopes:
                if span is not NOOP_SPAN:
                    scopes.enter_context(span.scoped())
                state = await self._handler.begin_request(self._stream)
                begun = True
                message_id = (
                    self._handler.get_message_id(self._stream, state, value)
                    or new_stream_id()
                )
                stream_id = stream_id_from_context() or message_id
                priority = priority_from_context()
                deadline = request_deadline.get()
                deadline_nanos = 0
                if deadline is not None:
                    if deadline.tzinfo is None:
                        deadline = deadline.replace(tzinfo=timezone.utc)
                    deadline_nanos = int(deadline.timestamp() * 1_000_000_000)
                envelope = EndpointEnvelope(
                    version=1,
                    endpoint_id=self.endpoint.id,
                    message_id=message_id,
                    stream_id=stream_id,
                    priority=priority if priority is not None else 0,
                    deadline_unix_nano=deadline_nanos,
                    payload=bytes(self._input_serde.serialize(value)),
                )
                if self._options is None:
                    result = await self._connector.submit_endpoint(
                        self.endpoint.id, envelope, self._result_serde is not None
                    )
                else:
                    result = await self._connector.submit_endpoint_with_options(
                        self.endpoint.id, envelope, self._result_serde is not None,
                        self._options(value),
                    )
                if self._result_serde is not None:
                    result_value = self._result_serde.deserialize(result.payload)
                    if self._emit_result is None:
                        raise RuntimeError("Temporal result consumer is not configured")
                    await self._emit_result(result_value)
        except BaseException as exc:
            error = exc
            if span is not NOOP_SPAN:
                span_error(span, exc)
            raise
        finally:
            try:
                if begun:
                    await self._handler.end_request(self._stream, error, cast(HandlerState, state))
            except BaseException as exc:
                if error is None:
                    error = exc
                raise
            finally:
                if span is not NOOP_SPAN:
                    span.end()
                self.endpoint.on_request_end(started, error)
                self._datasink.leave(active_task)


def _get_or_create_datasink(
    connector_id: int,
    environment: ServiceExecutionEnvironment,
) -> tuple[_TemporalDataSink, Connector]:
    connector = make_connector(connector_id, environment)
    existing = environment.get_datasink(connector_id)
    if existing is not None:
        if not isinstance(existing, _TemporalDataSink):
            raise ValueError(
                f"data sink id={connector_id} is not a Temporal data sink"
            )
        return existing, connector
    datasink = _TemporalDataSink(connector_id, environment)
    environment.add_datasink(datasink)
    return datasink, connector


def _create_endpoint(
    stream: TypedSinkStream[object, object]
    | TypedSinkStreamWithResult[object, object, object],
) -> tuple[DataSinkEndpoint, _TemporalDataSink, Connector]:
    environment = stream.environment
    cfg = environment.config.get_endpoint_config_by_id(stream.endpoint_id)
    datasink, connector = _get_or_create_datasink(cfg.id_data_connector, environment)
    existing = datasink.get_endpoint(cfg.id)
    if existing is not None and not isinstance(existing, DataSinkEndpoint):
        raise ValueError(
            f"Temporal sink endpoint {cfg.name!r} has an invalid runtime type"
        )
    endpoint = existing or DataSinkEndpoint(datasink, cfg.id)
    if existing is None:
        datasink.add_endpoint(endpoint)
    connector.register_endpoint_submission(cfg.id)
    return endpoint, datasink, connector


def make_endpoint_consumer[HandlerState, T, E](
    stream: TypedSinkStream[T, E],
    handler: EndpointHandler[HandlerState, T],
    *, options: Callable[[T], SubmissionOptions] | None = None,
) -> Consumer[T]:
    """Create a submission-only Temporal endpoint sink."""

    _require_handler(stream, handler)
    endpoint, datasink, connector = _create_endpoint(stream)  # type: ignore[arg-type]
    consumer = _TemporalSinkConsumer[HandlerState, T, object, E](
        endpoint, datasink, connector, stream, handler, stream.serde, None, None, options
    )
    endpoint.add_endpoint_consumer(consumer)
    stream.set_sink_consumer(consumer)
    stream.environment.runtime.register_endpoint_consumer(consumer)
    return consumer


def make_direct_endpoint_consumer[T, E](
    stream: TypedSinkStream[T, E],
    *, options: Callable[[T], SubmissionOptions] | None = None,
) -> Consumer[T]:
    return make_endpoint_consumer(stream, _DirectEndpointHandler[T](), options=options)


def make_endpoint_consumer_with_result[HandlerState, T, R, E](
    stream: TypedSinkStreamWithResult[T, R, E],
    handler: EndpointHandler[HandlerState, T],
    *, options: Callable[[T], SubmissionOptions] | None = None,
) -> Consumer[T]:
    """Create a Temporal sink that emits the existing endpoint result."""

    _require_handler(stream, handler)
    endpoint, datasink, connector = _create_endpoint(stream)  # type: ignore[arg-type]
    consumer = _TemporalSinkConsumer[HandlerState, T, R, E](
        endpoint,
        datasink,
        connector,
        stream,
        handler,
        stream.input_serde,
        stream.serde,
        stream.consume_result,
        options,
    )
    endpoint.add_endpoint_consumer(consumer)
    stream.set_sink_consumer(consumer)
    stream.environment.runtime.register_endpoint_consumer(consumer)
    return consumer


def make_direct_endpoint_consumer_with_result[T, R, E](
    stream: TypedSinkStreamWithResult[T, R, E],
    *, options: Callable[[T], SubmissionOptions] | None = None,
) -> Consumer[T]:
    return make_endpoint_consumer_with_result(stream, _DirectEndpointHandler[T](), options=options)
