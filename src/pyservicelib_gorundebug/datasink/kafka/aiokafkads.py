#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

import asyncio
import random
import sys
from typing import Optional, Protocol, Callable, Awaitable, Any, cast

from aiokafka import AIOKafkaProducer  # type: ignore[import-not-found,import-untyped]
from aiokafka.admin import (  # type: ignore[import-not-found,import-untyped]
    AIOKafkaAdminClient,
    NewTopic,
)
from aiokafka.errors import (  # type: ignore[import-not-found,import-untyped]
    TopicAlreadyExistsError,
    for_code,
)

from ...runtime.stream_grouping import stream_grouping
from ...runtime.common import (
    Consumer, TypedSinkStream, TypedSinkStreamWithResult, ServiceExecutionEnvironment, Stream,
    SinkEndpoint, OutputEndpointConsumer,
)
from ...runtime.context import Context
from ...runtime.context.request import request_context_scope, stream_id_from_context
from ...datasource.kafka.aiokafkads import _wait_kafka_completion
from ...runtime.datasink import OutputDataSink, DataSinkEndpoint
from ...runtime.environment.tracing import (
    sampling_enabled,
    Tracer, Tracing, NOOP_SPAN, start_endpoint_span, span_error, string_attr,
)


class _CreateTopicsResponse(Protocol):
    # aiokafka builds these response fields dynamically from protocol schemas.
    topic_errors: list[tuple[str, int] | tuple[str, int, str | None]]


class Partitioner[T](Protocol):
    """Controls which Kafka partition a message lands on. Equivalent to Go's Partitioner."""
    def partition(self, value: T, num_partitions: int) -> int: ...


class SinkMessage[R]:
    """
    Passed to EndpointHandler.consume_message.
    Set key and value, then call send() or skip().
    Equivalent to Go's datasink/kafka SinkMessage.
    """

    key: Optional[bytes]
    value: Optional[bytes]
    _topic: str
    _send_fn: Callable
    _result_collect: Callable[[R], Any]
    _create_task: Callable[..., None]

    def __init__(
        self,
        topic: str,
        send_fn: Callable,
        result_collect: Callable[[R], Any],
        create_task: Callable[..., None],
    ):
        self.key = None
        self.value = None
        self._topic = topic
        self._send_fn = send_fn
        self._result_collect = result_collect
        self._create_task = create_task

    def topic(self) -> str:
        return self._topic

    def send(
        self,
        on_delivery: Callable[[int, int, Optional[Exception]], R],
    ) -> None:
        """Publish key/value asynchronously. on_delivery converts delivery result to R."""

        result_collect = self._result_collect

        def _delivery(partition: int, offset: int, err: Optional[Exception]) -> None:
            result = on_delivery(partition, offset, err)
            # Schedule delivery of the result into the pipeline
            self._create_task(result_collect, result)

        self._send_fn(self.key, self.value, _delivery)

    async def send_sync(self) -> "tuple[int, int, Optional[Exception]]":
        """Publish and block until delivery confirmed. Returns (partition, offset, error)."""
        done: asyncio.Future[tuple[int, int, Optional[Exception]]] = (
            asyncio.get_event_loop().create_future()
        )

        def _delivery(partition: int, offset: int, err: Optional[Exception]) -> None:
            if not done.done():
                done.set_result((partition, offset, err))

        self._send_fn(self.key, self.value, _delivery)
        return await done

    async def out(self, result: R) -> None:
        """Push result directly into the pipeline result stream."""
        coro = self._result_collect(result)
        if asyncio.iscoroutine(coro):
            await coro

    async def skip(self, result: R) -> None:
        """Push result without sending to Kafka."""
        await self.out(result)


class EndpointHandler[HandlerState, T, R](Protocol):
    """
    User-supplied handler for Kafka sink messages.

    Lifecycle:
        begin_request → consume_message → end_request

    The published message carries the stream ID of the current request in
    x-stream-id.

    Equivalent to Go's datasink/kafka EndpointHandler.
    """

    def begin_request(
        self,
        stream: Stream,
    ) -> HandlerState: ...

    async def consume_message(
        self,
        stream: Stream,
        handler_state: HandlerState,
        value: T,
        msg: SinkMessage[R],
    ) -> None: ...

    async def end_request(
        self,
        stream: Stream,
        err: Optional[Exception],
        handler_state: HandlerState,
    ) -> None: ...


class _AIOKafkaSinkDataSink(OutputDataSink):
    _producer: Optional[AIOKafkaProducer]
    _stopped: bool

    def __init__(self, connector_id: int, env: ServiceExecutionEnvironment):
        super().__init__(connector_id=connector_id, env=env)
        self._producer = None
        self._stopped = False
        self._shutdown_task: asyncio.Task[None] | None = None

    async def start(self, ctx: Context) -> None:
        if self._stopped:
            raise RuntimeError("Kafka sink is stopped")
        for ep in self.endpoints:
            await cast("_AIOKafkaSinkEndpoint", ep).start(ctx)
        enabled = [
            cast("_AIOKafkaSinkEndpoint", ep)
            for ep in self.endpoints
            if cast("_AIOKafkaSinkEndpoint", ep).enabled
        ]
        if not enabled:
            return

        cfg_ds = self.data_connector
        brokers = getattr(cfg_ds, 'brokers', None) or ''
        if not brokers:
            raise ValueError(f"No brokers configured for Kafka data sink '{self.name}'")

        await _create_topics(brokers, [ep.config for ep in enabled], cfg_ds)

        producer = AIOKafkaProducer(
            bootstrap_servers=brokers, **_client_options(cfg_ds)
        )
        await producer.start()
        self._producer = producer

    async def stop(self, ctx: Context) -> None:
        self._stopped = True
        if self._shutdown_task is None:
            self._shutdown_task = asyncio.create_task(self._drain(ctx))
            self._shutdown_task.add_done_callback(self._observe_shutdown)
        with request_context_scope(ctx):
            await _wait_kafka_completion(self._shutdown_task)

    @staticmethod
    def _observe_shutdown(task: asyncio.Task[None]) -> None:
        # Retain the outcome for repeat callers even if the first waiter expired.
        if not task.cancelled():
            task.exception()

    async def _drain(self, ctx: Context) -> None:
        for ep in self.endpoints:
            await cast("_AIOKafkaSinkEndpoint", ep).stop(ctx)
        if self._producer is not None:
            await self._producer.stop()

    async def send_message(
        self,
        topic: str,
        key: Optional[bytes],
        value: Optional[bytes],
        partition: Optional[int],
        headers: Optional[list[tuple[str, bytes]]],
        on_delivery: Callable[[int, int, Optional[Exception]], None],
    ) -> None:
        if self._producer is None or self._stopped:
            on_delivery(0, 0, RuntimeError("Kafka producer is stopped or not started"))
            return
        try:
            fut = await self._producer.send(
                topic, value=value, key=key, partition=partition, headers=headers
            )
            record_metadata = await fut
            on_delivery(record_metadata.partition, record_metadata.offset, None)
        except Exception as e:
            on_delivery(0, 0, e)

    async def partitions_for(self, topic: str) -> int:
        if self._producer is None or self._stopped:
            raise RuntimeError("Kafka producer is stopped or not started")
        partitions = await self._producer.partitions_for(topic)
        if not partitions:
            raise RuntimeError(f"Kafka topic {topic!r} has no partitions")
        return len(partitions)


class _AIOKafkaSinkEndpoint(DataSinkEndpoint):
    topic: str
    enabled: bool

    def __init__(self, data_sink: _AIOKafkaSinkDataSink, id_endpoint: int):
        super().__init__(data_sink=data_sink, id_endpoint=id_endpoint)
        self.enabled = False
        cfg = data_sink.environment.config.get_endpoint_config_by_id(id_endpoint)
        self.topic = getattr(cfg, 'topic', '') or ''

    async def start(self, ctx: Context) -> None:
        cfg = self.environment.config.get_endpoint_config_by_id(self.id)
        self.enabled = bool(getattr(cfg, 'enabled', False))
        await self.start_endpoint_consumers(ctx)

    async def stop(self, ctx: Context) -> None:
        await self.stop_endpoint_consumers(ctx)

class _AIOKafkaEndpointConsumer[HandlerState, T, R](Consumer[T], OutputEndpointConsumer):
    _endpoint: _AIOKafkaSinkEndpoint
    _stream: TypedSinkStream[T, R] | TypedSinkStreamWithResult[T, R, Any]
    _handler: EndpointHandler[HandlerState, T, R]
    _partitioner: Optional[Partitioner[T]]
    _tracer: Optional[Tracer]

    def __init__(
        self,
        endpoint: _AIOKafkaSinkEndpoint,
        stream: TypedSinkStream[T, R] | TypedSinkStreamWithResult[T, R, Any],
        handler: EndpointHandler[HandlerState, T, R],
        result_collect: Callable[[R], Awaitable[None]],
        partitioner: Optional[Partitioner[T]] = None,
        tracer: Optional[Tracer] = None,
    ):
        self._endpoint = endpoint
        self._pipeline_name, self._component_name = stream_grouping(stream)
        self._stream = stream
        self._handler = handler
        self._result_collect = result_collect
        self._partitioner = partitioner
        self._tracing: Optional[Tracing] = stream.environment.tracing
        self._tracer = tracer
        self._enabled = False

        stream.set_sink_consumer(self)
        endpoint.add_endpoint_consumer(self)

    @property
    def endpoint(self) -> SinkEndpoint:
        return self._endpoint

    async def start(self, ctx: Context) -> None:
        self._enabled = self._endpoint.enabled

    async def stop(self, ctx: Context) -> None:
        self._enabled = False

    async def consume(self, value: T) -> None:
        if not getattr(self, "_enabled", True):
            return
        stream = self._stream
        sid = stream_id_from_context() or ""

        ep = self._endpoint
        span = NOOP_SPAN
        if self._tracer is not None and sampling_enabled():
            _, span = start_endpoint_span(
                self._tracer,
                "kafka.output",
                stream.name,
                ep.name,
                "stream_id",
                sid,
                pipeline_name=self._pipeline_name,
                component_name=self._component_name,
            )
        start_time: Optional[float] = None
        end_err: BaseException | None = None
        began = False
        span_scope = None
        if span is not NOOP_SPAN:
            span_scope = span.scoped()
            span_scope.__enter__()
        try:
            try:
                try:
                    handler_state = self._handler.begin_request(stream)
                    began = True
                except Exception as err:
                    ep.on_begin_request_failed(err)
                    if span is not None and span is not NOOP_SPAN:
                        span_error(span, err)
                        span.add_event("begin_request.error", string_attr("error", str(err)))
                    return
                if span is not None and span is not NOOP_SPAN:
                    span.add_event("begin_request")
                start_time = ep.on_request_start()

                ds = cast(_AIOKafkaSinkDataSink, ep.datasink)

                def _send_fn(
                    key: Optional[bytes],
                    val: Optional[bytes],
                    on_delivery: Callable,
                ) -> None:
                    tracing = self._tracing
                    carrier: dict[str, str] = {}
                    if tracing is not None:
                        tracing.inject(carrier)
                        if sampling_enabled():
                            carrier["x-trace"] = "1"
                    if sid:
                        carrier["x-stream-id"] = sid
                    headers: Optional[list[tuple[str, bytes]]] = [
                        (name, item.encode("utf-8"))
                        for name, item in carrier.items()
                    ] or None
                    async def _send_message() -> None:
                        try:
                            partitions = await ds.partitions_for(ep.topic)
                            partition = (
                                self._partitioner.partition(value, partitions)
                                if self._partitioner is not None
                                else random.randrange(partitions)
                            )
                        except Exception as err:
                            on_delivery(0, 0, err)
                            return
                        await ds.send_message(
                            ep.topic, key, val, partition, headers, on_delivery
                        )

                    ep.environment.runtime.create_task(
                        _send_message,
                    )

                msg: SinkMessage[R] = SinkMessage[R](
                    topic=ep.topic,
                    send_fn=_send_fn,
                    result_collect=self._result_collect,
                    create_task=ep.environment.runtime.create_task,
                )

                try:
                    await self._handler.consume_message(stream, handler_state, value, msg)
                    if span is not None and span is not NOOP_SPAN:
                        span.add_event("consume_message")
                except Exception as err:
                    if span is not None and span is not NOOP_SPAN:
                        span_error(span, err)
                        span.add_event("consume_message.error", string_attr("error", str(err)))
                    end_err = err
            except BaseException as err:
                end_err = err
                raise
            finally:
                try:
                    if began:
                        await self._handler.end_request(stream, end_err, handler_state)
                except BaseException as err:
                    if end_err is None:
                        end_err = err
                    raise
                finally:
                    if span_scope is not None:
                        span_scope.__exit__(*sys.exc_info())
        finally:
            if start_time is not None:
                ep.on_request_end(start_time, end_err)
            if span is not NOOP_SPAN:
                span.end()


def _make_tracer(stream: Stream, env: ServiceExecutionEnvironment) -> Optional[Tracer]:
    tracing = env.tracing
    if tracing is None:
        return None
    return tracing.tracer(env.service_name)


def _client_options(config: Any) -> dict[str, Any]:
    # Current aiokafka always negotiates the broker protocol; api_version is a
    # deprecated no-op. request_timeout_ms is its public connection/request
    # timeout control and uses the same millisecond unit as Go's dialTimeout.
    dial_timeout = float(getattr(config, "dial_timeout", 0.0) or 0.0)
    result: dict[str, Any] = ({"request_timeout_ms": max(1, int(dial_timeout))}
                              if dial_timeout > 0 else {})
    protocol = getattr(config, "security_protocol", None)
    protocol = getattr(protocol, "value", protocol) or "PLAINTEXT"
    result["security_protocol"] = protocol
    if protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
        username = getattr(config, "username", None)
        password = getattr(config, "password", None)
        if not username or not password:
            raise ValueError("Kafka SASL username and password must both be configured")
        mechanism = getattr(config, "sasl_mechanism", None)
        result["sasl_mechanism"] = getattr(mechanism, "value", mechanism) or "PLAIN"
        result["sasl_plain_username"] = username
        result["sasl_plain_password"] = password
    return result


async def _create_topics(
    brokers: str, endpoint_configs: list[Any], connector_config: Any = None
) -> None:
    topics: list[NewTopic] = []
    names: set[str] = set()
    for cfg in endpoint_configs:
        topic = getattr(cfg, "topic", "") or ""
        if not getattr(cfg, "create_topic", False) or topic in names:
            continue
        if not topic:
            raise ValueError("Kafka endpoint configured to create an empty topic")
        names.add(topic)
        topics.append(
            NewTopic(
                name=topic,
                num_partitions=max(1, int(getattr(cfg, "partitions", 0) or 0)),
                replication_factor=max(
                    1, int(getattr(cfg, "replication_factor", 0) or 0)
                ),
            )
        )
    if not topics:
        return

    admin = AIOKafkaAdminClient(
        bootstrap_servers=brokers, **_client_options(connector_config)
    )
    await admin.start()
    try:
        response = cast(_CreateTopicsResponse, await admin.create_topics(topics))
        for topic_error in response.topic_errors:
            topic, error_code, *messages = topic_error
            if error_code in (0, TopicAlreadyExistsError.errno):
                continue
            message = messages[0] if messages else ""
            error_type = for_code(error_code)
            raise error_type(f"Could not create Kafka topic {topic!r}: {message}")
    finally:
        await admin.close()


def make_aiokafka_endpoint_consumer[HandlerState, T, R](
    stream: TypedSinkStream[T, R],
    handler: "EndpointHandler[HandlerState, T, R]",
    partitioner: Optional["Partitioner[T]"] = None,
) -> Consumer[T]:
    """
    Creates an aiokafka sink endpoint consumer.
    Equivalent to Go's MakeSaramaKafkaEndpointConsumer (datasink/kafka).
    """
    return _make_endpoint_consumer(stream, handler, stream.error_stream.consume, partitioner)


def make_aiokafka_endpoint_consumer_with_result[HandlerState, T, R, E](
    stream: TypedSinkStreamWithResult[T, R, E],
    handler: "EndpointHandler[HandlerState, T, R]",
    partitioner: Optional["Partitioner[T]"] = None,
) -> Consumer[T]:
    """Bind delivery results to the explicit SinkWithResult continuation."""
    return _make_endpoint_consumer(stream, handler, stream.consume_result, partitioner)


def _make_endpoint_consumer[HandlerState, T, R](
    stream: TypedSinkStream[T, R] | TypedSinkStreamWithResult[T, R, Any],
    handler: EndpointHandler[HandlerState, T, R],
    result_collect: Callable[[R], Awaitable[None]],
    partitioner: Optional[Partitioner[T]],
) -> Consumer[T]:
    env = stream.environment
    cfg_ep = env.config.get_endpoint_config_by_id(stream.endpoint_id)
    datasink = env.get_datasink(cfg_ep.id_data_connector)
    if datasink is None:
        cfg_ds = env.config.get_data_connector_by_id(cfg_ep.id_data_connector)
        datasink = _AIOKafkaSinkDataSink(connector_id=cfg_ds.id, env=env)
        env.add_datasink(datasink)
    ds = cast(_AIOKafkaSinkDataSink, datasink)

    endpoint = ds.get_endpoint(stream.endpoint_id)
    if endpoint is None:
        endpoint = _AIOKafkaSinkEndpoint(data_sink=ds, id_endpoint=stream.endpoint_id)
        ds.add_endpoint(endpoint)

    return _AIOKafkaEndpointConsumer[HandlerState, T, R](
        endpoint=cast(_AIOKafkaSinkEndpoint, endpoint),
        stream=stream,
        handler=handler,
        result_collect=result_collect,
        partitioner=partitioner,
        tracer=_make_tracer(stream, env),
    )
