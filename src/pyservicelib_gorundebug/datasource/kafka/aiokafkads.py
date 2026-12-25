#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

import asyncio
import inspect
from collections import deque
from contextvars import copy_context
from datetime import datetime, timezone
from contextlib import nullcontext, ExitStack
from typing import Optional, Protocol, Any, Callable, Awaitable, cast

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener  # type: ignore[import-not-found,import-untyped]
from aiokafka.admin import (  # type: ignore[import-not-found,import-untyped]
    AIOKafkaAdminClient,
    NewTopic,
)
from aiokafka.errors import (  # type: ignore[import-not-found,import-untyped]
    TopicAlreadyExistsError,
    for_code,
)
from aiokafka.structs import (  # type: ignore[import-not-found,import-untyped]
    ConsumerRecord,
    TopicPartition,
)

from ...runtime.stream_grouping import stream_grouping
from ...runtime.common import (
    TypedInputStream, ServiceExecutionEnvironment,
    Consumer, StreamContext, CollectFunc,
)
from ...runtime.context import Context
from ...runtime.context.request import (
    new_stream_id, with_stream_id, stream_id_from_context,
    request_context_scope, request_cancelled, request_deadline,
)
from ...runtime.datasource import DataSourceEndpointConsumer, InputDataSource, DataSourceEndpoint
from .._pending_requests import PendingRequests
from ...runtime.environment.tracing import (
    Tracer, Tracing, Span, NOOP_SPAN, start_endpoint_span, span_error, string_attr,
    data_source_endpoint_tracing_enabled, sampling_enabled, sampling_scope,
    sampling_requested_by_carrier,
)



class _CreateTopicsResponse(Protocol):
    # aiokafka builds these response fields dynamically from protocol schemas.
    topic_errors: list[tuple[str, int] | tuple[str, int, str | None]]


class CheckpointRestoreError(RuntimeError):
    """No message admission is permitted from an unconfirmed restored position."""


def _checkpoint_copy(offsets: dict[int, int] | None) -> dict[int, int] | None:
    if offsets is None:
        return None
    copied = dict(offsets)
    for partition, next_offset in copied.items():
        if (type(partition) is not int or type(next_offset) is not int
                or not 0 <= partition <= 2**31-1 or not 0 <= next_offset <= 2**63-1):
            raise CheckpointRestoreError("invalid checkpoint partition or next offset")
    return copied


class _CheckpointListener(ConsumerRebalanceListener):
    def __init__(self, endpoint):
        self.endpoint = endpoint

    async def on_partitions_revoked(self, partitions):
        await self.endpoint._checkpoint_revoked(partitions)

    async def on_partitions_assigned(self, partitions):
        await self.endpoint._checkpoint_assigned(partitions)


class ConsumerMessage:
    """
    Wraps an aiokafka ConsumerRecord with Commit/MarkMessage helpers.
    Equivalent to Go's datasource/kafka ConsumerMessage.
    """

    key: Optional[bytes]
    value: Optional[bytes]
    topic: str
    partition: int
    offset: int

    _record: ConsumerRecord
    _consumer: AIOKafkaConsumer

    def __init__(
        self,
        record: ConsumerRecord,
        consumer: AIOKafkaConsumer,
        mark_message: "Callable[[ConsumerRecord, str], None]",
        commit_message: Callable[[], Awaitable[None]] | None = None,
    ):
        self._record = record
        self._consumer = consumer
        self.key = record.key
        self.value = record.value
        self.topic = record.topic
        self.partition = record.partition
        self.offset = record.offset
        self._mark_message = mark_message
        self._commit_message = commit_message

    async def commit(self) -> None:
        """Manually commit this message's offset."""
        if self._commit_message is not None:
            await self._commit_message()
            return
        from aiokafka import TopicPartition  # type: ignore[import-untyped]
        tp = TopicPartition(self.topic, self.partition)
        await self._consumer.commit({tp: self.offset + 1})

    def mark_message(self, metadata: str = "") -> None:
        """Mark this offset for the managed periodic commit, as Sarama does."""
        self._mark_message(self._record, metadata)


class ResultCallback[HandlerState, T, R, E](Protocol):
    """Return True to deregister; False to keep active. Equivalent to Go's kafka ResultCallback."""
    def __call__(
        self,
        sc: StreamContext[T, R, E],
        handler_state: HandlerState,
        value: R,
    ) -> bool: ...


class ResultContext[HandlerState, T, R, E]:
    """Holds result callbacks for a single Kafka message. Equivalent to Go's kafka ResultContext."""

    __slots__ = ("_handler_state", "_done", "_callbacks", "_span", "_once", "_error")

    _handler_state: HandlerState
    _done: asyncio.Future[None]
    _callbacks: dict[str, Any]
    _span: Optional[Span]
    _once: bool

    def __init__(self, handler_state: HandlerState):
        self._handler_state = handler_state
        self._done = asyncio.get_running_loop().create_future()
        self._callbacks = {}
        self._span = None
        self._once = False
        self._error: Exception | None = None

    def set_result_callback(
        self,
        message_id: str,
        cb: "ResultCallback[HandlerState, T, R, E]",
    ) -> None:
        self._callbacks[message_id] = cb

    def done(self) -> None:
        if not self._once:
            self._once = True
            if self._span is not None and self._span is not NOOP_SPAN:
                self._span.add_event("done_called")
        if not self._done.done():
            self._done.set_result(None)


class _NoopResultContext:
    __slots__ = ()

    def set_result_callback(self, message_id: str, cb: Any) -> None:
        del message_id, cb

    def done(self) -> None:
        pass


_NOOP_RESULT_CONTEXT = _NoopResultContext()


class EndpointHandler[HandlerState, T, R, E](Protocol):
    """
    User-supplied handler for Kafka source messages.

    Lifecycle with result stream:
        begin_request → consume_message → [await done] → end_request

    Lifecycle without result stream:
        begin_request → consume_message → end_request

    concurrency() controls maximum parallel message processing (0 = unlimited).
    Equivalent to Go's datasource/kafka EndpointHandler.
    """

    def restore_checkpoint(self, sc: StreamContext[T, R, E]) -> dict[int, int] | None | Awaitable[dict[int, int] | None]:
        """Already restored durable next offsets; None keeps broker positions.

        Called before startup and on assignments using the owner request context.
        Non-None covers all assigned partitions and permits committing its prefix.
        Read available state; do not download snapshots inside rebalance.
        """
        ...

    def concurrency(self, sc: StreamContext[T, R, E]) -> int: ...

    async def on_error(self, sc: StreamContext[T, R, E], err: Exception) -> None:
        """Report a transport failure without message state; do not select retry policy."""
        ...

    async def begin_request(
        self,
        sc: StreamContext[T, R, E],
    ) -> HandlerState: ...

    async def consume_message(
        self,
        sc: StreamContext[T, R, E],
        handler_state: HandlerState,
        msg: ConsumerMessage,
        result_ctx: "ResultContext[HandlerState, T, R, E]",
    ) -> None: ...

    def get_message_id(
        self,
        sc: StreamContext[T, R, E],
        handler_state: HandlerState,
        value: R,
    ) -> str: ...

    async def end_request(
        self,
        sc: StreamContext[T, R, E],
        err: Optional[Exception],
        handler_state: HandlerState,
    ) -> None: ...


class _AIOKafkaDataSource(InputDataSource):

    def __init__(self, connector_id: int, env: ServiceExecutionEnvironment):
        super().__init__(connector_id, env)
        self._owner: Context | None = None
        self._stopped = False
        self._start_task: asyncio.Task[None] | None = None
        self._shutdown_task: asyncio.Task[None] | None = None
        self._active_endpoints: list[_AIOKafkaEndpoint] = []
        self._admin_client: AIOKafkaAdminClient | None = None
        self._admin_close_task: asyncio.Task[None] | None = None

    async def start(self, ctx: Context) -> None:
        if ctx.is_expired:
            raise RuntimeError("Kafka datasource context is cancelled or expired")
        if self._stopped:
            raise RuntimeError("Kafka datasource has stopped or is still draining")
        if self._start_task is not None:
            raise RuntimeError("Kafka datasource is already starting or started")
        self._owner = ctx.child()
        self._start_task = asyncio.create_task(self._start(self._owner))
        try:
            with request_context_scope(ctx):
                await _wait_kafka_completion(self._start_task)
        except BaseException:
            self._begin_shutdown(ctx)
            raise

    async def _start(self, ctx: Context) -> None:
        enabled_configs = [ep.config for ep in self.endpoints
                           if bool(getattr(ep.config, "enabled", False))]
        if not enabled_configs:
            return
        cfg_ds = self.data_connector
        brokers = getattr(cfg_ds, "brokers", None) or ""
        if not brokers:
            raise ValueError(f"No brokers configured for Kafka data source '{self.name}'")
        await _create_topics(brokers, enabled_configs, cfg_ds, owner=self)
        for ep in self.endpoints:
            if self._stopped or ctx.is_expired:
                raise asyncio.CancelledError("Kafka datasource startup cancelled")
            endpoint = cast("_AIOKafkaEndpoint", ep)
            self._active_endpoints.append(endpoint)
            await endpoint.start(ctx)

    async def _close_admin(self) -> None:
        if self._admin_client is None:
            return
        if self._admin_close_task is None:
            self._admin_close_task = asyncio.create_task(self._admin_client.close())
            self._admin_close_task.add_done_callback(_AIOKafkaTypedEndpointConsumer._observe_drain)
        await asyncio.shield(self._admin_close_task)
        self._admin_client = None

    def _begin_shutdown(self, ctx: Context) -> asyncio.Task[None]:
        self._stopped = True
        if self._owner is not None:
            self._owner.cancel()
        drain = self._shutdown_task
        if drain is None or (drain.done() and (drain.cancelled() or drain.exception() is not None)):
            drain = asyncio.create_task(self._drain(ctx))
            self._shutdown_task = drain
            drain.add_done_callback(_AIOKafkaTypedEndpointConsumer._observe_drain)
        return drain

    async def stop(self, ctx: Context) -> None:
        drain = self._begin_shutdown(ctx)
        with request_context_scope(ctx):
            await _wait_kafka_completion(drain)

    async def _drain(self, ctx: Context) -> None:
        if self._start_task is not None:
            if not self._start_task.done() and not self._start_task.cancelling():
                self._start_task.cancel()
            await asyncio.gather(self._start_task, return_exceptions=True)
        errors: list[BaseException] = []
        for endpoint in tuple(reversed(self._active_endpoints)):
            try:
                await endpoint.stop(ctx)
            except BaseException as error:
                errors.append(error)
            else:
                self._active_endpoints.remove(endpoint)
        try:
            await self._close_admin()
        except BaseException as error:
            errors.append(error)
        if errors:
            raise errors[0]


class _AIOKafkaEndpoint(DataSourceEndpoint):
    _consumer_obj: Optional["_AIOKafkaTypedEndpointConsumer"]

    def __init__(self, datasource: _AIOKafkaDataSource, id_endpoint: int):
        super().__init__(datasource=datasource, id_endpoint=id_endpoint)
        self._consumer_obj = None

    async def start(self, ctx: Context) -> None:
        if self._consumer_obj is not None:
            await self._consumer_obj.start(ctx)

    async def stop(self, ctx: Context) -> None:
        if self._consumer_obj is not None:
            await self._consumer_obj.stop(ctx)

class _ResultConsumerProxy[R](Consumer[R]):
    def __init__(self, consumer: "_AIOKafkaTypedEndpointConsumer") -> None:  # type: ignore[type-arg]
        self._consumer = consumer

    async def consume(self, value: R) -> None:
        await self._consumer._consume_result(value)  # type: ignore[arg-type]


class _AIOKafkaTypedEndpointConsumer[HandlerState, T, R, E](DataSourceEndpointConsumer[T, R, E]):
    _handler: EndpointHandler[HandlerState, T, R, E]
    _sc: StreamContext[T, R, E]
    _has_result: bool
    _pending: PendingRequests[ResultContext[HandlerState, T, R, E]]
    _kafka_consumer: Optional[AIOKafkaConsumer]
    _runner_task: Optional[asyncio.Task]
    _auto_commit_task: Optional[asyncio.Task]
    _stopped: bool
    _active_count: int
    _concurrency_changed: asyncio.Condition
    _message_tasks: set[asyncio.Task[None]]
    _partition_locks: dict[tuple[str, int], asyncio.Lock]
    _marked_offsets: dict[TopicPartition, int]
    _tracing: Optional[Tracing]
    _tracer: Optional[Tracer]

    def __init__(
        self,
        endpoint: _AIOKafkaEndpoint,
        stream: TypedInputStream[T, R, E],
        handler: EndpointHandler[HandlerState, T, R, E],
        tracer: Optional[Tracer],
    ):
        super().__init__(endpoint=endpoint, input_stream=stream)
        self._handler = handler
        self._has_result = stream.get_result_stream() is not None
        self._pending = PendingRequests()
        self._kafka_consumer = None
        self._runner_task = None
        self._auto_commit_task = None
        self._owner: Context | None = None
        self._shutdown_task: asyncio.Task[None] | None = None
        self._start_task: asyncio.Task[None] | None = None
        self._transport_close_task: asyncio.Task[None] | None = None
        self._message_errors: list[BaseException] = []
        self._stopped = False
        self._active_count = 0
        self._concurrency_changed = asyncio.Condition()
        self._message_tasks = set()
        self._partition_queues = {}
        self._paused_partitions = set()
        self._partition_prefetch = 1
        self._marked_offsets = {}
        self._restoring = False
        self._checkpoint_error: BaseException | None = None
        self._assigned_partitions: set[TopicPartition] = set()
        self._failed_partitions: set[TopicPartition] = set()
        self._assignment_epochs: dict[TopicPartition, int] = {}
        self._partition_tasks: dict[TopicPartition, asyncio.Task[None]] = {}
        self._commit_lock = asyncio.Lock()
        self._tracing = stream.environment.tracing
        self._tracer = tracer

        self._pipeline_name, self._component_name = stream_grouping(stream)
        self._sc = StreamContext[T, R, E](
            stream=stream,
            result_stream=stream.get_result_stream(),
            collect=CollectFunc[T](stream.consume),
            error_collect=CollectFunc[E](stream.error_stream.consume),
        )

        if self._has_result:
            stream.set_result_consumer(_ResultConsumerProxy[R](self))  # type: ignore[arg-type]

        endpoint._consumer_obj = self
        endpoint.add_endpoint_consumer(self)

    async def start(self, ctx: Context) -> None:
        if ctx.is_expired:
            raise RuntimeError("Kafka source context is cancelled or expired")
        if self._shutdown_task is not None:
            raise RuntimeError("Kafka source has stopped or is still draining")
        if self._start_task is not None or self._kafka_consumer is not None:
            raise RuntimeError("Kafka source is already starting or started")
        self._owner = ctx.child()
        self._start_task = asyncio.create_task(self._start_background(self._owner))
        self._start_task.add_done_callback(self._observe_drain)

    async def _restore_checkpoint(self) -> dict[int, int] | None:
        value = self._handler.restore_checkpoint(self._sc)
        if inspect.isawaitable(value):
            value = await value
        return _checkpoint_copy(value)

    async def _start_background(self, ctx: Context) -> None:
        loop = asyncio.get_running_loop()
        # Start returns before restoration/connect. The endpoint still owns and
        # cancels that work when its caller's context expires during startup.
        def cancel_start() -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(self._begin_shutdown, ctx)
        unsubscribe = ctx.add_cancel_callback(cancel_start)
        remaining = ctx.time_left
        deadline = None if remaining is None else loop.call_later(remaining, cancel_start)
        try:
            with request_context_scope(ctx):
                await self._start(ctx)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            try:
                await self._report_transport_error(error)
            finally:
                self._begin_shutdown(ctx)
        finally:
            unsubscribe()
            if deadline is not None:
                deadline.cancel()

    async def _checkpoint_revoked(self, partitions) -> None:
        # Block new admission first; old request callbacks cannot mark a new
        # assignment even if user code retains a ConsumerMessage.
        self._assigned_partitions.difference_update(partitions)
        tasks = []
        for partition in partitions:
            self._assignment_epochs[partition] = self._assignment_epochs.get(partition, 0) + 1
            task = self._partition_tasks.get(partition)
            if task is not None:
                task.cancel()
                tasks.append(task)
        await asyncio.gather(*tasks, return_exceptions=True)
        async with self._commit_lock:
            for partition in partitions:
                self._marked_offsets.pop(partition, None)
                self._failed_partitions.discard(partition)

    async def _checkpoint_assigned(self, partitions) -> None:
        self._assigned_partitions.difference_update(partitions)
        try:
            if self._checkpoint_error is not None:
                return
            if self._owner is None or self._owner.is_expired or self._kafka_consumer is None:
                raise CheckpointRestoreError("checkpoint owner is no longer active")
            consumer = self._kafka_consumer
            if not self._restoring:
                for partition in partitions:
                    self._assignment_epochs[partition] = self._assignment_epochs.get(partition, 0) + 1
                    self._failed_partitions.discard(partition)
                self._assigned_partitions.update(partitions)
                for partition in partitions:
                    self._resume_partition(partition)
                return
            with request_context_scope(self._owner):
                offsets = await self._restore_checkpoint()
                if offsets is None:
                    raise CheckpointRestoreError("checkpoint mode changed during lifecycle")
                topic = self.endpoint.config.topic
                selected = {}
                for partition in partitions:
                    if partition.topic != topic or partition.partition not in offsets:
                        raise CheckpointRestoreError("checkpoint does not cover the assignment")
                    selected[partition] = offsets[partition.partition]
                if not selected:
                    return
                reads = [asyncio.create_task(consumer.beginning_offsets(partitions)),
                         asyncio.create_task(consumer.end_offsets(partitions))]
                try:
                    low = await _wait_kafka_completion(reads[0])
                    high = await _wait_kafka_completion(reads[1])
                finally:
                    for task in reads:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*reads, return_exceptions=True)
                for partition, next_offset in selected.items():
                    if not 0 <= low[partition] <= next_offset <= high[partition]:
                        raise CheckpointRestoreError("checkpoint is outside retained log bounds")
                async with self._commit_lock:
                    if self._owner.is_expired:
                        raise CheckpointRestoreError("checkpoint restoration cancelled")
                    for partition, next_offset in selected.items():
                        consumer.seek(partition, next_offset)
                        self._assignment_epochs[partition] = self._assignment_epochs.get(partition, 0) + 1
                        # This prefix is durable by contract, not a new ACK.
                        self._marked_offsets[partition] = next_offset
                    self._failed_partitions.difference_update(selected)
                    self._assigned_partitions.update(selected)
                    for partition in selected:
                        self._resume_partition(partition)
        except BaseException as err:
            self._checkpoint_error = err
            self._assigned_partitions.clear()
            if isinstance(err, Exception):
                await self._report_transport_error(err)
            if self._owner is not None:
                self._owner.cancel()
            # aiokafka may log a listener exception and continue assigning.
            # Admission is explicitly closed regardless of that behavior.
            if isinstance(err, asyncio.CancelledError):
                raise

    async def _start(self, ctx: Context) -> None:
        cfg_ep = self.endpoint.config
        if not cast(Any, cfg_ep).enabled:
            return

        cfg_ds = self.endpoint.environment.config.get_data_connector_by_id(cfg_ep.id_data_connector)

        brokers = getattr(cfg_ds, 'brokers', None) or ''
        if not brokers:
            raise ValueError(
                f"No brokers configured for Kafka data source '{self.endpoint.name}'"
            )
        topic = getattr(cfg_ep, 'topic', None)
        group_id = getattr(cfg_ep, 'consumer_group', None) or ''

        if not topic:
            raise ValueError(f"No topic configured for Kafka endpoint '{self.endpoint.name}'")
        if not group_id.strip():
            raise ValueError(
                f"No consumer group configured for Kafka endpoint '{self.endpoint.name}'"
            )

        with request_context_scope(ctx):
            checkpoint = await self._restore_checkpoint()
        self._restoring = checkpoint is not None
        kafka_consumer = AIOKafkaConsumer(
            bootstrap_servers=brokers,
            group_id=group_id,
            auto_offset_reset='none' if self._restoring else 'earliest',
            isolation_level='read_committed',
            enable_auto_commit=False,
            **_client_options(cfg_ds),
        )
        self._kafka_consumer = kafka_consumer
        kafka_consumer.subscribe(topics=[topic], listener=_CheckpointListener(self))
        await kafka_consumer.start()
        if self._checkpoint_error is not None:
            raise self._checkpoint_error
        if self._stopped or ctx.is_expired:
            raise asyncio.CancelledError("Kafka source startup cancelled")
        self._runner_task = asyncio.create_task(self._consume_loop())
        self._auto_commit_task = asyncio.create_task(self._auto_commit_loop())

    def _begin_shutdown(self, ctx: Context) -> asyncio.Task[None]:
        self._stopped = True
        if self._owner is not None:
            self._owner.cancel()
        drain = self._shutdown_task
        if drain is None or (drain.done() and (drain.cancelled() or drain.exception() is not None)):
            drain = asyncio.create_task(self._drain(ctx))
            self._shutdown_task = drain
            drain.add_done_callback(self._observe_drain)
        return drain

    async def stop(self, ctx: Context) -> None:
        drain = self._begin_shutdown(ctx)
        with request_context_scope(ctx):
            await _wait_kafka_completion(drain)

    @staticmethod
    def _observe_drain(task: asyncio.Task[None]) -> None:
        # Retrieve failures even when every waiter has gone away. The task keeps
        # the exception for the next stop caller, which can retry cleanup.
        if not task.cancelled():
            task.exception()

    def _message_finished(self, task: asyncio.Task[None]) -> None:
        self._message_tasks.discard(task)
        if task.cancelled():
            self._message_errors.append(asyncio.CancelledError("Kafka handler task cancelled"))
        else:
            error = task.exception()
            if error is not None:
                self._message_errors.append(error)

    async def _drain(self, ctx: Context) -> None:
        if self._start_task is not None:
            if not self._start_task.done() and not self._start_task.cancelling():
                self._start_task.cancel()
            await asyncio.gather(self._start_task, return_exceptions=True)
        async with self._concurrency_changed:
            self._concurrency_changed.notify_all()
        background = tuple(task for task in (self._runner_task, self._auto_commit_task)
                           if task is not None)
        for task in background:
            task.cancel()
        results = await asyncio.gather(*background, return_exceptions=True)
        self._runner_task = None
        self._auto_commit_task = None
        # Accepted callbacks retain the transport until their finalizers finish.
        # Only cooperative owner cancellation is signalled, never Task.cancel().
        await asyncio.gather(*tuple(self._message_tasks), return_exceptions=True)
        errors = [error for error in results
                  if isinstance(error, BaseException) and not isinstance(error, asyncio.CancelledError)]
        errors.extend(self._message_errors)
        self._message_errors.clear()
        if errors:
            raise errors[0]
        if self._kafka_consumer is not None:
            await self._flush_marked_offsets()
            if self._transport_close_task is None:
                self._transport_close_task = asyncio.create_task(self._kafka_consumer.stop())
                self._transport_close_task.add_done_callback(self._observe_drain)
            # aiokafka marks itself closed before its stop coroutine finishes.
            # Retain that exact outcome: calling stop again could silently no-op.
            await asyncio.shield(self._transport_close_task)
            self._kafka_consumer = None

    async def _consume_loop(self) -> None:
        assert self._kafka_consumer is not None
        try:
            async for record in self._kafka_consumer:
                if self._stopped or self._checkpoint_error is not None:
                    break
                await self._process_record(record)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self._input_stream.environment.log.warn(
                f"Kafka consumer loop error for endpoint '{self.endpoint.name}': {e}"
            )
            await self._report_transport_error(e)

    async def _report_transport_error(self, err: Exception) -> None:
        if self._stopped or self._owner is None or self._owner.is_expired:
            return
        with request_context_scope(self._owner):
            try:
                await self._handler.on_error(self._sc, err)
            except Exception as callback_error:
                self._input_stream.environment.log.warn(
                    f"Kafka on_error failed for endpoint '{self.endpoint.name}': {callback_error}"
                )

    async def _auto_commit_loop(self) -> None:
        try:
            while not self._stopped:
                await asyncio.sleep(1.0)
                try:
                    await self._flush_marked_offsets()
                except Exception as err:
                    self._input_stream.environment.log.warn(
                        f"Kafka offset commit failed for endpoint "
                        f"'{self.endpoint.name}': {err}"
                    )
                    await self._report_transport_error(err)
        except asyncio.CancelledError:
            pass

    def _mark_message(self, record: ConsumerRecord, metadata: str) -> None:
        del metadata  # aiokafka's public commit API does not preserve metadata.
        partition = TopicPartition(record.topic, record.partition)
        offset = record.offset + 1
        self._marked_offsets[partition] = max(
            offset, self._marked_offsets.get(partition, offset)
        )

    async def _flush_marked_offsets(self) -> None:
        if self._kafka_consumer is None or not self._marked_offsets:
            return
        async with self._commit_lock:
            offsets = dict(self._marked_offsets)
            if not offsets:
                return
            await self._kafka_consumer.commit(offsets)
            for partition, offset in offsets.items():
                if self._marked_offsets.get(partition, 0) <= offset:
                    self._marked_offsets.pop(partition, None)

    async def _process_record(self, record: ConsumerRecord) -> None:
        if self._stopped:
            return
        partition = TopicPartition(record.topic, record.partition)
        if self._checkpoint_error is not None or partition not in self._assigned_partitions or partition in self._failed_partitions:
            return
        queue = self._partition_queues.get(partition)
        new_partition = queue is None
        if queue is None:
            queue = deque()
            self._partition_queues[partition] = queue
        queue.append((record, copy_context()))
        # Match Go's claim loop: do not admit another record in this partition
        # while its request is active or waiting for endpoint concurrency.
        if len(queue) >= self._partition_prefetch and self._kafka_consumer is not None:
            self._kafka_consumer.pause(partition)
            self._paused_partitions.add(partition)
        if new_partition:
            lane = asyncio.create_task(
                self._run_partition(partition, queue), context=queue[0][1]
            )
            self._partition_tasks[partition] = lane
            self._message_tasks.add(lane)
            lane.add_done_callback(self._message_finished)

    def _resume_partition(self, partition) -> None:
        if partition in self._failed_partitions or partition not in self._assigned_partitions:
            return
        if partition not in self._paused_partitions:
            return
        self._paused_partitions.discard(partition)
        consumer = self._kafka_consumer
        # A rebalance may revoke the partition while its callback is running.
        if not self._stopped and consumer is not None and partition in consumer.assignment():
            consumer.resume(partition)

    async def _run_partition(self, partition, queue) -> None:
        first = True
        try:
            while queue and not self._stopped and partition not in self._failed_partitions:
                record, context = queue.popleft()
                if first:
                    # The lane itself is already a separate task with this
                    # record's context. Avoid a second task in the usual case.
                    first = False
                    await self._dispatch_record(record)
                else:
                    # Any queued request receives its own ContextVars and task.
                    await asyncio.create_task(self._dispatch_record(record), context=context)
                if not queue:
                    self._resume_partition(partition)
        except asyncio.CancelledError:
            # Revocation intentionally cancels this lane before reassignment.
            # It is not a failed handler to replay later during service drain.
            if partition in self._assigned_partitions:
                raise
        finally:
            self._partition_tasks.pop(partition, None)
            self._partition_queues.pop(partition, None)
            queue.clear()
            self._resume_partition(partition)

    def _fail_partition(self, record) -> None:
        """Park this assignment: Kafka commits are cumulative within a partition.

        Reassignment is the recovery boundary; never implicitly retry a failed
        request or resume its queued successors. Other partitions remain live.
        """
        partition = TopicPartition(record.topic, record.partition)
        if partition in self._failed_partitions:
            return
        self._failed_partitions.add(partition)
        self._assignment_epochs[partition] = self._assignment_epochs.get(partition, 0) + 1
        marked = self._marked_offsets.get(partition)
        if marked is not None and marked > record.offset:
            self._marked_offsets.pop(partition, None)
        if self._kafka_consumer is not None and partition in self._assigned_partitions:
            self._kafka_consumer.pause(partition)
            self._paused_partitions.add(partition)

    async def _dispatch_record(self, record) -> None:
        if not await self._acquire_concurrency():
            return
        try:
            if self._owner is None:
                raise RuntimeError("Kafka source has not been started")
            with request_context_scope(self._owner.child()):
                await self._endpoint_request(record)
        finally:
            await self._release_concurrency()

    async def _acquire_concurrency(self) -> bool:
        async with self._concurrency_changed:
            while True:
                if self._stopped:
                    return False
                limit = self._handler.concurrency(self._sc)
                if type(limit) is not int or limit < 0:
                    raise ValueError("Kafka concurrency must be a non-negative integer")
                if limit == 0 or self._active_count < limit:
                    self._active_count += 1
                    return True
                await self._concurrency_changed.wait()

    async def _release_concurrency(self) -> None:
        async with self._concurrency_changed:
            self._active_count -= 1
            self._concurrency_changed.notify_all()

    async def _endpoint_request(self, record: ConsumerRecord) -> None:
        with_stream_id(_received_stream_id(record) or new_stream_id())
        tracing = self._tracing
        if tracing is None:
            await self._endpoint_request_inner(record)
            return
        carrier = {}
        for key, value in (getattr(record, "headers", None) or []):
            name = key.lower()
            if value is None or name not in ("x-trace", "traceparent", "tracestate", "baggage"):
                continue
            try:
                carrier[name] = value.decode("utf-8")
            except UnicodeDecodeError:
                # Kafka headers are bytes. Invalid tracing metadata must not
                # prevent the business handler from processing the record.
                continue
        with (
            tracing.extract(carrier) if carrier else nullcontext(False)
        ) as remote_sampled:
            with sampling_scope(
                sampling_enabled()
                or sampling_requested_by_carrier(carrier)
                or remote_sampled
                or data_source_endpoint_tracing_enabled(
                    self._endpoint.environment, self._endpoint.id,
                )
            ):
                await self._endpoint_request_inner(record)

    async def _endpoint_request_inner(self, record: ConsumerRecord) -> None:
        assert self._kafka_consumer is not None
        sid = stream_id_from_context() or with_stream_id(new_stream_id())

        ep = cast(DataSourceEndpoint, self._endpoint)
        span = NOOP_SPAN
        if self._tracer is not None and sampling_enabled():
            _, span = start_endpoint_span(
                self._tracer,
                "kafka.input",
                self._input_stream.name,
                ep.name,
                pipeline_name=self._pipeline_name,
                component_name=self._component_name,
            )
        start_time: Optional[float] = None
        end_err: Optional[Exception] = None
        try:
            with ExitStack() as scopes:
                if span is not NOOP_SPAN:
                    scopes.enter_context(span.scoped())
                partition = TopicPartition(record.topic, record.partition)
                epoch = self._assignment_epochs.get(partition, 0)

                native_consumer = self._kafka_consumer
                request_event = request_cancelled.get()
                request_limit = request_deadline.get()

                def current_assignment() -> bool:
                    return (
                        not self._stopped
                        and (request_event is None or not request_event.is_set())
                        and (request_limit is None or request_limit > datetime.now(timezone.utc))
                        and self._owner is not None and not self._owner.is_expired
                        and self._kafka_consumer is native_consumer
                        and partition not in self._failed_partitions
                        and self._checkpoint_error is None
                        and partition in self._assigned_partitions
                        and self._assignment_epochs.get(partition, 0) == epoch
                    )

                def mark_message(message, metadata):
                    if current_assignment():
                        self._mark_message(message, metadata)

                async def commit_message():
                    async with self._commit_lock:
                        if not current_assignment():
                            raise CheckpointRestoreError("message belongs to a revoked assignment")
                        await native_consumer.commit({partition: record.offset + 1})
                        if not current_assignment():
                            raise CheckpointRestoreError("assignment revoked during commit")

                msg = ConsumerMessage(
                    record, self._kafka_consumer, mark_message, commit_message
                )
                try:
                    handler_state = await self._handler.begin_request(self._sc)
                except Exception as err:
                    ep.on_begin_request_failed(err)
                    if span is not None and span is not NOOP_SPAN:
                        span_error(span, err)
                        span.add_event("begin_request.error", string_attr("error", str(err)))
                    end_err = err
                    return
                if span is not None and span is not NOOP_SPAN:
                    span.add_event("begin_request")
                start_time = ep.on_request_start()

                result: Optional[ResultContext[HandlerState, T, R, E]] = None
                result_ctx: Any
                if self._has_result:
                    result = ResultContext(handler_state)
                    result._span = span
                    result_ctx = result
                else:
                    result_ctx = _NOOP_RESULT_CONTEXT
                pending_token = None
                try:
                    if result is not None:
                        pending_token = self._pending.bind(sid, result)
                        ep.on_pending_add(sid)
                    await self._handler.consume_message(self._sc, handler_state, msg, result_ctx)
                    if span is not NOOP_SPAN:
                        span.add_event("consume_message")
                    if result is not None:
                        await _wait_kafka_completion(result._done)
                        if result._error is not None:
                            raise result._error
                        if span is not NOOP_SPAN:
                            span.add_event("done_received")
                    event = request_cancelled.get()
                    deadline = request_deadline.get()
                    if ((event is not None and event.is_set()) or
                        (deadline is not None and deadline <= datetime.now(timezone.utc))):
                        raise asyncio.CancelledError("Kafka endpoint request cancelled")
                except (Exception, asyncio.CancelledError) as err:
                    end_err = (RuntimeError("Kafka endpoint request cancelled")
                               if isinstance(err, asyncio.CancelledError) else err)
                    # Fence before invoking EndRequest: retained handles must not
                    # commit a failed record from cleanup/result callbacks.
                    self._fail_partition(record)
                    if span is not NOOP_SPAN:
                        span_error(span, end_err)
                finally:
                    if result is not None and pending_token is not None:
                        self._pending.remove(sid, result, pending_token)
                        ep.on_pending_remove(sid)
                    try:
                        await self._handler.end_request(self._sc, end_err, handler_state)
                    except (Exception, asyncio.CancelledError) as err:
                        end_err = (RuntimeError("Kafka EndRequest cancelled")
                                   if isinstance(err, asyncio.CancelledError) else err)
                        self._fail_partition(record)
                        raise
        finally:
            if end_err is not None:
                self._fail_partition(record)
            if start_time is not None:
                ep.on_request_end(start_time, end_err)
            if span is not NOOP_SPAN:
                span.end()

    async def _consume_result(self, value: R) -> None:
        if not self._has_result:
            return
        ep = cast(DataSourceEndpoint, self._endpoint)
        sid = stream_id_from_context()
        if sid is None:
            ep.on_missing_stream_id()
            return
        result = self._pending.find(ep)
        if result is None:
            ep.on_late_result(sid)
            return

        message_id = self._handler.get_message_id(
            self._sc, result._handler_state, value
        )
        cb = result._callbacks.get(message_id)
        if cb is None:
            ep.on_unknown_message_id(sid, message_id)
            if result._span is not None and result._span is not NOOP_SPAN:
                result._span.add_event("unknown_message_id", string_attr("message_id", message_id))
            return
        try:
            remove = cb(self._sc, result._handler_state, value)
        except Exception as err:
            # Preserve the original error for the result stream's typed routing,
            # and wake the owning request so its partition cannot overtake it.
            result._error = err
            result.done()
            raise
        if remove and result._callbacks.pop(message_id, None) is None:
            ep.on_duplicate_message_id(sid, message_id)
            if result._span is not None and result._span is not NOOP_SPAN:
                result._span.add_event("duplicate_message_id", string_attr("message_id", message_id))
        if result._span is not None and result._span is not NOOP_SPAN:
            result._span.add_event("result_consumed", string_attr("message_id", message_id))


def _received_stream_id(record: ConsumerRecord) -> str:
    received = ""
    for key, value in (getattr(record, "headers", None) or []):
        if value is None or key.lower() != "x-stream-id":
            continue
        try:
            received = value.decode("utf-8")
        except UnicodeDecodeError:
            continue
    return received


async def _wait_kafka_completion(future: asyncio.Future) -> Any:
    """Bound this caller's wait without cancelling the owned operation."""
    event = request_cancelled.get()
    deadline = request_deadline.get()
    timeout = None if deadline is None else max(
        0.0, (deadline - datetime.now(timezone.utc)).total_seconds(),
    )
    cancelled = None if event is None else asyncio.create_task(event.wait())
    waiters = (future,) if cancelled is None else (future, cancelled)
    try:
        done, _ = await asyncio.wait(waiters, timeout=timeout,
                                     return_when=asyncio.FIRST_COMPLETED)
        if future in done:
            return future.result()
        if event is not None and event.is_set():
            raise asyncio.CancelledError("Kafka context cancelled; work remains owned")
        raise TimeoutError("Kafka context deadline exceeded; work remains owned")
    finally:
        if cancelled is not None:
            cancelled.cancel()
            await asyncio.gather(cancelled, return_exceptions=True)


def _make_tracer(stream: TypedInputStream, env: ServiceExecutionEnvironment) -> Optional[Tracer]:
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
    brokers: str, endpoint_configs: list[Any], connector_config: Any = None,
    *, owner: _AIOKafkaDataSource | None = None,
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
    if owner is not None:
        owner._admin_client = admin
    try:
        await admin.start()
        response = cast(_CreateTopicsResponse, await admin.create_topics(topics))
        for topic_error in response.topic_errors:
            topic, error_code, *messages = topic_error
            if error_code in (0, TopicAlreadyExistsError.errno):
                continue
            message = messages[0] if messages else ""
            error_type = for_code(error_code)
            raise error_type(f"Could not create Kafka topic {topic!r}: {message}")
    except BaseException as error:
        try:
            if owner is None:
                await admin.close()
            else:
                await owner._close_admin()
        except BaseException as cleanup_error:
            error.add_note(f"Kafka admin cleanup also failed: {cleanup_error}")
        raise
    else:
        if owner is None:
            await admin.close()
        else:
            await owner._close_admin()


def make_aiokafka_endpoint_consumer[HandlerState, T, R, E](
    stream: TypedInputStream[T, R, E],
    handler: "EndpointHandler[HandlerState, T, R, E]",
) -> Consumer[T]:
    """
    Creates an aiokafka datasource endpoint consumer.
    Equivalent to Go's MakeSaramaKafkaEndpointConsumer (datasource/kafka).
    """
    env = stream.environment
    cfg_ep = env.config.get_endpoint_config_by_id(stream.endpoint_id)
    datasource = env.get_datasource(cfg_ep.id_data_connector)
    if datasource is None:
        cfg_ds = env.config.get_data_connector_by_id(cfg_ep.id_data_connector)
        datasource = _AIOKafkaDataSource(connector_id=cfg_ds.id, env=env)
        env.add_datasource(datasource)
    ds = cast(_AIOKafkaDataSource, datasource)

    endpoint = ds.get_endpoint(stream.endpoint_id)
    if endpoint is None:
        endpoint = _AIOKafkaEndpoint(datasource=ds, id_endpoint=stream.endpoint_id)
        ds.add_endpoint(endpoint)

    return _AIOKafkaTypedEndpointConsumer[HandlerState, T, R, E](
        endpoint=cast(_AIOKafkaEndpoint, endpoint),
        stream=stream,
        handler=handler,
        tracer=_make_tracer(stream, env),
    )
