#  Copyright (c) 2026 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.

import asyncio
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import cast

from apscheduler.events import (  # type: ignore[import-untyped]
    EVENT_JOB_SUBMITTED,
    EVENT_JOB_MAX_INSTANCES,
    JobSubmissionEvent,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler  # type: ignore[import-untyped]
from apscheduler.triggers.cron import CronTrigger  # type: ignore[import-untyped]
from apscheduler.triggers.interval import IntervalTrigger  # type: ignore[import-untyped]

from .._schedule_request import run_source_request, wait_input_result
from ...api.models.data_connector_type import DataConnectorType
from ...api.models.schedule_missed_run_policy import ScheduleMissedRunPolicy
from ...api.models.schedule_overlap_policy import ScheduleOverlapPolicy
from ...runtime.common import (
    Consumer,
    RuntimeEndpointConsumer,
    ServiceExecutionEnvironment,
    TypedInputStream,
)
from ...runtime.context import Context
from ...runtime.context.request import (
    new_stream_id,
    request_cancelled,
    request_context_scope,
    stream_id_from_context,
    with_stream_id,
)
from ...runtime.datasource import (
    DataSourceEndpoint,
    DataSourceEndpointConsumer,
    InputDataSource,
)
from ...runtime.environment.log.log import err_field, str_field
from ...runtime.environment.tracing import (
    data_source_endpoint_tracing_enabled,
    sampling_enabled,
    sampling_scope,
)
from ...runtime.schedule import (
    ScheduleBackend,
    ScheduleEndpointFunction,
    ScheduleTrigger,
    new_schedule_trigger,
)
from ...runtime.schedule_interval import parse_local_schedule_interval


class _CronDataSource(InputDataSource):
    _started: bool
    _scheduler: AsyncIOScheduler | None

    def __init__(self, connector_id: int, env: ServiceExecutionEnvironment):
        super().__init__(connector_id, env)
        self._started = False
        self._scheduler = None
        self._shutdown: asyncio.Task[None] | None = None

    async def start(self, ctx: Context) -> None:
        if ctx.is_expired:
            raise RuntimeError("cron source context is cancelled or expired")
        if self._shutdown is not None and not self._shutdown.done():
            raise RuntimeError("cron source is still draining")
        if self._started:
            return
        self._shutdown = None
        self._started = True
        scheduler = AsyncIOScheduler(timezone="UTC")
        self._scheduler = scheduler
        try:
            for endpoint in self.endpoints:
                cast(_CronEndpoint, endpoint).register(ctx, scheduler)
            scheduler.start()
        except BaseException:
            await self.stop(ctx)
            raise

    async def stop(self, ctx: Context) -> None:
        if self._shutdown is None:
            if not self._started:
                return
            scheduler = self._scheduler
            endpoints = [cast(_CronEndpoint, endpoint) for endpoint in self.endpoints]
            for endpoint in endpoints:
                endpoint.stop_admission()
            if scheduler is not None and scheduler.running:
                scheduler.pause()
                scheduler.remove_all_jobs()
            self._shutdown = asyncio.create_task(self._drain_scheduler(scheduler, endpoints))
            self._shutdown.add_done_callback(self._consume_stop_result)
        drain = self._shutdown
        with request_context_scope(ctx):
            event = request_cancelled.get()
            assert event is not None
            cancelled = asyncio.create_task(event.wait())
            try:
                done, _ = await asyncio.wait(
                    (drain, cancelled), timeout=ctx.time_left,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if drain in done:
                    drain.result()
                    return
                self.environment.log.warn(
                    "cron shutdown context expired; accepted work remains owned",
                    str_field("datasource", self.name),
                )
                if ctx.cancelled:
                    raise asyncio.CancelledError("cron shutdown context cancelled")
                raise TimeoutError("cron shutdown deadline exceeded")
            finally:
                cancelled.cancel()
                await asyncio.gather(cancelled, return_exceptions=True)

    async def _drain_scheduler(
        self, scheduler: AsyncIOScheduler | None, endpoints: list["_CronEndpoint"],
    ) -> None:
        await asyncio.gather(*(endpoint.drain() for endpoint in endpoints))
        if scheduler is not None and scheduler.running:
            scheduler.shutdown(wait=True)
            await asyncio.sleep(0)
        self._scheduler = None
        self._started = False

    @staticmethod
    def _consume_stop_result(task: asyncio.Task[None]) -> None:
        if not task.cancelled():
            task.exception()


class _CoalescingIntervalTrigger(IntervalTrigger):
    """Bound catch-up before APScheduler enumerates its run-time list.

    Interval jobs always coalesce. Preserve the first and latest due slots so
    endpoint policy can still distinguish Skip from FireOnce. APScheduler owns
    timers, execution, overlap and shutdown as before.
    """

    def get_next_fire_time(
        self, previous_fire_time: datetime | None, now: datetime,
    ) -> datetime | None:
        candidate = super().get_next_fire_time(previous_fire_time, now)
        if previous_fire_time is not None and candidate is not None and candidate <= now:
            candidate += ((now - candidate) // self.interval) * self.interval
        return candidate


def _portable_cron_trigger(
    expression: str, timezone_name: str, *, now: datetime | None = None,
) -> CronTrigger | IntervalTrigger:
    """Use APScheduler's trigger with the portable UTC-only contract."""
    if timezone_name != "UTC":
        raise ValueError("scheduled endpoint timezone must be UTC")
    interval = parse_local_schedule_interval(expression)
    if interval is not None:
        anchor = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        anchor = anchor.replace(microsecond=(anchor.microsecond // 1000) * 1000)
        return _CoalescingIntervalTrigger(
            seconds=interval.total_seconds(), start_date=anchor + interval,
            timezone=timezone_name,
        )
    return CronTrigger.from_crontab(expression, timezone=timezone_name)


class _CronEndpoint(DataSourceEndpoint):
    _consumer: "_CronEndpointConsumer | None"
    _active: set[asyncio.Task[None]]
    _scheduled: deque[datetime | None]
    _job_id: str
    _accepting: bool

    def __init__(self, datasource: _CronDataSource, endpoint_id: int):
        super().__init__(datasource, endpoint_id)
        self._consumer = None
        self._active = set()
        self._scheduled = deque()
        self._job_id = f"{datasource.id}:{endpoint_id}"
        self._accepting = False
        self._interval_step: timedelta | None = None
        self._interval_next: datetime | None = None

    def register(self, ctx: Context, scheduler: AsyncIOScheduler) -> None:
        cfg = self.config
        if not bool(getattr(cfg, "enabled", False)):
            return
        self._accepting = True
        schedule = str(getattr(cfg, "schedule"))
        timezone_name = str(getattr(cfg, "timezone"))
        trigger = _portable_cron_trigger(schedule, timezone_name)
        if isinstance(trigger, IntervalTrigger):
            self._interval_step = trigger.interval
            self._interval_next = trigger.start_date
        else:
            self._interval_step = self._interval_next = None
        scheduler.add_listener(self._on_submission, EVENT_JOB_SUBMITTED | EVENT_JOB_MAX_INSTANCES)
        scheduler.add_job(
            self._scheduled_fire,
            kwargs={"ctx": ctx},
            trigger=trigger,
            id=self._job_id,
            name=f"{self.datasource.name}:{self.name}",
            coalesce=(
                self._interval_step is not None or getattr(cfg, "missed_run_policy")
                == ScheduleMissedRunPolicy.FIREONCE
            ),
            max_instances=(
                1
                if getattr(cfg, "overlap_policy")
                == ScheduleOverlapPolicy.SKIP
                else 1024
            ),
            misfire_grace_time=(
                None
                if self._interval_step is not None or getattr(cfg, "missed_run_policy")
                == ScheduleMissedRunPolicy.FIREONCE
                else 1
            ),
        )

    def stop_admission(self) -> None:
        self._accepting = False

    async def drain(self) -> None:
        while self._active:
            await asyncio.gather(*tuple(self._active), return_exceptions=True)
        self._active.clear()
        self._scheduled.clear()

    def _on_submission(self, event: object) -> None:
        if not isinstance(event, JobSubmissionEvent) or event.job_id != self._job_id:
            return
        if self._interval_step is not None and self._interval_next is not None:
            if not event.scheduled_run_times:
                return
            latest = event.scheduled_run_times[-1]
            count = (latest - self._interval_next) // self._interval_step + 1
            if count > 0:
                self._interval_next = latest + self._interval_step
            # A rejected overlapping job has no callback. Advancing its slot
            # prevents the next accepted job from being mistaken for backlog.
            if event.code != EVENT_JOB_SUBMITTED:
                return
            skip = count <= 0 or (
                count > 1 and getattr(self.config, "missed_run_policy")
                == ScheduleMissedRunPolicy.SKIP
            )
            # APScheduler coalesces interval backlog to one invocation. Retain
            # its admission outcome, not every missed timestamp or a work queue.
            self._scheduled.append(None if skip else latest)
            return
        if event.code != EVENT_JOB_SUBMITTED:
            return
        self._scheduled.extend(event.scheduled_run_times)

    async def _scheduled_fire(self, ctx: Context) -> None:
        if not self._accepting or ctx.is_expired:
            return
        task = asyncio.current_task()
        if task is None:
            raise RuntimeError(f"cron endpoint {self.name!r} has no asyncio task")
        if not self._scheduled:
            self.datasource.environment.log.error(
                "cron endpoint fired without a scheduled occurrence",
                str_field("endpoint", self.name),
            )
            return
        scheduled_at = self._scheduled.popleft()
        if scheduled_at is None:
            return
        self._active.add(task)
        try:
            with request_context_scope(ctx.child()):
                await self._fire(ctx, scheduled_at)
        finally:
            self._active.discard(task)

    async def _fire(self, ctx: Context, scheduled_at: datetime) -> None:
        if self._consumer is None:
            return
        if self.environment.tracing is None:
            await self._fire_inner(ctx, scheduled_at)
            return
        with sampling_scope(
            sampling_enabled()
            or data_source_endpoint_tracing_enabled(self.environment, self.id)
        ):
            await self._fire_inner(ctx, scheduled_at)

    async def _fire_inner(self, ctx: Context, scheduled_at: datetime) -> None:
        if self._consumer is None:
            return
        fired_at = datetime.now(timezone.utc)
        with_stream_id(new_stream_id())
        started = self.on_request_start()
        error: Exception | None = None
        try:
            await self._consumer.on_trigger(ctx, new_schedule_trigger(
                self.id,
                self.name,
                scheduled_at.astimezone(timezone.utc),
                fired_at,
                ScheduleBackend.LOCAL,
            ))
        except asyncio.CancelledError:
            error = RuntimeError("cron endpoint execution canceled")
            raise
        except Exception as exc:
            error = exc
            raise
        finally:
            self.on_request_end(started, error)


class _CronEndpointConsumer[State, T, R, E](DataSourceEndpointConsumer[T, R, E]):
    _function: ScheduleEndpointFunction[State, T, R, E]
    _result_stream: object | None
    _pending: dict[str, asyncio.Future[R]]

    def __init__(
        self,
        endpoint: DataSourceEndpoint,
        input_stream: TypedInputStream[T, R, E],
        function: ScheduleEndpointFunction[State, T, R, E],
    ) -> None:
        super().__init__(endpoint, input_stream)
        self._function = function
        self._pending = {}
        self._result_stream = input_stream.get_result_stream()
        if self._result_stream is not None:
            input_stream.set_result_consumer(_CronResultConsumer(self))

    @property
    def id(self) -> int:
        return self.endpoint.id

    async def on_trigger(self, ctx: Context, trigger: ScheduleTrigger) -> None:
        if self._result_stream is None:
            async def submitted(work: Context) -> None:
                pass
            await run_source_request(ctx, self.stream, self._function,
                lambda work, sc, state: self._function.consume_message(work, sc, state, trigger),
                submitted)
            return
        stream_id = stream_id_from_context()
        if not stream_id:
            self.endpoint.on_missing_stream_id()
            raise RuntimeError(
                f"cron endpoint {self.endpoint.name!r} has no stream id"
            )
        if stream_id in self._pending:
            raise RuntimeError(
                f"cron endpoint {self.endpoint.name!r} already has active "
                f"execution {stream_id!r}"
            )
        future = asyncio.get_running_loop().create_future()
        self._pending[stream_id] = future
        self.endpoint.on_pending_add(stream_id)
        try:
            await run_source_request(ctx, self.stream, self._function,
                lambda work, sc, state: self._function.consume_message(work, sc, state, trigger),
                lambda work: wait_input_result(work, future))
        finally:
            self._pending.pop(stream_id, None)
            self.endpoint.on_pending_remove(stream_id)

    def consume_result(self, value: R) -> None:
        stream_id = stream_id_from_context()
        if not stream_id:
            self.endpoint.on_missing_stream_id()
            return
        future = self._pending.get(stream_id)
        if future is None:
            self.endpoint.on_late_result(stream_id)
            return
        if future.done():
            self.endpoint.on_duplicate_message_id(stream_id, stream_id)
            return
        future.set_result(value)


class _CronResultConsumer[State, T, R, E](Consumer[R]):
    def __init__(self, consumer: _CronEndpointConsumer[State, T, R, E]) -> None:
        self._consumer = consumer

    async def consume(self, value: R) -> None:
        self._consumer.consume_result(value)


def APSchedulerEndpointConsumer[State, T, R, E](
    input_stream: TypedInputStream[T, R, E],
    function: ScheduleEndpointFunction[State, T, R, E],
) -> Consumer[T]:
    env = input_stream.environment
    endpoint_cfg = env.config.get_endpoint_config_by_id(input_stream.endpoint_id)
    connector_cfg = env.config.get_data_connector_by_id(endpoint_cfg.id_data_connector)
    if connector_cfg.type != DataConnectorType.Cron:
        raise ValueError(
            f"endpoint {endpoint_cfg.name!r} does not reference a Cron data connector"
        )
    existing = env.get_datasource(connector_cfg.id)
    if existing is None:
        datasource = _CronDataSource(connector_cfg.id, env)
        env.add_datasource(datasource)
    elif isinstance(existing, _CronDataSource):
        datasource = existing
    else:
        raise ValueError(f"data source id={connector_cfg.id} is not a Cron data source")
    if datasource.get_endpoint(endpoint_cfg.id) is not None:
        raise ValueError(f"cron endpoint {endpoint_cfg.name!r} already exists")
    endpoint = _CronEndpoint(datasource, endpoint_cfg.id)
    consumer = _CronEndpointConsumer(endpoint, input_stream, function)
    endpoint._consumer = consumer
    endpoint.add_endpoint_consumer(consumer)
    datasource.add_endpoint(endpoint)
    env.runtime.register_endpoint_consumer(cast(RuntimeEndpointConsumer, consumer))
    return consumer
