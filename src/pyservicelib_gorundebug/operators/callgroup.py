import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Protocol

from ..api.models.transformation_type import TransformationType
from ..runtime.call_group import CallGroupStopped, CallNotStarted, CallResult
from ..runtime.common import (
    Collect, Collector, RuntimeHelpers, SubStreamCollectorFunc, SubStreamHandle,
    TypedStream, TypedTransformConsumedStream,
)
from ..runtime.config.config import ServiceAppConfig
from ..runtime.config.stream_types import CallGroupStreamConfig
from ..runtime.context.request import on_request_cancelled, request_cancelled, request_deadline
from ..runtime.environment.environment import config_listener_environment
from ..runtime.environment.tracing import sampling_enabled, start_stream_span


class CallGroupFunction[T, S, R](Protocol):
    async def results(self, value: T, results: S, out: Collect[R]) -> None: ...


class _GroupContext:
    def __init__(self, timeout: timedelta):
        now = datetime.now(timezone.utc)
        parent_deadline = request_deadline.get()
        self.parent_cancelled = request_cancelled.get()
        if parent_deadline is not None and parent_deadline.tzinfo is None:
            parent_deadline = parent_deadline.astimezone(timezone.utc)
        self.deadline = min(now + timeout, parent_deadline) if parent_deadline is not None else now + timeout
        self.cancelled = asyncio.Event()
        self.stopped = False

    def error(self) -> BaseException | None:
        if self.stopped:
            return CallGroupStopped("call group was stopped by its function")
        if self.parent_cancelled is not None and self.parent_cancelled.is_set():
            return asyncio.CancelledError("request cancelled")
        # The timer may be first to notice the deadline: it does not use this clock.
        if self.cancelled.is_set() or datetime.now(timezone.utc) >= self.deadline:
            return TimeoutError("call group deadline exceeded")
        return None

    def stop(self) -> None:
        self.stopped = True
        self.cancelled.set()


def _call_failure(context: _GroupContext, error: BaseException) -> BaseException:
    """Tell why the group ended; a SubStream reports any end as a cancellation."""
    reason = context.error()
    if reason is None or isinstance(reason, asyncio.CancelledError):
        return error
    reason.__cause__ = error
    return reason


@dataclass(frozen=True)
class GroupCall[T, S]:
    entry: SubStreamHandle
    run: Callable[[_GroupContext, T, S, Callable[[Callable[[], None]], Awaitable[None]]], Awaitable[None]]
    ordered: bool


def _make_group_call[T, S, A, V](entry: SubStreamHandle[A, V], request: Callable[[T, S], Awaitable[A]],
                                  result: Callable[[S], CallResult[V]], ordered: bool) -> GroupCall[T, S]:
    async def run(context: _GroupContext, value: T, results: S,
                  finish: Callable[[Callable[[], None]], Awaitable[None]]) -> None:
        outcome: CallResult[V] = CallResult()
        failure = context.error()
        if failure is not None:
            outcome.err = CallNotStarted(failure)
        else:
            request_error: BaseException | None = None
            try:
                argument = await request(value, results)
            except asyncio.CancelledError as error:
                if asyncio.current_task().cancelling():
                    raise
                request_error = error
            except Exception as error:
                request_error = error
            failure = context.error()
            if failure is not None:
                outcome.err = CallNotStarted(failure, request_error)
            elif request_error is not None:
                outcome.err = request_error
            else:
                async def collect(response: V) -> bool:
                    outcome.value = response
                    return True

                try:
                    await entry.consume(argument, SubStreamCollectorFunc(collect))
                    outcome.err = None
                except asyncio.CancelledError as error:
                    if asyncio.current_task().cancelling():
                        raise
                    outcome.err = _call_failure(context, error)
                except Exception as error:
                    outcome.err = _call_failure(context, error)

        def write() -> None:
            slot = result(results)
            slot.value, slot.err = outcome.value, outcome.err

        await finish(write)

    return GroupCall(entry, run, ordered)


def make_group_call[T, S, A, V](entry: SubStreamHandle[A, V], request: Callable[[T], Awaitable[A]],
                                 result: Callable[[S], CallResult[V]]) -> GroupCall[T, S]:
    async def argument(value: T, _: S) -> A:
        return await request(value)
    return _make_group_call(entry, argument, result, False)


def make_ordered_group_call[T, S, A, V](entry: SubStreamHandle[A, V], request: Callable[[T, S], Awaitable[A]],
                                         result: Callable[[S], CallResult[V]]) -> GroupCall[T, S]:
    return _make_group_call(entry, request, result, True)


@dataclass(frozen=True)
class _Settings:
    sequential: bool
    stop_early: bool
    timeout: timedelta


class CallGroupStream[T, S, R](TypedTransformConsumedStream[T, R]):
    def __init__(self, cfg: CallGroupStreamConfig, stream: TypedStream[T], fn: CallGroupFunction[T, S, R],
                 results_factory: Callable[[], S], *calls: GroupCall[T, S]):
        env = stream.environment
        if env.is_durable_workflow:
            raise ValueError(f"CallGroup {cfg.name!r} cannot run in a Temporal Workflow")
        if not calls:
            raise ValueError(f"CallGroup {cfg.name!r} has no calls")
        self._fn = fn
        self._done = getattr(fn, "done", None)
        self._calls = calls
        self._results_factory = results_factory
        self._settings = self._parse(cfg)
        super().__init__(cfg.id, env, RuntimeHelpers[R](env).make_stream_serde(cfg.value_type))
        maker_env = config_listener_environment(env, "stream", cfg, env.config.generation)
        for call in calls:
            maker_env.register_substream_call(call.entry)
        maker_env.register_config_listener(self)
        self._collector = Collector[R](None)
        self._tracer = env.tracing.tracer(env.service_name) if env.tracing is not None else None
        stream.consumer = self

    def _parse(self, cfg: CallGroupStreamConfig) -> _Settings:
        if cfg.timeout <= 0 or cfg.timeout > 9_223_372_036_854:
            raise ValueError(f"CallGroup {cfg.name!r} requires a positive, representable timeout")
        if cfg.call_mode not in ("Sequential", "Parallel"):
            raise ValueError(f"CallGroup {cfg.name!r} has an unknown call mode")
        if cfg.call_mode == "Parallel" and any(call.ordered for call in self._calls):
            raise ValueError(f"CallGroup {cfg.name!r} request methods read earlier results")
        if cfg.stop_early and self._done is None:
            raise ValueError(f"CallGroup {cfg.name!r} cannot stop early without a done method")
        return _Settings(cfg.call_mode == "Sequential", cfg.stop_early, timedelta(milliseconds=cfg.timeout))

    def _parse_snapshot(self, snapshot: ServiceAppConfig) -> _Settings:
        cfg = snapshot.get_stream_config_by_id(self.id)
        if cfg.type != TransformationType.CallGroup:
            raise ValueError(f"CallGroup {self.name!r} changed its type")
        return self._parse(CallGroupStreamConfig(cfg))

    def verify_config(self, snapshot: ServiceAppConfig) -> Exception | None:
        try:
            self._parse_snapshot(snapshot)
        except Exception as error:
            return error
        return None

    def apply_config(self, snapshot: ServiceAppConfig) -> None:
        self._settings = self._parse_snapshot(snapshot)

    @property
    def consumer(self):
        return self._consumer

    @consumer.setter
    def consumer(self, value):
        self._consumer = value
        self._caller = RuntimeHelpers[R](self.environment).make_caller(self)
        self._collector = Collector(self._caller)

    async def consume(self, value: T) -> None:
        if self._tracer is None or not sampling_enabled():
            await self._consume(value)
            return
        _, span = start_stream_span(self._tracer, "stream.callgroup", self)
        try:
            with span.scoped():
                await self._consume(value)
        finally:
            span.end()

    async def _consume(self, value: T) -> None:
        settings = self._settings
        results = self._results_factory()
        context = _GroupContext(settings.timeout)
        lock = asyncio.Lock()

        async def finish(write: Callable[[], None]) -> None:
            async with lock:
                write()
                if settings.stop_early and context.error() is None and self._done(value, results):
                    context.stop()

        timer = asyncio.get_running_loop().call_later(
            max(0, (context.deadline - datetime.now(timezone.utc)).total_seconds()), context.cancelled.set,
        )
        with on_request_cancelled(context.cancelled.set):
            deadline_token = request_deadline.set(context.deadline)
            cancel_token = request_cancelled.set(context.cancelled)
            try:
                if settings.sequential:
                    for call in self._calls:
                        await call.run(context, value, results, finish)
                else:
                    failure: BaseException | None = None
                    try:
                        async with asyncio.TaskGroup() as tasks:
                            for call in self._calls:
                                tasks.create_task(call.run(context, value, results, finish))
                    except BaseExceptionGroup as failures:
                        failure = failures.exceptions[0]
                    if failure is not None:
                        # The caller gets the same exception as from sequential calls.
                        raise failure
            finally:
                timer.cancel()
                request_cancelled.reset(cancel_token)
                request_deadline.reset(deadline_token)
        await self._fn.results(value, results, self._collector)
