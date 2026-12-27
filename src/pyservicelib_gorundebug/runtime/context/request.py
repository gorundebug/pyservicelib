#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

import asyncio
import os
from contextvars import Context as VariablesContext, ContextVar
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Literal
from collections.abc import Callable, Coroutine, Generator

from .context import Context

# Per-request deadline, analogous to ctx.Deadline() in Go.
# Set by datasource handlers at request entry; automatically propagated by asyncio
# to all coroutines spawned within the same task context.
request_deadline: ContextVar[Optional[datetime]] = ContextVar('request_deadline', default=None)

# Per-request cancellation signal, analogous to ctx.Done() in Go.
# Set by datasource handlers at request entry; call .set() on the event to cancel
# (e.g. on HTTP client disconnect). Pool operations check this before accepting
# or executing tasks — mirrors ctx.Err() check in Go's Delay().
request_cancelled: ContextVar[Optional[asyncio.Event]] = ContextVar('request_cancelled', default=None)

# Native runtimes bind their replay-safe clock at SDK entry, not in user state.
_request_clock: ContextVar[Callable[[], datetime] | None] = ContextVar('request_clock', default=None)


@contextmanager
def request_clock_scope(clock: Callable[[], datetime]):
    token = _request_clock.set(clock)
    try:
        yield
    finally:
        _request_clock.reset(token)


class _ContextCancellationEvent(asyncio.Event):
    """Retain the owner across queued tasks, subscribing only while awaited."""

    def __init__(self, owner: Context):
        super().__init__()
        self._owner = owner

    def is_set(self) -> bool:
        return super().is_set() or self._owner.cancelled

    async def wait(self) -> Literal[True]:
        if self.is_set():
            return True
        loop = asyncio.get_running_loop()

        def notify() -> None:
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is loop:
                self.set()
            elif not loop.is_closed():
                loop.call_soon_threadsafe(self.set)

        unsubscribe = self._owner.add_cancel_callback(notify)
        try:
            await super().wait()
            return True
        finally:
            unsubscribe()


@contextmanager
def request_context_scope(owner: Context):
    """Bind an explicit owner to the request variables used by operators/pools."""
    deadline_token = request_deadline.set(owner.deadline)
    cancel_token = request_cancelled.set(_ContextCancellationEvent(owner))
    stream_token = request_stream_id.set(request_stream_id.get())
    try:
        yield
    finally:
        request_stream_id.reset(stream_token)
        request_cancelled.reset(cancel_token)
        request_deadline.reset(deadline_token)


def request_context_error() -> Optional[str]:
    """Return the Python equivalent of Go's ctx.Err() for the current request."""
    cancelled = request_cancelled.get()
    if cancelled is not None and cancelled.is_set():
        return "request cancelled"

    deadline = request_deadline.get()
    if deadline is None:
        return None
    clock = _request_clock.get()
    if clock is None:
        now = datetime.now(timezone.utc if deadline.tzinfo is not None else None)
    else:
        now = clock()
        if deadline.tzinfo is None:
            now = now.replace(tzinfo=None)
    if deadline <= now:
        return "deadline exceeded"
    return None


async def wait_for_completion(completion: asyncio.Future[Any]) -> Optional[str]:
    """Wait for ``completion`` or for the end of the current request context.

    The counterpart of Go's ``select`` on a completion and ``ctx.Done()``.
    Returns None when the work completed, which also wins a simultaneous
    expiry, or the reason why the context ended. Never cancels ``completion``.
    """
    if completion.done():
        return None
    waiters: set[asyncio.Future[Any]] = {completion}
    cancelled = request_cancelled.get()
    if cancelled is not None:
        waiters.add(asyncio.ensure_future(cancelled.wait()))
    deadline = request_deadline.get()
    timeout = None
    if deadline is not None:
        now = datetime.now(timezone.utc if deadline.tzinfo is not None else None)
        timeout = max(0.0, (deadline - now).total_seconds())
    try:
        await asyncio.wait(
            waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        for waiter in waiters:
            if waiter is not completion:
                waiter.cancel()
    if completion.done():
        return None
    if cancelled is not None and cancelled.is_set():
        return "request cancelled"
    return "deadline exceeded"


# Per-request stream ID, analogous to runtime.WithStreamId/StreamIdFromContext in Go.
# Used to correlate async pipeline results back to the originating request.
# Propagated to asyncio tasks via copy_context() at create_task() time.
request_stream_id: ContextVar[Optional[str]] = ContextVar('request_stream_id', default=None)


def new_stream_id() -> str:
    raw = os.urandom(16)
    value = raw.hex()
    return (f"{value[:8]}-{value[8:12]}-4{value[13:16]}-"
            f"{'89ab'[raw[8] & 3]}{value[17:20]}-{value[20:]}")


def stream_id_from_context() -> Optional[str]:
    return request_stream_id.get()


def with_stream_id(sid: str) -> str:
    request_stream_id.set(sid)
    return sid


# Per-request priority, analogous to runtime.WithPriority/PriorityFromContext in Go.
# Set by callers that want to override the link-configured priority for a single message.
request_priority: ContextVar[Optional[int]] = ContextVar('request_priority', default=None)


def with_priority(priority: int) -> None:
    request_priority.set(priority)


def priority_from_context() -> Optional[int]:
    return request_priority.get()


@contextmanager
def on_request_cancelled(notify: Callable[[], None]):
    """Call ``notify`` in the event loop if the request is cancelled meanwhile.

    It starts no task: the waiting coroutine is advanced to its first
    suspension only, and its future calls back.
    """
    signal = request_cancelled.get()
    if signal is None:
        yield
        return
    active = True

    def fired(_: asyncio.Future[Any]) -> None:
        if active:
            notify()

    waiting = signal.wait()
    try:
        future = waiting.send(None)
    except StopIteration:
        notify()
        yield
        return
    future.add_done_callback(fired)
    try:
        yield
    finally:
        active = False
        future.remove_done_callback(fired)
        waiting.close()


def request_time_left() -> Optional[float]:
    """Seconds until the request deadline, or None without a deadline."""
    deadline = request_deadline.get()
    if deadline is None:
        return None
    now = datetime.now(timezone.utc if deadline.tzinfo is not None else None)
    return max(0.0, (deadline - now).total_seconds())


class InContext[R]:
    """Await a coroutine in another variables context, in the current task.

    ``Context.run`` covers one synchronous step, so every step of the coroutine
    is run in it. The context must not be entered already; pass a copy.
    """

    def __init__(self, context: VariablesContext, coroutine: Coroutine[Any, Any, R]) -> None:
        self._context = context
        self._coroutine = coroutine

    def __await__(self) -> Generator[Any, Any, R]:
        coroutine, run = self._coroutine, self._context.run
        resume: Callable[[Any], Any] = coroutine.send
        value: Any = None
        try:
            while True:
                try:
                    waited = run(resume, value)
                except StopIteration as finished:
                    return finished.value
                try:
                    value = yield waited
                    resume = coroutine.send
                except GeneratorExit:
                    raise
                except BaseException as error:
                    value, resume = error, coroutine.throw
        finally:
            run(coroutine.close)
