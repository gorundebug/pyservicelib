"""SDK-owned source lifecycle; adapters retain their native completion wait."""

import asyncio
from collections.abc import Awaitable, Callable, Collection
from typing import Any, Protocol

from ..runtime.common import CollectFunc, StreamContext, TypedInputStream
from ..runtime.context import Context
from ..runtime.context.request import request_context_scope


class SourceLifecycle[State, T, R, E](Protocol):
    async def begin_request(
        self, ctx: Context, sc: StreamContext[T, R, E]
    ) -> tuple[Context, State]: ...

    async def end_request(
        self,
        ctx: Context,
        sc: StreamContext[T, R, E],
        error: BaseException | None,
        state: State | None,
    ) -> None: ...


def _check_context(ctx: Context) -> None:
    if ctx.cancelled:
        raise asyncio.CancelledError("request cancelled")
    if ctx.is_expired:
        raise TimeoutError("request deadline exceeded")


async def wait_input_result[R](
    ctx: Context,
    result: asyncio.Future[R],
    *,
    wait: Callable[..., Awaitable[tuple[Collection[asyncio.Future[Any]], Collection[asyncio.Future[Any]]]]] = asyncio.wait,
) -> R:
    # A reply already delivered to Input wins over producer cleanup/cancellation.
    if result.done():
        return result.result()
    _check_context(ctx)
    signal = asyncio.Event()
    loop = asyncio.get_running_loop()

    def notify_cancelled() -> None:
        try:
            loop.call_soon_threadsafe(signal.set)
        except RuntimeError:
            if not loop.is_closed():
                raise
    unsubscribe = ctx.add_cancel_callback(notify_cancelled)
    cancelled = asyncio.create_task(signal.wait())
    try:
        done, _ = await wait(
            (result, cancelled),
            timeout=ctx.time_left,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if result in done:
            return result.result()
        _check_context(ctx)
        raise TimeoutError("request deadline exceeded")
    finally:
        unsubscribe()
        cancelled.cancel()
        await asyncio.gather(cancelled, return_exceptions=True)


async def run_source_request[State, T, R, E, Result](
    parent: Context,
    stream: TypedInputStream[T, R, E],
    handler: SourceLifecycle[State, T, R, E],
    consume: Callable[[Context, StreamContext[T, R, E], State], Awaitable[None]],
    complete: Callable[[Context], Awaitable[Result]],
) -> Result:
    owner = parent.child()
    ctx = owner
    accepting = True

    async def emit(value: T) -> None:
        if accepting:
            await stream.consume(value)

    async def emit_error(value: E) -> None:
        if accepting:
            await stream.error_stream.consume(value)

    sc = StreamContext(
        stream, stream.get_result_stream(), CollectFunc(emit), CollectFunc(emit_error)
    )
    state: State | None = None
    failure: BaseException | None = None
    result: tuple[Result] | None = None
    with request_context_scope(owner):
        try:
            work, state = await handler.begin_request(ctx, sc)
            if not isinstance(work, Context):
                raise TypeError("BeginRequest must return the received Context or its child")
            ctx = work
            with request_context_scope(ctx):
                _check_context(ctx)
                await consume(ctx, sc, state)
                result = (await complete(ctx),)
        except BaseException as error:
            failure = error
            if isinstance(error, asyncio.CancelledError):
                owner.cancel()
        accepting = False
        try:
            with request_context_scope(ctx):
                await handler.end_request(ctx, sc, failure, state)
        except BaseException as cleanup:
            failure = (
                cleanup
                if failure is None
                else BaseExceptionGroup(
                    "Source execution and EndRequest both failed", [failure, cleanup]
                )
            )
    if failure is not None:
        raise failure
    if result is None:
        raise RuntimeError("source request ended without an outcome")
    return result[0]
