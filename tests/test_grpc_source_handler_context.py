"""A context narrowed by the handler ends the call, as Go's handlerCtx does."""
import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from pyservicelib_gorundebug.runtime.context.request import request_cancelled, request_deadline

from .test_grpc_source_lifecycle import MODES, Handler, invoke, source


class Waiting(Handler):
    async def consume_message(self, sc, handler_state, req, result_ctx, sender):
        self.consumed.append(req)


async def completes(call):
    # wait_for would cancel the call itself and hide a missed deadline.
    task = asyncio.create_task(call)
    done, _ = await asyncio.wait({task}, timeout=1)
    if not done:
        task.cancel()
        await task
    assert done, "the call ignored the context of its handler"


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", MODES)
async def test_deadline_set_by_the_handler_ends_the_call(mode):
    class Bounded(Waiting):
        async def begin_request(self, sc):
            request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=50))

    handler = Bounded()
    async with source(handler, True) as (consumer, endpoint):
        await completes(invoke(consumer, mode))
        assert isinstance(handler.ended[0], Exception)
        assert endpoint.pending == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", MODES)
async def test_cancellation_event_of_the_handler_ends_the_call(mode):
    class Cancellable(Waiting):
        async def begin_request(self, sc):
            event = asyncio.Event()
            request_cancelled.set(event)
            asyncio.get_running_loop().call_later(0.05, event.set)

    handler = Cancellable()
    async with source(handler, True) as (consumer, endpoint):
        await completes(invoke(consumer, mode))
        assert isinstance(handler.ended[0], Exception)
        assert endpoint.pending == 0
