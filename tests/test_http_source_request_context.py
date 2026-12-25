"""HTTP source requests end with their context, as the Go net/http source does."""
import asyncio
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, cast

import aiohttp
import pytest
from aiohttp import web

from pyservicelib_gorundebug.datasource.http.aiohttpds import _NetHTTPTypedEndpointConsumer
from pyservicelib_gorundebug.runtime.context.request import request_cancelled, request_deadline


class Handler:
    """Never calls done(), so only the request context can end the wait."""

    def __init__(self, timeout: timedelta | None = None, own_event: bool = False) -> None:
        self.timeout = timeout
        self.own_event = own_event
        self.own: asyncio.Event | None = None
        self.context_event: asyncio.Event | None = None
        self.consumed = asyncio.Event()
        self.ended: asyncio.Future[Exception | None] = asyncio.get_running_loop().create_future()

    def get_message_id(self, sc: Any, handler_state: Any, value: Any) -> str:
        return ""

    async def begin_request(self, sc: Any, data: Any) -> tuple[Any, None]:
        if self.timeout is not None:
            request_deadline.set(datetime.now(timezone.utc) + self.timeout)
        if self.own_event:
            self.own = asyncio.Event()
            request_cancelled.set(self.own)
        self.context_event = request_cancelled.get()
        return data, None

    async def consume_message(self, sc: Any, handler_state: Any, data: Any, result_ctx: Any) -> None:
        self.consumed.set()

    async def end_request(self, sc: Any, err: Exception | None, handler_state: Any, data: Any) -> None:
        if err is not None:
            data.set_response(web.Response(status=504, text=str(err)))
        self.ended.set_result(err)


def make_consumer(handler: Handler) -> Any:
    consumer = cast(Any, object.__new__(_NetHTTPTypedEndpointConsumer))
    consumer._handler = handler
    consumer._sc = SimpleNamespace()
    consumer._endpoint = SimpleNamespace(
        name="Endpoint", id=1, on_request_start=lambda: 0.0,
        on_request_end=lambda *args: None, on_begin_request_failed=lambda err: None)
    consumer._input_stream = SimpleNamespace(name="Input")
    consumer._metrics_enabled = False
    consumer._pipeline_name = consumer._component_name = ""
    consumer._tracer = consumer._tracing = consumer._pending = None
    consumer._has_result = True
    consumer._method, consumer._path = "GET", "/"
    return consumer


async def start(handler: Handler) -> tuple[web.AppRunner, str]:
    app = web.Application()
    app.router.add_get("/", make_consumer(handler).serve_http)
    runner = web.AppRunner(app, shutdown_timeout=0.1, handler_cancellation=True)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    return runner, f"http://127.0.0.1:{runner.addresses[0][1]}/"


@pytest.mark.asyncio
async def test_deadline_set_by_the_handler_ends_the_request():
    handler = Handler(timeout=timedelta(milliseconds=100))
    runner, url = await start(handler)
    try:
        started = time.monotonic()
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=2)) as session:
            async with session.get(url) as response:
                assert response.status == 504
        assert time.monotonic() - started < 1.5
        assert await asyncio.wait_for(handler.ended, 1) is not None
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("own_event", [False, True])
async def test_client_disconnect_ends_the_request(own_event: bool):
    handler = Handler(own_event=own_event)
    runner, url = await start(handler)
    try:
        async with aiohttp.ClientSession() as session:
            request = asyncio.create_task(session.get(url))
            await asyncio.wait_for(handler.consumed.wait(), 2)
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
        assert await asyncio.wait_for(handler.ended, 2) is not None
        assert handler.context_event is not None and handler.context_event.is_set()
    finally:
        await runner.cleanup()


@pytest.mark.asyncio
async def test_completed_request_cancels_its_context():
    class Completed(Handler):
        async def consume_message(self, sc, handler_state, data, result_ctx):
            data.set_response(web.Response(status=201))
            result_ctx.done()

    handler = Completed()
    runner, url = await start(handler)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url) as response:
                assert response.status == 201
        assert await asyncio.wait_for(handler.ended, 1) is None
        assert handler.context_event is not None and handler.context_event.is_set()
    finally:
        await runner.cleanup()
