import asyncio
from contextvars import copy_context
from types import SimpleNamespace

import pytest

from pyservicelib_gorundebug.datasource.temporal.connector import EndpointEnvelope
from pyservicelib_gorundebug.datasource.temporal.temporal import _TemporalEndpointConsumer
from pyservicelib_gorundebug.runtime.context import Context, request_stream_id


def consumer_fixture():
    pending = set()
    calls = asyncio.Queue()

    def pending_add(identity):
        assert identity not in pending
        pending.add(identity)

    endpoint = SimpleNamespace(
        id=1, name="concurrent-activity", on_request_start=lambda: 0,
        on_request_end=lambda *_: None, on_pending_add=pending_add,
        on_pending_remove=pending.remove, on_late_result=lambda *_: None,
        on_duplicate_message_id=lambda *_: None,
    )
    stream = SimpleNamespace(
        config=SimpleNamespace(pipeline="", component=""),
        environment=SimpleNamespace(tracing=None),
        get_result_stream=lambda: SimpleNamespace(serde=SimpleNamespace(serialize=lambda value: value.encode())),
        set_result_consumer=lambda _: None,
    )

    async def invoke(ctx, value, complete):
        assert request_stream_id.get() == "shared-parent"
        await calls.put((copy_context(), value))
        return await complete(ctx)

    owner = Context()
    consumer = _TemporalEndpointConsumer(endpoint, stream, None, lambda e: e.payload.decode(), invoke, owner.child)
    return consumer, calls, pending


def envelope(value):
    return EndpointEnvelope(version=1, endpoint_id=1, priority=0, stream_id="shared-parent", message_id="shared-parent", payload=value.encode())


@pytest.mark.asyncio
async def test_concurrent_temporal_calls_with_same_parent_isolate_results():
    consumer, calls, pending = consumer_fixture()
    first = asyncio.create_task(consumer.activate(envelope("first")))
    one, _ = await asyncio.wait_for(calls.get(), 1)
    second = asyncio.create_task(consumer.activate(envelope("second")))
    try:
        two, _ = await asyncio.wait_for(calls.get(), 1)
        two.run(consumer.consume_result, "second-result")
        two.run(consumer.consume_result, "duplicate")
        one.run(consumer.consume_result, "first-result")
        a, b = await asyncio.gather(first, second)
        assert a.payload == b"first-result"
        assert b.payload == b"second-result"
        assert not pending
    finally:
        for task in (first, second):
            task.cancel()
        await asyncio.gather(first, second, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancelled_temporal_late_result_cannot_complete_next_call():
    consumer, calls, pending = consumer_fixture()
    first = asyncio.create_task(consumer.activate(envelope("cancelled")))
    old, _ = await asyncio.wait_for(calls.get(), 1)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    second = asyncio.create_task(consumer.activate(envelope("retry")))
    try:
        current, _ = await asyncio.wait_for(calls.get(), 1)
        old.run(consumer.consume_result, "stale")
        current.run(consumer.consume_result, "current")
        result = await asyncio.wait_for(second, 1)
        assert result.payload == b"current"
        assert not pending
    finally:
        second.cancel()
        await asyncio.gather(second, return_exceptions=True)
