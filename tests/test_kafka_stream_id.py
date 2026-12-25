"""The stream ID crosses Kafka in x-stream-id, as in the other runtimes."""
import asyncio
from contextvars import copy_context
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from pyservicelib_gorundebug.datasink.kafka.aiokafkads import _AIOKafkaEndpointConsumer
from pyservicelib_gorundebug.runtime.context.request import request_stream_id, stream_id_from_context, with_stream_id
from pyservicelib_gorundebug.datasource._pending_requests import PendingRequests
from tests.test_kafka_source_lifecycle import consumer


class _Tracing:
    def extract(self, carrier):
        raise AssertionError("no trace metadata was sent")

    def inject(self, carrier):
        carrier["traceparent"] = "trace"

    def tracer(self, name):
        return None


def _source(tracing=None):
    instance = consumer()
    instance._tracing = tracing
    instance._tracer = None
    instance._pipeline_name = ""
    instance._component_name = ""
    instance._input_stream = SimpleNamespace(name="input")
    instance._endpoint = SimpleNamespace(
        id=1, name="events",
        environment=SimpleNamespace(config=SimpleNamespace(
            get_endpoint_config_by_id=lambda _: SimpleNamespace(tracing_enabled=False))),
        on_request_start=Mock(return_value=0.0), on_request_end=Mock(),
        on_pending_add=Mock(), on_pending_remove=Mock(),
        on_begin_request_failed=Mock(), on_missing_stream_id=Mock(), on_late_result=Mock(),
    )
    instance._handler = SimpleNamespace(
        begin_request=AsyncMock(return_value=None), consume_message=AsyncMock(),
        end_request=AsyncMock(), get_message_id=lambda sc, state, value: "id",
    )
    return instance


def _record(headers, partition=0):
    return SimpleNamespace(topic="events", partition=partition, offset=7, key=None, value=b"", headers=headers)


@pytest.mark.asyncio
@pytest.mark.parametrize("traced", [False, True])
@pytest.mark.parametrize("name", ["x-stream-id", "X-Stream-ID"])
async def test_source_continues_with_the_received_stream_id(traced, name):
    instance = _source(_Tracing() if traced else None)
    seen = []
    instance._handler.begin_request = AsyncMock(side_effect=lambda sc: seen.append(stream_id_from_context()))
    await instance._endpoint_request(_record([(name, b"request-1")]))
    assert seen == ["request-1"]


@pytest.mark.asyncio
@pytest.mark.parametrize("headers", [None, [("x-stream-id", b"")], [("x-stream-id", None)], [("x-stream-id", b"\xff")]])
async def test_source_generates_a_new_id_without_a_usable_header(headers):
    instance = _source()
    with_stream_id("outer")
    seen = []
    instance._handler.begin_request = AsyncMock(side_effect=lambda sc: seen.append(stream_id_from_context()))
    await instance._endpoint_request(_record(headers))
    await instance._endpoint_request(_record(headers))
    assert all(seen) and "outer" not in seen and seen[0] != seen[1]


@pytest.mark.asyncio
async def test_concurrent_messages_with_one_stream_id_receive_their_own_results():
    instance = _source()
    instance._has_result = True
    instance._pending = PendingRequests()
    instance._endpoint.on_unknown_message_id = Mock()
    instance._endpoint.environment.log = Mock()
    contexts, received = [], []

    async def consume(sc, state, msg, result):
        def callback(sc, state, value):
            received.append((msg.partition, value))
            result.done()
            return True

        result.set_result_callback("id", callback)
        contexts.append(copy_context())

    instance._handler.consume_message = consume
    headers = [("x-stream-id", b"shared")]
    first = asyncio.create_task(instance._endpoint_request(_record(headers, 0)))
    second = asyncio.create_task(instance._endpoint_request(_record(headers, 1)))
    while len(contexts) < 2:
        await asyncio.sleep(0)

    # A reply from another transport knows only the stream ID, shared by both.
    with_stream_id("shared")
    await instance._consume_result("reply")
    instance._endpoint.on_late_result.assert_called_once_with("shared")
    instance._endpoint.environment.log.error.assert_called_once()

    loop = asyncio.get_running_loop()
    await loop.create_task(instance._consume_result("second"), context=contexts[1])
    await asyncio.wait_for(second, 5)
    # Only the first message waits now, so the reply is no longer ambiguous.
    await instance._consume_result("first")
    await asyncio.wait_for(first, 5)
    assert received == [(1, "second"), (0, "first")]
    assert len(instance._pending) == 0

    await loop.create_task(instance._consume_result("late"), context=contexts[0])
    assert instance._endpoint.on_late_result.call_count == 2 and len(received) == 2


async def _sent_headers(stream_id, tracing):
    data_sink = SimpleNamespace(partitions_for=AsyncMock(return_value=1), send_message=AsyncMock())
    tasks = []
    instance = object.__new__(_AIOKafkaEndpointConsumer)
    instance._endpoint = SimpleNamespace(
        name="output", topic="events", datasink=data_sink,
        environment=SimpleNamespace(runtime=SimpleNamespace(
            create_task=lambda fn: tasks.append(asyncio.create_task(fn())))),
        on_request_start=lambda: 0.0, on_request_end=lambda start, error: None,
    )
    instance._stream = SimpleNamespace(name="output")

    async def consume(stream, state, value, msg):
        msg.send(lambda partition, offset, error: None)

    instance._handler = SimpleNamespace(
        begin_request=lambda stream: None,
        consume_message=consume, end_request=AsyncMock(),
    )
    instance._partitioner = None
    instance._pipeline_name = instance._component_name = ""
    instance._tracer = None
    instance._tracing = tracing
    instance._result_collect = AsyncMock()
    request_stream_id.set(stream_id)
    await instance.consume(object())
    await asyncio.gather(*tasks)
    return data_sink.send_message.await_args.args[4]


@pytest.mark.asyncio
async def test_sink_sends_the_id_of_the_current_request():
    assert await _sent_headers("request-1", None) == [("x-stream-id", b"request-1")]
    assert dict(await _sent_headers("request-1", _Tracing())) == {
        "traceparent": b"trace", "x-stream-id": b"request-1"}


@pytest.mark.asyncio
async def test_sink_sends_no_id_without_a_current_request():
    assert not await _sent_headers("", None)
    assert dict(await _sent_headers("", _Tracing())) == {"traceparent": b"trace"}
