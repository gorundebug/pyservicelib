from types import SimpleNamespace

import pytest

from pyservicelib_gorundebug.datasink import temporal as temporal_sink
from pyservicelib_gorundebug.datasink.temporal import temporal as implementation
from pyservicelib_gorundebug.runtime.context import request_stream_id


class Handler:
    def __init__(self) -> None:
        self.events: list[object] = []

    async def begin_request(self, stream) -> str:
        self.events.append("begin")
        return "state"

    def get_message_id(self, stream, handler_state, value) -> str:
        assert handler_state == "state"
        return f"order-{value}"

    async def end_request(self, stream, error, state) -> None:
        self.events.append((error, state))


@pytest.fixture
def sink(monkeypatch):
    submitted: list[tuple[int, object, bool]] = []

    async def submit_endpoint(endpoint_id, envelope, wait):
        submitted.append((endpoint_id, envelope, wait))
        if envelope.payload == b"fail":
            raise RuntimeError("temporal unavailable")
        return SimpleNamespace(payload=b"result")

    endpoint = SimpleNamespace(
        id=1,
        name="job",
        datasink=SimpleNamespace(environment=SimpleNamespace(tracing=None)),
        on_request_start=lambda: 0,
        on_request_end=lambda *_: None,
        add_endpoint_consumer=lambda _: None,
    )
    datasink = SimpleNamespace(enter=lambda: None, leave=lambda _: None)
    connector = SimpleNamespace(submit_endpoint=submit_endpoint)
    monkeypatch.setattr(
        implementation, "_create_endpoint", lambda _: (endpoint, datasink, connector)
    )
    results: list[str] = []

    async def consume_result(value: str) -> None:
        results.append(value)

    serde = SimpleNamespace(serialize=lambda v: v.encode(), deserialize=lambda v: v.decode())
    stream = SimpleNamespace(
        name="submitJob",
        config=SimpleNamespace(pipeline="", component=""),
        serde=serde,
        input_serde=serde,
        consume_result=consume_result,
        set_sink_consumer=lambda _: None,
        environment=SimpleNamespace(
            runtime=SimpleNamespace(register_endpoint_consumer=lambda _: None)
        ),
    )
    return stream, submitted, results


@pytest.mark.asyncio
async def test_handler_selects_the_job_identity_and_sees_the_whole_request(sink) -> None:
    stream, submitted, results = sink
    handler = Handler()
    consumer = temporal_sink.make_endpoint_consumer_with_result(stream, handler)
    token = request_stream_id.set("request-1")
    try:
        await consumer.consume("7")
        with pytest.raises(RuntimeError) as raised:
            await consumer.consume("fail")
    finally:
        request_stream_id.reset(token)
    assert [envelope.message_id for _, envelope, _ in submitted] == ["order-7", "order-fail"]
    assert submitted[0][1].stream_id == "request-1"
    assert submitted[0][2] is True
    assert results == ["result"]
    assert handler.events == ["begin", (None, "state"), "begin", (raised.value, "state")]


@pytest.mark.asyncio
async def test_handler_is_used_without_a_result(sink) -> None:
    stream, submitted, results = sink
    await temporal_sink.make_endpoint_consumer(stream, Handler()).consume("7")
    assert submitted[0][1].message_id == "order-7"
    assert submitted[0][2] is False
    assert results == []


@pytest.mark.parametrize(
    "make",
    [temporal_sink.make_endpoint_consumer, temporal_sink.make_endpoint_consumer_with_result],
)
def test_incomplete_handler_fails_at_startup(sink, make) -> None:
    class JobSink:
        async def begin_request(self, stream) -> None: ...

    with pytest.raises(TypeError, match="JobSink .*'submitJob'.*get_message_id, end_request"):
        make(sink[0], JobSink())
