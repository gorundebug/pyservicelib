"""Request-state ownership across all four gRPC Sink modes."""
import asyncio
import pytest
from pyservicelib_gorundebug.datasink.grpc.grpcds import (
    _NoStreamingSinkConsumer, _ServerStreamingSinkConsumer,
    _ClientStreamingSinkConsumer, _BidiStreamingSinkConsumer,
)
from pyservicelib_gorundebug.runtime.context.request import request_stream_id
from .test_grpc_sink_streaming import _FakeEndpoint, _FakeStream, _RecordingHandler


CASES = [(kind, stage) for kind in (_NoStreamingSinkConsumer, _ServerStreamingSinkConsumer,
                                   _ClientStreamingSinkConsumer, _BidiStreamingSinkConsumer)
         for stage in ('begin', 'consume')
         if stage == 'begin' or kind in (_NoStreamingSinkConsumer, _ServerStreamingSinkConsumer)]


@pytest.mark.asyncio
@pytest.mark.parametrize('kind,stage', CASES)
async def test_cancelled_callback_owns_finalization(kind, stage):
    entered = asyncio.Event()
    endpoint = _FakeEndpoint()
    class Handler(_RecordingHandler):
        async def begin_request(self, sc):
            if stage == 'begin':
                entered.set()
                await asyncio.Event().wait()
            return await super().begin_request(sc)
        async def consume_message(self, sc, state, value, sender, result):
            entered.set()
            await asyncio.Event().wait()
    handler = Handler()
    async def client(*args, **kwargs):
        raise AssertionError('cancelled callback must not open a transport')
    consumer = kind(endpoint, _FakeStream(), handler, None, None, client)
    token = request_stream_id.set('cancel-callback')
    task = asyncio.create_task(consumer.consume('value'))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(handler.end_calls) == (0 if stage == 'begin' else 1)
        if handler.end_calls:
            assert isinstance(handler.end_calls[0], asyncio.CancelledError)
        if hasattr(consumer, '_pending'):
            assert not consumer._pending.get('cancel-callback')[1]
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        request_stream_id.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [_ClientStreamingSinkConsumer, _BidiStreamingSinkConsumer])
async def test_cancelled_rpc_creation_releases_reservation_and_finalizes(kind):
    entered = asyncio.Event()
    handler = _RecordingHandler()
    endpoint = _FakeEndpoint()
    async def client(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()
    consumer = kind(endpoint, _FakeStream(), handler, None, None, client)
    token = request_stream_id.set('cancel-open')
    task = asyncio.create_task(consumer.consume('value'))
    try:
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(handler.end_calls) == 1
        assert isinstance(handler.end_calls[0], asyncio.CancelledError)
        assert len(endpoint.request_ends) == 1
        assert not consumer._pending.get('cancel-open')[1]
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        request_stream_id.reset(token)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [_NoStreamingSinkConsumer, _ServerStreamingSinkConsumer])
async def test_end_failure_is_not_retried_and_metrics_are_released(kind):
    endpoint = _FakeEndpoint()
    class Handler(_RecordingHandler):
        async def consume_message(self, *args):
            raise ValueError('consume rejected')
        async def end_request(self, sc, error, state):
            await super().end_request(sc, error, state)
            raise RuntimeError('end failed')
    handler = Handler()
    consumer = kind(endpoint, _FakeStream(), handler, None, None, None)
    with pytest.raises(RuntimeError, match='end failed'):
        await consumer.consume('value')
    assert len(handler.end_calls) == 1
    assert isinstance(handler.end_calls[0], ValueError)
    assert len(endpoint.request_ends) == 1
