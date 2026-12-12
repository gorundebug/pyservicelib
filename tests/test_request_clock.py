import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from pyservicelib_gorundebug.runtime.context import request


@pytest.mark.parametrize("naive", [False, True])
def test_native_request_deadline_uses_bound_clock_and_restores_scope(monkeypatch, naive):
    class NoSystemClock:
        @staticmethod
        def now(*args):
            raise AssertionError("native request used process wall time")

    clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
    deadline = clock + timedelta(seconds=1)
    if naive:
        deadline = deadline.replace(tzinfo=None)
    token = request.request_deadline.set(deadline)
    monkeypatch.setattr(request, "datetime", NoSystemClock)
    original = request._request_clock.get()
    try:
        with pytest.raises(ValueError, match="scope teardown"):
            with request.request_clock_scope(lambda: clock):
                assert request.request_context_error() is None
                with request.request_clock_scope(lambda: clock + timedelta(seconds=2)):
                    assert request.request_context_error() == "deadline exceeded"
                assert request.request_context_error() is None
                raise ValueError("scope teardown")
        assert request._request_clock.get() is original
    finally:
        request.request_deadline.reset(token)


@pytest.mark.asyncio
async def test_queued_task_inherits_native_clock_without_leaking_to_parent():
    clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
    release = asyncio.Event()
    original = request._request_clock.get()

    async def queued():
        await release.wait()
        return request.request_context_error()

    token = request.request_deadline.set(clock - timedelta(seconds=1))
    try:
        with request.request_clock_scope(lambda: clock):
            task = asyncio.create_task(queued())
        assert request._request_clock.get() is original
        release.set()
        assert await task == "deadline exceeded"
    finally:
        request.request_deadline.reset(token)
