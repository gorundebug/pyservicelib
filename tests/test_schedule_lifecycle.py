import asyncio
from datetime import datetime, timedelta, timezone

import pytest

from pyservicelib_gorundebug.api.models.call_semantics import CallSemantics
from pyservicelib_gorundebug.api.models.data_connector_type import DataConnectorType
from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
from pyservicelib_gorundebug.datasource.cron.apscheduler import APSchedulerEndpointConsumer
from pyservicelib_gorundebug.operators.input import InputStream
from pyservicelib_gorundebug.operators.map import MapStream
from pyservicelib_gorundebug.operators.functions import MapHandler
from pyservicelib_gorundebug.runtime.config.config import DataConnectorConfig, EndpointConfig, LinkConfig, PoolConfig, StreamConfig
from pyservicelib_gorundebug.runtime.config.stream_types import InputStreamConfig, MapStreamConfig
from pyservicelib_gorundebug.runtime.context import Context
from pyservicelib_gorundebug.runtime.context.request import request_context_scope, request_cancelled, request_deadline, with_stream_id
from pyservicelib_gorundebug.runtime.pool.taskpool import TaskPoolImpl
from pyservicelib_gorundebug.runtime.environment.log.log import NoopLogger
from pyservicelib_gorundebug.runtime.serde.serde import IntSerde, StreamSerde
from pyservicelib_gorundebug.datasource.temporal.workflow_environment import TemporalWorkflowEnvironment
from pyservicelib_gorundebug.runtime.schedule import ScheduleBackend, new_schedule_trigger
from .test_substream import LocalEnvironment


def fixture(body, *, queued=False, result=True, workflow=False, temporal=False):
    env = LocalEnvironment()
    env._log = NoopLogger()
    cfg = env.config.config
    cfg.data_connectors.append(DataConnectorConfig(id=10, name="clock", type=DataConnectorType.Cron, implementation="python/apscheduler"))
    cfg.endpoints.append(EndpointConfig(id=11, name="tick", functionName="Tick", idDataConnector=10, enabled=True, schedule="* * * * *", timezone="UTC", overlapPolicy="Skip", missedRunPolicy="Skip"))
    if temporal:
        cfg.data_connectors[0] = DataConnectorConfig.from_dict({
            "id": 10, "name": "clock", "type": DataConnectorType.Temporal, "implementation": "temporal/python",
            "address": "127.0.0.1:7233", "namespace": "default", "workerStopTimeout": 1000,
        })
        cfg.endpoints[0] = EndpointConfig.from_dict({
            "id": 11, "name": "tick", "functionName": "Tick", "idDataConnector": 10,
            "enabled": True, "schedule": "* * * * *", "timezone": "UTC",
            "overlapPolicy": "Skip", "missedRunPolicy": "Skip", "scheduleId": "unit",
            "temporalExecutionType": "Activity", "taskQueue": "unit",
            "activityStartToCloseTimeout": 1000, "maxConcurrentActivities": 1,
        })
    source = StreamConfig(id=1, name="schedule", type=TransformationType.Input, idService=1, idSource=0, idEndpoint=11, valueType="int", xPos=0, yPos=0, properties={"requestBudgetMs": 1000})
    output = StreamConfig(id=2, name="work", type=TransformationType.Map, idService=1, idSource=1, valueType="int", xPos=0, yPos=0)
    cfg.streams.extend([source, output])
    if queued:
        cfg.pools.append(PoolConfig(name="Schedule", executorsCount=1))
        cfg.links.append(LinkConfig(var_from=1, to=2, callSemantics=CallSemantics.TaskPool, poolName="Schedule"))
    cfg.init_runtime_config()
    if workflow:
        env = TemporalWorkflowEnvironment(cfg, 1, noop_metrics=True, noop_tracing=True)
        env._log = NoopLogger()
    env._serdes["int"] = StreamSerde(IntSerde("int"))
    pool = TaskPoolImpl("Schedule", env) if queued else None
    if pool is not None:
        env._task_pools["Schedule"] = pool
    stream = InputStream[int, int, str](InputStreamConfig(source), env)
    output_stream = MapStream[int, int](MapStreamConfig(output), stream, MapHandler(body))
    if result:
        stream.set_source(output_stream)
    trigger = new_schedule_trigger(11, "tick", datetime.now(timezone.utc), datetime.now(timezone.utc), ScheduleBackend.LOCAL)
    return env, stream, pool, trigger


@pytest.mark.asyncio
async def test_schedule_waits_for_actual_queued_result_and_supplies_context_everywhere():
    entered, release, submitted = asyncio.Event(), asyncio.Event(), asyncio.Event()
    delivered, ends = [], []

    async def body(_stream, value, out):
        entered.set()
        await release.wait()
        assert not request_cancelled.get().is_set()
        delivered.append(value)
        await out.out(value)

    env, stream, pool, trigger = fixture(body, queued=True)
    owner = Context()
    prior_deadline, prior_cancel = request_deadline.get(), request_cancelled.get()

    def check(sc):
        assert sc.stream is stream
        assert sc.stream.config.properties["requestBudgetMs"] == 1000
        assert sc.stream.environment.log is env.log

    class Handler:
        async def begin_request(self, ctx, sc):
            check(sc)
            return ctx.bounded(timedelta(seconds=5)), 42

        async def consume_message(self, ctx, sc, state, value):
            check(sc)
            assert state == 42
            await sc.collect(7)
            submitted.set()

        async def end_request(self, ctx, sc, error, state):
            check(sc)
            assert error is None and state == 42
            with request_context_scope(owner):
                await sc.collect(99)  # Completion uses the caller lifetime, not the released child.
            ends.append(state)
            ctx.cancel()

    consumer = APSchedulerEndpointConsumer(stream, Handler())
    await pool.start(owner)
    with_stream_id("queued")
    task = asyncio.create_task(consumer.on_trigger(owner, trigger))
    progress = asyncio.create_task(submitted.wait())
    try:
        async with asyncio.timeout(5):
            done, _ = await asyncio.wait((task, progress), return_when=asyncio.FIRST_COMPLETED)
            if task in done:
                await task
                assert submitted.is_set()
            await progress
            await entered.wait()
            assert not ends and not task.done()
            release.set()
            await task
    finally:
        release.set()
        task.cancel()
        progress.cancel()
        await asyncio.gather(task, progress, return_exceptions=True)
        await pool.stop(owner)
    assert delivered == [7, 99] and ends == [42]
    assert not owner.cancelled
    assert request_deadline.get() is prior_deadline
    assert request_cancelled.get() is prior_cancel


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["begin", "consume", "cancel", "deadline"])
async def test_schedule_failure_and_cancellation_finalize_once(mode):
    async def body(_stream, value, out):
        await out.out(value)

    _, stream, _, trigger = fixture(body)
    cause = RuntimeError(mode)
    ends, consumes = [], []

    class Handler:
        async def begin_request(self, ctx, sc):
            if mode == "begin":
                raise cause
            return ctx.bounded(timedelta()) if mode == "deadline" else ctx, 42

        async def consume_message(self, ctx, sc, state, value):
            consumes.append(state)
            if mode == "consume":
                raise cause
            ctx.cancel()

        async def end_request(self, ctx, sc, error, state):
            assert error is not None
            assert state == (None if mode == "begin" else 42)
            if mode in ("begin", "consume"):
                assert error is cause
            ends.append(state)

    consumer = APSchedulerEndpointConsumer(stream, Handler())
    owner = Context()
    with_stream_id(mode)
    with pytest.raises((RuntimeError, TimeoutError, asyncio.CancelledError)):
        await consumer.on_trigger(owner, trigger)
    assert len(ends) == (0 if mode == "begin" else 1)
    assert len(consumes) == (0 if mode in ("begin", "deadline") else 1)
    assert not owner.cancelled and not consumer._pending


@pytest.mark.asyncio
async def test_workflow_scope_uses_temporal_deadline_without_process_clock(monkeypatch):
    from pyservicelib_gorundebug.datasource.temporal import workflow_context
    from pyservicelib_gorundebug.runtime.context import context as native_context
    clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow_context.workflow, "info", lambda: object())
    monkeypatch.setattr(workflow_context.workflow, "now", lambda: clock)
    monkeypatch.setattr(workflow_context, "current_workflow_carrier", lambda: {})
    ctx = workflow_context.workflow_graph_context(int((clock + timedelta(seconds=5)).timestamp() * 1_000_000_000))

    class NoProcessTime:
        @staticmethod
        def now(*args):
            raise AssertionError("Workflow context used process wall time")

    monkeypatch.setattr(native_context, "datetime", NoProcessTime)
    with request_context_scope(ctx.child()):
        assert request_deadline.get() == clock + timedelta(seconds=5)


@pytest.mark.asyncio
@pytest.mark.parametrize("scheduled", [True, False])
async def test_scheduled_workflow_owns_lifecycle_through_real_graph_completion(monkeypatch, scheduled):
    """Real SDK graph/environment; native engine info/clock is a unit boundary."""
    from types import SimpleNamespace
    from pyservicelib_gorundebug.datasource.temporal import workflow_context
    from pyservicelib_gorundebug.datasource.temporal.workflow import EndpointEnvelope, execute_scheduled_workflow_graph_endpoint
    clock = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(workflow_context.workflow, "info", lambda: SimpleNamespace(workflow_id="scheduled", workflow_type="unit"))
    monkeypatch.setattr(workflow_context.workflow, "now", lambda: clock)
    monkeypatch.setattr(workflow_context, "current_workflow_carrier", lambda: {})
    ctx = workflow_context.workflow_graph_context(int((clock + timedelta(seconds=5)).timestamp() * 1_000_000_000))
    calls = []

    async def body(_stream, value, out):
        calls.append("processed")
        await out.out(value)

    env, stream, _, _ = fixture(body, workflow=True)

    class Handler:
        async def begin_request(self, work, sc):
            assert sc.stream is stream and work.time_left == 5
            assert request_deadline.get() == clock + timedelta(seconds=5)
            calls.append("begin")
            return work, 42

        async def consume_message(self, work, sc, state, trigger):
            assert state == 42 and trigger.backend == ScheduleBackend.TEMPORAL
            calls.append("consume")
            await sc.collect(7)

        async def end_request(self, work, sc, error, state):
            assert error is None and state == 42 and sc.stream is stream
            calls.append("end")

    envelope = EndpointEnvelope(1, 11, "workflow", "workflow", 0,
        scheduled=scheduled, schedule_id="scheduled",
        scheduled_at_unix_nano=int(clock.timestamp() * 1_000_000_000),
        fired_at_unix_nano=int(clock.timestamp() * 1_000_000_000),
        payload=bytes(stream.serde.serialize(22)))
    reply = await execute_scheduled_workflow_graph_endpoint(ctx=ctx, environment=env, stream=stream, envelope=envelope, handler=Handler())
    assert stream.serde.deserialize(reply.payload) == (7 if scheduled else 22)
    assert calls == (["begin", "consume", "processed", "end"] if scheduled else ["begin", "processed", "end"])
    assert not env._started and not env._tasks and not ctx.cancelled


@pytest.mark.asyncio
async def test_temporal_request_context_inherits_polling_owner(monkeypatch):
    from pyservicelib_gorundebug.datasource.temporal.connector import Connector
    async def body(*args):
        pass
    env, _, _, _ = fixture(body)
    connector = Connector(10, env)
    with pytest.raises(RuntimeError, match="admission is not started"):
        connector.request_context()

    # Avoid network/worker startup while exercising the actual admission phase.
    connector._started = True
    connector._client = object()
    monkeypatch.setattr(connector, "_build_queue_registrations", lambda: {})
    owner = Context(timedelta(seconds=5))
    await connector.start_admission(owner)
    child = connector.request_context()
    assert child._Context__parent is owner
    assert child._Context__deadline == owner._Context__deadline
    child.cancel()
    assert not owner.cancelled
    sibling = connector.request_context()
    owner.cancel()
    assert sibling.cancelled
    await connector.stop_admission(owner)
    with pytest.raises(RuntimeError, match="admission is not started"):
        connector.request_context()


@pytest.mark.asyncio
async def test_temporal_schedule_factory_waits_for_queued_graph_before_end(monkeypatch):
    from pyservicelib_gorundebug.datasource.temporal.temporal import make_schedule_endpoint_consumer
    from pyservicelib_gorundebug.datasource.temporal.workflow import EndpointEnvelope
    submitted, entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ends = []

    async def body(_stream, value, out):
        entered.set()
        await release.wait()
        await out.out(value)

    env, stream, pool, trigger = fixture(body, queued=True, temporal=True)
    class Handler:
        async def begin_request(self, ctx, sc):
            assert sc.stream is stream
            return ctx, 42

        async def consume_message(self, ctx, sc, state, value):
            assert state == 42 and value.backend == ScheduleBackend.TEMPORAL
            await sc.collect(13)
            submitted.set()

        async def end_request(self, ctx, sc, error, state):
            assert error is None and state == 42 and sc.stream is stream
            ends.append(state)

    consumer = make_schedule_endpoint_consumer(stream, Handler())
    connector = env.get_managed_data_connector(10)
    connector._started = True
    connector._client = object()
    monkeypatch.setattr(connector, "_build_queue_registrations", lambda: {})
    owner = Context()
    await connector.start_admission(owner)
    await pool.start(owner)
    envelope = EndpointEnvelope(1, 11, "activity", "activity", 0, scheduled=True, schedule_id="unit",
        scheduled_at_unix_nano=int(trigger.scheduled_at.timestamp() * 1_000_000_000),
        fired_at_unix_nano=int(trigger.fired_at.timestamp() * 1_000_000_000))
    task = asyncio.create_task(consumer.activate(envelope))
    progress = asyncio.create_task(submitted.wait())
    try:
        async with asyncio.timeout(5):
            done, _ = await asyncio.wait((task, progress), return_when=asyncio.FIRST_COMPLETED)
            if task in done:
                await task
                assert submitted.is_set()
            await progress
            await entered.wait()
            assert not ends and not task.done()
            release.set()
            reply = await task
            assert stream.serde.deserialize(reply.payload) == 13
    finally:
        release.set()
        task.cancel()
        progress.cancel()
        await asyncio.gather(task, progress, return_exceptions=True)
        await pool.stop(owner)
        await connector.stop_admission(owner)
    assert ends == [42] and not owner.cancelled and not consumer._pending
