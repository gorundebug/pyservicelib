import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import cast

import pytest
from temporalio.worker import ExecuteActivityInput, Worker

from pyservicelib_gorundebug.runtime.common import TypedSinkStream
from pyservicelib_gorundebug.runtime.common import ServiceStream
from pyservicelib_gorundebug.api.models.data_connector_implementation import (
    DataConnectorImplementation,
)
from pyservicelib_gorundebug.api.models.temporal_execution_type import (
    TemporalExecutionType,
)
from pyservicelib_gorundebug.api.models.data_type import DataType
from pyservicelib_gorundebug.runtime.context import (
    request_cancelled,
    request_deadline,
    request_priority,
    request_stream_id,
)
from pyservicelib_gorundebug.runtime.durable_context import (
    current_durable_call_context,
    durable_call_delay,
    durable_call_heartbeat,
)
from pyservicelib_gorundebug.runtime.environment.metrics.metrics import NoopMetrics
from pyservicelib_gorundebug.runtime.environment.tracing import (
    Tracing,
    sampling_enabled,
    sampling_scope,
)
from pyservicelib_gorundebug.runtime.environment.tracing.tracing import Tracer
from pyservicelib_gorundebug.runtime.pool import PoolCancelledError
from pyservicelib_gorundebug.runtime.config import TypeConfig, ServiceAppConfig
from pyservicelib_gorundebug.runtime.serde import StringSerde
from pyservicelib_gorundebug.datasource.temporal.connector import (
    Connector,
    EndpointEnvelope,
    EndpointResult,
    _DirectEndpointWorkflowRequest,
    _EndpointRegistration,
    _WorkflowEndpointConfig,
    _WorkflowSubmission,
    _direct_workflow_type,
    _endpoint_workflow_id,
    _make_endpoint_activity,
    _opentelemetry_plugins,
    _resolve_worker_stop_timeout,
    execute_direct_endpoint_workflow,
    _schedule_workflow_id,
    _scheduled_time_nanos,
    _submit_endpoint_from_workflow,
    _temporal_cron_expression,
    _validate_workflow_ownership,
)
from pyservicelib_gorundebug.datasource.temporal.workflow_environment import (
    TemporalWorkflowEnvironment,
    _WorkflowPriorityTaskPool,
    _WorkflowTaskPool,
)
from pyservicelib_gorundebug.datasource.temporal.workflow import (
    direct_workflow_request,
    execute_workflow_graph_endpoint,
)
from pyservicelib_gorundebug.runtime.context.context import Context
from pyservicelib_gorundebug.datasource.temporal.context_propagation import (
    TEMPORAL_HEADER_DEADLINE_UNIX_NANO,
    TEMPORAL_HEADER_PRIORITY,
    TEMPORAL_HEADER_STREAM_ID,
    _ActivityInbound,
    _current_carrier,
    _encode_carrier,
)
from pyservicelib_gorundebug.datasink.temporal import temporal as temporal_sink


def test_worker_stop_timeout_inherits_and_respects_service_boundary() -> None:
    assert _resolve_worker_stop_timeout(0, 30_000) == 30_000
    assert _resolve_worker_stop_timeout(5_000, 30_000) == 5_000
    with pytest.raises(ValueError, match="must not be negative"):
        _resolve_worker_stop_timeout(-1, 30_000)
    with pytest.raises(ValueError, match="exceeds service shutdownTimeout"):
        _resolve_worker_stop_timeout(30_001, 30_000)


def test_temporal_sink_shares_one_endpoint_between_independent_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class DataSinkStub:
        def __init__(self) -> None:
            self.endpoints: dict[int, object] = {}

        def get_endpoint(self, endpoint_id: int) -> object | None:
            return self.endpoints.get(endpoint_id)

        def add_endpoint(self, endpoint: object) -> None:
            self.endpoints[endpoint.id] = endpoint  # type: ignore[attr-defined]

    class ConnectorStub:
        def __init__(self) -> None:
            self.registrations: list[int] = []

        def register_endpoint_submission(self, endpoint_id: int) -> None:
            self.registrations.append(endpoint_id)

    class EndpointStub:
        def __init__(self, datasink: object, endpoint_id: int) -> None:
            self.datasink = datasink
            self.id = endpoint_id

    datasink = DataSinkStub()
    connector = ConnectorStub()
    environment = SimpleNamespace(
        config=SimpleNamespace(
            get_endpoint_config_by_id=lambda endpoint_id: SimpleNamespace(
                id=endpoint_id, id_data_connector=10, name="Shared"
            )
        )
    )
    monkeypatch.setattr(
        temporal_sink,
        "_get_or_create_datasink",
        lambda connector_id, env: (datasink, connector),
    )
    monkeypatch.setattr(temporal_sink, "DataSinkEndpoint", EndpointStub)

    first, _, _ = temporal_sink._create_endpoint(
        cast(TypedSinkStream[object, object], SimpleNamespace(environment=environment, endpoint_id=7))
    )
    second, _, _ = temporal_sink._create_endpoint(
        cast(TypedSinkStream[object, object], SimpleNamespace(environment=environment, endpoint_id=7))
    )

    assert first is second
    assert list(datasink.endpoints) == [7]
    assert connector.registrations == [7, 7]


@pytest.mark.asyncio
async def test_worker_shutdown_joins_every_worker_before_reporting_error() -> None:
    events: list[str] = []

    class WorkerStub:
        def __init__(self, name: str, error: Exception | None = None) -> None:
            self.name = name
            self.error = error

        async def shutdown(self) -> None:
            events.append(f"shutdown:{self.name}")
            if self.error is not None:
                raise self.error

    async def failed_run() -> None:
        await asyncio.sleep(0)
        events.append("run:failed")
        raise RuntimeError("worker run failed")

    connector = object.__new__(Connector)
    connector._workers = [
        cast(Worker, WorkerStub("first", RuntimeError("shutdown failed"))),
        cast(Worker, WorkerStub("second")),
    ]
    connector._worker_tasks = [asyncio.create_task(failed_run())]  # type: ignore[attr-defined]

    with pytest.raises(RuntimeError, match="shutdown failed"):
        await connector._shutdown_workers()  # type: ignore[attr-defined]

    assert events == ["shutdown:first", "shutdown:second", "run:failed"]
    assert connector._workers == []  # type: ignore[attr-defined]
    assert connector._worker_tasks == []  # type: ignore[attr-defined]


def test_temporal_cron_preserves_portable_minute_semantics() -> None:
    assert _temporal_cron_expression("  */5   * * * * ") == "0 */5 * * * *"


def test_typed_workflow_request_normalizes_nested_converter_values() -> None:
    request = _DirectEndpointWorkflowRequest(
        "Temporal",
        EndpointEnvelope(
            1,
            14,
            "message-1",
            "stream-1",
            0,
            payload=list(b"payload"),  # type: ignore[arg-type]
        ),
        (
            _WorkflowEndpointConfig(
                10,
                "Sequential Activity A",
                "automation-activity-jobs",
                list("Activity"),  # type: ignore[arg-type]
                "temporal.endpoint.sequential_activity_a.v1",
                "",
                60_000,
                30_000,
                5_000,
                3,
            ),
        ),
    )

    normalized = direct_workflow_request(request)

    assert normalized.envelope.payload == b"payload"
    assert normalized.endpoints[0].execution_type is TemporalExecutionType.ACTIVITY


def test_workflow_identity_uses_connector_endpoint_and_business_message_id() -> None:
    assert _endpoint_workflow_id(
        "Temporal Main", "Durable Job", "order/42:item 7"
    ) == "temporal_main/endpoint/durable_job/order%2F42%3Aitem%207"


def test_temporal_otel_plugin_is_enabled_only_for_replay_safe_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.connector.otel_trace.get_tracer_provider",
        lambda: object(),
    )
    assert _opentelemetry_plugins() == []

    class _ReplaySafeProvider:
        @staticmethod
        def id_generator() -> object:
            return object()

    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.connector.otel_trace.get_tracer_provider",
        lambda: _ReplaySafeProvider(),
    )
    assert len(_opentelemetry_plugins()) == 1


@pytest.mark.asyncio
async def test_workflow_task_pool_is_unbounded_and_waits_for_all_work() -> None:
    gate = asyncio.Event()
    entered = asyncio.Event()
    completed: list[int] = []
    failures: list[BaseException] = []
    pool = _WorkflowTaskPool("workflow", 1, failures.append, now=_fixed_workflow_time)
    await pool.start(Context())

    async def first() -> None:
        entered.set()
        await gate.wait()
        completed.append(1)

    await pool.add_task(first)
    await entered.wait()
    await pool.add_task(lambda: _append_async(completed, 2))
    await pool.add_task(lambda: _append_async(completed, 3))
    gate.set()
    await pool.wait_idle()
    await pool.stop(Context())

    assert completed == [1, 2, 3]
    assert failures == []


@pytest.mark.asyncio
async def test_workflow_priority_pool_preserves_priority_then_fifo() -> None:
    gate = asyncio.Event()
    entered = asyncio.Event()
    completed: list[int] = []
    failures: list[BaseException] = []
    pool = _WorkflowPriorityTaskPool(
        "priority", 1, failures.append, now=_fixed_workflow_time
    )
    await pool.start(Context())

    async def blocker() -> None:
        entered.set()
        await gate.wait()

    await pool.add_task(0, blocker)
    await entered.wait()
    await pool.add_task(7, lambda: _append_async(completed, 7))
    await pool.add_task(2, lambda: _append_async(completed, 2))
    await pool.add_task(2, lambda: _append_async(completed, 3))
    gate.set()
    await pool.wait_idle()
    await pool.stop(Context())

    assert completed == [2, 3, 7]
    assert failures == []


@pytest.mark.asyncio
async def test_workflow_pool_limits_logical_executors_and_stop_drains() -> None:
    release = asyncio.Event()
    two_entered = asyncio.Event()
    active = 0
    maximum_active = 0
    completed = 0
    failures: list[BaseException] = []
    pool = _WorkflowTaskPool("workflow", 2, failures.append, now=_fixed_workflow_time)
    await pool.start(Context())

    async def task() -> None:
        nonlocal active, maximum_active, completed
        active += 1
        maximum_active = max(maximum_active, active)
        if active == 2:
            two_entered.set()
        await release.wait()
        completed += 1
        active -= 1

    for _ in range(5):
        await pool.add_task(task)
    await two_entered.wait()
    assert maximum_active == 2
    stop = asyncio.create_task(pool.stop(Context()))
    await asyncio.sleep(0)
    assert not stop.done()
    release.set()
    await stop

    assert completed == 5
    assert failures == []
    assert not pool.has_work


@pytest.mark.asyncio
async def test_workflow_pool_propagates_task_failure_and_rejects_canceled_admission() -> None:
    failures: list[BaseException] = []
    pool = _WorkflowTaskPool("workflow", 1, failures.append, now=_fixed_workflow_time)
    await pool.start(Context())

    async def fail() -> None:
        raise RuntimeError("expected workflow pool failure")

    await pool.add_task(fail)
    await pool.wait_idle()
    assert len(failures) == 1
    assert "expected workflow pool failure" in str(failures[0])

    cancelled = asyncio.Event()
    cancelled.set()
    token = request_cancelled.set(cancelled)
    try:
        with pytest.raises(PoolCancelledError):
            await pool.add_task(lambda: _append_async([], 1))
    finally:
        request_cancelled.reset(token)
    await pool.stop(Context())


async def _append_async(target: list[int], value: int) -> None:
    target.append(value)


def _fixed_workflow_time() -> datetime:
    return datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_workflow_stream_registry_matches_service_virtual_stream_semantics() -> None:
    environment = TemporalWorkflowEnvironment.__new__(TemporalWorkflowEnvironment)
    environment._streams = {}  # type: ignore[attr-defined]
    virtual = SimpleNamespace(id=9)
    canonical = SimpleNamespace(id=9)

    environment.register_stream(cast(ServiceStream, virtual))
    environment.register_stream(cast(ServiceStream, canonical))

    assert environment._streams[9] is canonical  # type: ignore[attr-defined]


def test_workflow_named_primitive_uses_its_underlying_serde() -> None:
    environment = TemporalWorkflowEnvironment.__new__(TemporalWorkflowEnvironment)
    environment._serdes = {}  # type: ignore[attr-defined]
    automation_job = TypeConfig(name="AutomationJob", type=DataType.string)
    environment._config = cast(ServiceAppConfig, SimpleNamespace(
        get_type_by_name=lambda name: (
            automation_job if name == "AutomationJob" else None
        )
    ))

    serde = environment.get_type_serde("AutomationJob")

    assert isinstance(serde, StringSerde)
    assert serde.deserialize(serde.serialize("job-1", bytearray())) == "job-1"


@pytest.mark.asyncio
async def test_workflow_completion_is_woken_by_async_graph_failure() -> None:
    environment = TemporalWorkflowEnvironment.__new__(TemporalWorkflowEnvironment)
    environment._failure = None  # type: ignore[attr-defined]
    environment._failure_event = asyncio.Event()  # type: ignore[attr-defined]
    environment._tasks = set()  # type: ignore[attr-defined]
    environment._task_pools = {}  # type: ignore[attr-defined]
    environment._priority_task_pools = {}  # type: ignore[attr-defined]
    result: asyncio.Future[object] = asyncio.get_running_loop().create_future()
    failure = RuntimeError("expected asynchronous graph failure")

    waiter = asyncio.create_task(environment.wait_for_completion(result))
    await asyncio.sleep(0)
    environment._record_failure(failure)  # type: ignore[attr-defined]

    with pytest.raises(RuntimeError, match="expected asynchronous graph failure"):
        await waiter


@pytest.mark.asyncio
async def test_workflow_result_waits_for_async_graph_quiescence() -> None:
    environment = TemporalWorkflowEnvironment.__new__(TemporalWorkflowEnvironment)
    environment._failure = None  # type: ignore[attr-defined]
    environment._failure_event = asyncio.Event()  # type: ignore[attr-defined]
    environment._task_pools = {}  # type: ignore[attr-defined]
    environment._priority_task_pools = {}  # type: ignore[attr-defined]
    branch_finished = asyncio.Event()

    async def branch() -> None:
        await asyncio.sleep(0)
        branch_finished.set()

    task = asyncio.create_task(branch())
    environment._tasks = {task}  # type: ignore[attr-defined]
    task.add_done_callback(
        lambda completed: environment._tasks.discard(completed)  # type: ignore[attr-defined]
    )
    result: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    result.set_result("done")

    assert await environment.wait_for_completion(result) == "done"
    assert branch_finished.is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("endpoint_enabled", "carrier", "provider_enabled", "expected_sampling"),
    (
        (True, {}, True, True),
        (False, {"x-trace": "1"}, True, True),
        (False, {}, True, False),
        (True, {"x-trace": "1"}, False, False),
    ),
)
async def test_direct_workflow_graph_sampling_uses_endpoint_or_carrier(
    monkeypatch: pytest.MonkeyPatch,
    endpoint_enabled: bool,
    carrier: dict[str, str],
    provider_enabled: bool,
    expected_sampling: bool,
) -> None:
    caller_context = Context()

    class TestTracing(Tracing):
        def tracer(self, name: str) -> Tracer:
            raise AssertionError("This test only uses carrier extraction")

    class Environment:
        def __init__(self) -> None:
            self.tracing = TestTracing() if provider_enabled else None
            endpoint = SimpleNamespace(tracing_enabled=endpoint_enabled)
            self.config = SimpleNamespace(
                get_endpoint_config_by_id=lambda endpoint_id: endpoint
            )

        async def start(self, _ctx: Context) -> None:
            assert _ctx is caller_context

        async def finish(self, ctx: Context) -> None:
            assert ctx is caller_context

        async def wait_for_completion(
            self, result: asyncio.Future[object] | None
        ) -> object | None:
            return None if result is None else await result

    class Stream:
        endpoint_id = 17

        @staticmethod
        def get_result_stream() -> None:
            return None

    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.workflow.current_workflow_carrier",
        lambda: carrier,
    )

    activated = False

    async def activate(_envelope: EndpointEnvelope) -> None:
        nonlocal activated
        activated = True
        assert sampling_enabled() is expected_sampling

    result = await execute_workflow_graph_endpoint(
        ctx=caller_context,
        environment=Environment(),  # type: ignore[arg-type]
        stream=Stream(),  # type: ignore[arg-type]
        envelope=EndpointEnvelope(1, 17, "message", "stream", 0),
        activate=activate,
    )
    assert activated
    assert result == EndpointResult()


@pytest.mark.asyncio
async def test_direct_workflow_endpoint_uses_durable_timer_and_noop_heartbeat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    waited: list[timedelta] = []

    async def sleep(duration: timedelta) -> None:
        waited.append(duration)

    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.workflow.workflow.sleep",
        sleep,
    )
    monkeypatch.setattr(
        "pyservicelib_gorundebug.runtime.durable_context.threading.Lock",
        lambda: (_ for _ in ()).throw(AssertionError("Workflow used threading.Lock")),
    )

    async def handler(envelope: EndpointEnvelope) -> EndpointResult:
        assert current_durable_call_context() is not None
        durable_call_heartbeat("ignored in Workflow")
        assert await durable_call_delay(timedelta(hours=1))
        return EndpointResult(payload=envelope.payload + b"-done")

    workflow_type = _direct_workflow_type("Temporal", "Workflow Job")
    request = _DirectEndpointWorkflowRequest(
        "temporal",
        EndpointEnvelope(
            1, 12, "workflow-1", "request-1", 0, payload=b"job"
        ),
        (),
    )
    converted_request = asdict(request)
    converted_request["envelope"]["payload"] = list(b"job")
    result = await execute_direct_endpoint_workflow(
        converted_request,
        endpoint_id=12,
        workflow_type=workflow_type,
        handler=handler,
        encode_input=lambda value: bytes(value),
    )
    assert result.payload == b"job-done"
    assert waited == [timedelta(hours=1)]
    assert _schedule_workflow_id("Temporal Connector", "Workflow Job") == (
        "temporal_connector/schedule/workflow_job"
    )


@pytest.mark.asyncio
async def test_workflow_temporal_sinks_await_sequential_and_fanout_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    suffixes = {
        "temporal.endpoint.activity_a.v1": b"-a",
        "temporal.endpoint.activity_b.v1": b"-b",
        "temporal.endpoint.activity_c.v1": b"-c",
    }

    async def execute_activity(
        activity_type: str, envelope: EndpointEnvelope, **_options: object
    ) -> EndpointResult:
        return EndpointResult(envelope.payload + suffixes[activity_type])

    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.workflow.workflow.execute_activity",
        execute_activity,
    )
    submission = _WorkflowSubmission(
        "temporal",
        {
            endpoint_id: _WorkflowEndpointConfig(
                endpoint_id,
                f"activity{suffix.upper()}",
                "automation",
                TemporalExecutionType.ACTIVITY,
                f"temporal.endpoint.activity_{suffix}.v1",
                "",
                10_000,
                1_000,
                0,
                1,
            )
            for endpoint_id, suffix in ((1, "a"), (2, "b"), (3, "c"))
        },
    )
    first = await _submit_endpoint_from_workflow(
        submission,
        1,
        EndpointEnvelope(1, 1, "fanout-a", "fanout", 0, payload=b"start"),
    )
    sequential = await _submit_endpoint_from_workflow(
        submission,
        2,
        EndpointEnvelope(
            1, 2, "sequence-b", "sequence", 0, payload=first.payload
        ),
    )
    fanout = [
        await _submit_endpoint_from_workflow(
            submission,
            endpoint_id,
            EndpointEnvelope(
                1,
                endpoint_id,
                f"fanout-{endpoint_id}",
                "fanout",
                0,
                payload=first.payload,
            ),
        )
        for endpoint_id in (2, 3)
    ]
    assert sequential.payload == b"start-a-b"
    assert [result.payload for result in fanout] == [b"start-a-b", b"start-a-c"]


@pytest.mark.asyncio
async def test_sink_with_result_contract_matches_activity_and_workflow(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def execute_activity(
        _activity_type: str, envelope: EndpointEnvelope, **_options: object
    ) -> EndpointResult:
        return EndpointResult(envelope.payload + b"-activity")

    async def execute_child_workflow(
        _workflow_type: str,
        request: _DirectEndpointWorkflowRequest,
        **_options: object,
    ) -> EndpointResult:
        return EndpointResult(request.envelope.payload + b"-workflow")

    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.workflow.workflow.execute_activity",
        execute_activity,
    )
    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.workflow.workflow.execute_child_workflow",
        execute_child_workflow,
    )
    submission = _WorkflowSubmission(
        "temporal",
        {
            1: _WorkflowEndpointConfig(
                1,
                "activityResult",
                "automation",
                TemporalExecutionType.ACTIVITY,
                "temporal.endpoint.activity_result.v1",
                "",
                10_000,
                1_000,
                0,
                1,
            ),
            2: _WorkflowEndpointConfig(
                2,
                "workflowResult",
                "automation",
                TemporalExecutionType.WORKFLOW,
                "",
                "temporal.endpoint.workflow_result.v1",
                10_000,
                1_000,
                0,
                1,
            ),
        },
    )
    activity_result = await _submit_endpoint_from_workflow(
        submission,
        1,
        EndpointEnvelope(1, 1, "activity-result", "contract", 0, payload=b"value"),
    )
    workflow_result = await _submit_endpoint_from_workflow(
        submission,
        2,
        EndpointEnvelope(1, 2, "workflow-result", "contract", 0, payload=b"value"),
    )
    assert activity_result.payload == b"value-activity"
    assert workflow_result.payload == b"value-workflow"


class _Config:
    def __init__(self) -> None:
        self.connector = SimpleNamespace(
            id=7,
            name="Temporal Main",
            implementation=DataConnectorImplementation.TemporalPython,
        )
        self.endpoint = SimpleNamespace(
            id=11,
            name="Durable Job",
            id_data_connector=7,
            enabled=True,
            task_queue="automation",
            activity_start_to_close_timeout=1_000,
            activity_heartbeat_timeout=0,
            workflow_execution_timeout=10_000,
            maximum_attempts=3,
        )

    def get_data_connector_by_id(self, connector_id: int):
        assert connector_id == 7
        return self.connector

    def get_endpoint_config_by_id(self, endpoint_id: int):
        assert endpoint_id == 11
        return self.endpoint


class _Environment:
    def __init__(self) -> None:
        self.config = _Config()
        self.service_config = SimpleNamespace(id=1, name="Automation Service")
        self.metrics = NoopMetrics()
        self.log = SimpleNamespace(warn=lambda *_: None, error=lambda *_: None)


def test_scheduled_time_uses_temporal_schedule_workflow_id_suffix() -> None:
    fallback = datetime(2026, 8, 24, 12, 35, 1, tzinfo=timezone.utc)
    assert _scheduled_time_nanos(
        "temporal/schedule/durableJob-2026-08-24T12:30:00.123456789Z",
        fallback,
    ) == 1_787_574_600_123_456_789
    assert _scheduled_time_nanos("manual-workflow", fallback) == int(
        fallback.timestamp() * 1_000_000_000
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("sender_id", [11, 42])
async def test_on_demand_endpoint_runs_inside_activity_scope(monkeypatch, sender_id) -> None:
    received: list[EndpointEnvelope] = []
    heartbeats: list[object] = []
    monkeypatch.setattr(
        "pyservicelib_gorundebug.datasource.temporal.connector.activity.heartbeat",
        heartbeats.append,
    )

    async def handler(envelope: EndpointEnvelope) -> EndpointResult:
        received.append(envelope)
        durable = current_durable_call_context()
        assert durable is not None
        assert durable.message_id == "item/42"
        durable_call_heartbeat("accepted")
        return EndpointResult(payload=b"accepted")

    function = _make_endpoint_activity(
        _EndpointRegistration(11, "temporal.endpoint.durable_job.v1", handler)
    )
    envelope = EndpointEnvelope(
        version=1,
        endpoint_id=sender_id,
        message_id="item/42",
        stream_id="stream-1",
        priority=0,
        payload=b"value",
    )

    result = await function(envelope)

    assert received[0].scheduled is False
    assert received[0].endpoint_id == 11
    assert received[0].message_id == envelope.message_id
    assert received[0].stream_id == envelope.stream_id
    assert envelope.endpoint_id == sender_id
    assert result == EndpointResult(payload=b"accepted")
    assert heartbeats == ["accepted"]
    assert current_durable_call_context() is None


@pytest.mark.asyncio
async def test_endpoint_activity_propagates_business_error() -> None:
    async def handler(_envelope: EndpointEnvelope) -> EndpointResult:
        raise RuntimeError("business failure")

    function = _make_endpoint_activity(
        _EndpointRegistration(11, "temporal.endpoint.durable_job.v1", handler)
    )
    envelope = EndpointEnvelope(
        version=1,
        endpoint_id=11,
        message_id="job-2",
        stream_id="stream-2",
        priority=0,
        payload=b"value",
    )

    with pytest.raises(RuntimeError, match="business failure"):
        await function(envelope)


@pytest.mark.asyncio
@pytest.mark.parametrize("version,message_id", [(2, "job"), (1, "")])
async def test_remote_endpoint_activity_rejects_invalid_envelope(version, message_id) -> None:
    async def handler(_envelope: EndpointEnvelope) -> EndpointResult:
        pytest.fail("invalid remote envelope reached the graph")

    function = _make_endpoint_activity(
        _EndpointRegistration(11, "temporal.endpoint.durable_job.v1", handler)
    )
    envelope = EndpointEnvelope(
        version=version, endpoint_id=42, message_id=message_id,
        stream_id="stream-1", priority=0, payload=b"value",
    )
    with pytest.raises(ValueError, match="invalid Temporal endpoint envelope"):
        await function(envelope)


def test_temporal_header_deadline_is_an_absolute_timezone_independent_instant() -> None:
    deadline = datetime(2026, 8, 25, 15, 30, tzinfo=timezone(timedelta(hours=3)))
    stream_token = request_stream_id.set("stream-header")
    priority_token = request_priority.set(7)
    deadline_token = request_deadline.set(deadline)
    try:
        with sampling_scope(True):
            carrier = _current_carrier(None)
    finally:
        request_deadline.reset(deadline_token)
        request_priority.reset(priority_token)
        request_stream_id.reset(stream_token)

    assert carrier[TEMPORAL_HEADER_STREAM_ID] == "stream-header"
    assert carrier[TEMPORAL_HEADER_PRIORITY] == "7"
    assert carrier[TEMPORAL_HEADER_DEADLINE_UNIX_NANO] == str(
        int(datetime(2026, 8, 25, 12, 30, tzinfo=timezone.utc).timestamp() * 1e9)
    )


@pytest.mark.asyncio
async def test_temporal_activity_interceptor_extracts_native_headers() -> None:
    baggage: ContextVar[str] = ContextVar("temporal_test_baggage", default="")

    class _Tracing(Tracing):
        def tracer(self, name):  # type: ignore[no-untyped-def]
            del name
            return None

        @contextmanager
        def extract(self, carrier):  # type: ignore[no-untyped-def]
            token = baggage.set(carrier.get("baggage", ""))
            try:
                yield True
            finally:
                baggage.reset(token)

    class _Next:
        async def execute_activity(self, input):  # type: ignore[no-untyped-def]
            del input
            assert request_stream_id.get() == "activity-stream"
            assert request_priority.get() == 9
            assert request_deadline.get() == datetime(
                2026, 8, 25, 12, 30, tzinfo=timezone.utc
            )
            assert sampling_enabled()
            assert baggage.get() == "tenant=example"
            return "done"

    carrier = {
        "traceparent": (
            "00-0102030405060708090a0b0c0d0e0f10-0102030405060708-01"
        ),
        "baggage": "tenant=example",
        TEMPORAL_HEADER_STREAM_ID: "activity-stream",
        TEMPORAL_HEADER_PRIORITY: "9",
        TEMPORAL_HEADER_DEADLINE_UNIX_NANO: str(
            int(datetime(2026, 8, 25, 12, 30, tzinfo=timezone.utc).timestamp() * 1e9)
        ),
    }
    interceptor = _ActivityInbound(_Next(), _Tracing())  # type: ignore[arg-type]
    result = await interceptor.execute_activity(
        ExecuteActivityInput(
            fn=lambda: None,
            args=[],
            executor=None,
            headers=_encode_carrier(carrier),
        )
    )
    assert result == "done"
    assert request_stream_id.get() is None
    assert request_priority.get() is None
    assert request_deadline.get() is None


def test_remote_endpoint_activity_identity_uses_shared_connector_and_endpoint() -> None:
    environment = _Environment()
    environment.config.endpoint.temporal_execution_type = TemporalExecutionType.ACTIVITY
    connector = Connector(7, environment)  # type: ignore[arg-type]

    connector.register_endpoint_submission(11)

    assert connector._endpoints[11].activity_type == (
        "temporal_main.endpoint.durable_job.v1"
    )
    assert connector._endpoints[11].handler is None
    snapshot = connector._workflow_endpoint_snapshot()
    assert len(snapshot) == 1
    assert snapshot[0].endpoint_id == 11
    assert snapshot[0].activity_type == "temporal_main.endpoint.durable_job.v1"
    assert snapshot[0].task_queue == "automation"
    assert connector._endpoints[11].handler is None


@pytest.mark.asyncio
async def test_workflow_ownership_awaits_decoded_memo() -> None:
    class _Description:
        id = "workflow-1"
        workflow_type = "servicelib.test"

        async def memo(self) -> dict[str, str]:
            return {
                "servicelib.managedBy": "servicelib",
                "servicelib.owner": "owner-1",
                "servicelib.callId": "message-1",
            }

    class _Handle:
        async def describe(self) -> _Description:
            return _Description()

    await _validate_workflow_ownership(
        _Handle(), "servicelib.test", "owner-1", "message-1"
    )


@pytest.mark.parametrize('pool_type', [_WorkflowTaskPool, _WorkflowPriorityTaskPool])
async def test_workflow_pool_concurrent_stop_survives_waiter_cancellation(pool_type):
    def reporter(error):
        raise RuntimeError('reporter failed')
    pool = pool_type('drain', 0, reporter, now=_fixed_workflow_time)
    await pool.start(Context())
    gate = asyncio.Event()
    started = asyncio.Event()
    completed = []
    async def callback():
        started.set()
        await gate.wait()
        completed.append(1)
        raise ValueError('callback failed')
    if pool_type is _WorkflowTaskPool:
        await pool.add_task(callback)
    else:
        await pool.add_task(0, callback)
    await started.wait()
    a = asyncio.create_task(pool.stop(Context()))
    b = asyncio.create_task(pool.stop(Context()))
    await asyncio.sleep(0)
    assert not a.done() and not b.done()
    a.cancel()
    with pytest.raises(asyncio.CancelledError):
        await a
    gate.set()
    await asyncio.wait_for(b, 1)
    assert completed == [1]


def test_workflow_config_listener_registration_has_no_initial_replay() -> None:
    from pyservicelib_gorundebug.runtime.environment import ConfigListenerFunctions
    from pyservicelib_gorundebug.runtime.environment.environment import ConfigListenerIdentity

    environment = TemporalWorkflowEnvironment.__new__(TemporalWorkflowEnvironment)
    calls: list[str] = []
    listener = ConfigListenerFunctions(
        lambda cfg: calls.append("verify"), lambda cfg: calls.append("apply")
    )
    environment.register_config_listener(listener)
    environment._register_config_listener(listener, ConfigListenerIdentity("stream", 7, "delay", 1))
    assert calls == []
    assert not hasattr(environment, "_config_listeners")

    async def invalid_verify(cfg):
        return None

    with pytest.raises(TypeError, match="synchronous"):
        environment.register_config_listener(ConfigListenerFunctions(invalid_verify, lambda cfg: None))
