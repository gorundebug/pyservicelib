#  Copyright (c) 2026 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#  Licensed under the MIT License. See LICENSE for details.

"""Temporal transport boundary for symmetric source/sink endpoints.

The Workflows and Activities in this module are infrastructure only. An
Activity activates an already existing graph consumer; it never replaces or
changes the target node's business function.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional, cast

from opentelemetry import trace as otel_trace
from temporalio import activity, workflow
from temporalio.contrib.opentelemetry import OpenTelemetryPlugin
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
)
from temporalio.common import (
    Priority,
    WorkflowIDConflictPolicy,
    WorkflowIDReusePolicy,
)
from temporalio.service import TLSConfig
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from temporalio.worker import Worker

from ...api.models.data_connector_implementation import DataConnectorImplementation
from ...api.models.schedule_missed_run_policy import ScheduleMissedRunPolicy
from ...api.models.schedule_overlap_policy import ScheduleOverlapPolicy as ApiOverlapPolicy
from ...api.models.temporal_execution_type import TemporalExecutionType
from ...runtime.common import ManagedDataConnector, ServiceExecutionEnvironment
from ...runtime.config import EndpointConfig
from ...runtime.context import Context
from ...runtime.durable_context import (
    DurableCallContext,
    DurableCallDiagnostics,
    run_durable_call_activity,
)
from ...runtime.environment.log import Field, Logger, err_field, str_field
from ...runtime.schedule import normalize_temporal_priority
from .context_propagation import TemporalContextPropagationInterceptor
from .submission_options import SubmissionOptions
from .workflow import (
    ENDPOINT_WORKFLOW_TYPE,
    WORKFLOW_SUBMISSION,
    DirectEndpointWorkflowRequest,
    EndpointEncoder,
    EndpointEnvelope,
    EndpointHandler,
    EndpointResult,
    EndpointWorkflowRequest,
    TemporalEndpointWorkflow,
    WorkflowEndpointConfig,
    WorkflowSubmission,
    _direct_workflow_type,
    _endpoint_workflow_id,
    _identity_name,
    _schedule_workflow_id,
    _scheduled_time_nanos,
    execute_direct_endpoint_workflow,
    submit_endpoint_from_workflow,
)


_MEMO_MANAGED_BY = "servicelib.managedBy"
_MEMO_OWNER = "servicelib.owner"
_MEMO_CALL_ID = "servicelib.callId"
_SDK_METRICS_BIND_ADDRESS_ENVIRONMENT = "TEMPORAL_SDK_METRICS_BIND_ADDRESS"
_SDK_RUNTIME_LOCK = threading.Lock()
_SDK_RUNTIME: Runtime | None = None
_SDK_RUNTIME_ADDRESS: str | None = None
_WORKFLOW_LOGGING_LOCK = threading.Lock()
_WORKFLOW_LOGGING_CONFIGURED = False


class _ServiceLibWorkflowLogHandler(logging.Handler):
    """Route the SDK's replay-aware Workflow records through ServiceLib."""

    def __init__(self, logger: Logger) -> None:
        super().__init__(logging.DEBUG)
        self._logger = logger

    def emit(self, record: logging.LogRecord) -> None:
        fields: list[Field] = []
        for values in (
            getattr(record, "temporal_workflow", None),
            getattr(record, "servicelib", None),
        ):
            if isinstance(values, dict):
                fields.extend(
                    str_field(str(key), str(value))
                    for key, value in sorted(values.items())
                )
        message = record.getMessage()
        if record.levelno >= logging.ERROR:
            self._logger.error(message, *fields)
        elif record.levelno >= logging.WARNING:
            self._logger.warn(message, *fields)
        elif record.levelno >= logging.INFO:
            self._logger.info(message, *fields)
        else:
            self._logger.debug(message, *fields)


def _configure_workflow_logging(logger: Logger) -> None:
    """Install one process-side sink for Temporal's Workflow logger."""

    global _WORKFLOW_LOGGING_CONFIGURED
    with _WORKFLOW_LOGGING_LOCK:
        if _WORKFLOW_LOGGING_CONFIGURED:
            return
        base = workflow.logger.base_logger
        base.addHandler(_ServiceLibWorkflowLogHandler(logger))
        base.setLevel(logging.DEBUG)
        base.propagate = False
        workflow.logger.workflow_info_on_message = False
        # The SDK suppresses replay records before entering logging. Running
        # handlers outside the sandbox is its supported integration point for
        # process-owned logging backends.
        workflow.logger.unsafe_disable_sandbox(True)
        _WORKFLOW_LOGGING_CONFIGURED = True


def _endpoint_owner(connector_name: str, endpoint_name: str) -> str:
    return (
        f"{_identity_name(connector_name)}/endpoint/"
        f"{_identity_name(endpoint_name)}/v1"
    )


def _sdk_runtime() -> Runtime | None:
    """Return one process-wide Temporal runtime with official SDK metrics."""

    address = os.environ.get(_SDK_METRICS_BIND_ADDRESS_ENVIRONMENT, "").strip()
    if not address:
        return None
    global _SDK_RUNTIME, _SDK_RUNTIME_ADDRESS
    with _SDK_RUNTIME_LOCK:
        if _SDK_RUNTIME is not None:
            if _SDK_RUNTIME_ADDRESS != address:
                raise RuntimeError(
                    "Temporal SDK metrics already listen on "
                    f"{_SDK_RUNTIME_ADDRESS!r}, cannot also use {address!r}"
                )
            return _SDK_RUNTIME
        _SDK_RUNTIME = Runtime(
            telemetry=TelemetryConfig(
                metrics=PrometheusConfig(
                    bind_address=address,
                    durations_as_seconds=True,
                )
            )
        )
        _SDK_RUNTIME_ADDRESS = address
        return _SDK_RUNTIME


def _opentelemetry_plugins() -> list[OpenTelemetryPlugin]:
    """Enable official Temporal tracing only for its replay-safe provider.

    A service may deliberately run without tracing.  In that case OpenTelemetry
    leaves a proxy provider installed and the Temporal plugin must not be
    registered; logging and SDK/Workflow metrics remain available independently.
    """

    provider = otel_trace.get_tracer_provider()
    if not callable(getattr(provider, "id_generator", None)):
        return []
    return [OpenTelemetryPlugin(add_temporal_spans=True)]


# Private aliases remain temporarily for the existing internal test surface.
_EndpointWorkflowRequest = EndpointWorkflowRequest
_WorkflowEndpointConfig = WorkflowEndpointConfig
_DirectEndpointWorkflowRequest = DirectEndpointWorkflowRequest
_WorkflowSubmission = WorkflowSubmission
_WORKFLOW_SUBMISSION = WORKFLOW_SUBMISSION
_TemporalEndpointWorkflow = TemporalEndpointWorkflow
_submit_endpoint_from_workflow = submit_endpoint_from_workflow


@dataclass(frozen=True, slots=True)
class _EndpointRegistration:
    endpoint_id: int
    activity_type: str
    handler: Optional[EndpointHandler]
    workflow_type: str = ""
    encode_input: EndpointEncoder | None = None
    workflow_class: type[Any] | None = None


@dataclass(slots=True)
class _QueueRegistration:
    activities: list[Callable[..., Awaitable[Any]]]
    workflows: list[type[Any]]
    endpoint_workflow: bool = False
    max_concurrent_activities: int = 0
    max_concurrent_workflow_tasks: int = 0


def _required_string(obj: Any, name: str) -> str:
    value = getattr(obj, name, None)
    if not isinstance(value, str) or not value:
        raise ValueError(f"{type(obj).__name__}.{name} must be a non-empty string")
    return value


def _temporal_cron_expression(expression: str) -> str:
    """Normalize the five-field DSL cron, which Temporal accepts as is.

    Do not add a seconds field: Temporal reads six fields as minute through
    year, and only seven fields begin with seconds.
    """
    return " ".join(expression.split())


def _integer(obj: Any, name: str, default: int = 0) -> int:
    value = getattr(obj, name, None)
    return value if isinstance(value, int) else default


def _resolve_worker_stop_timeout(
    configured_millis: int, service_shutdown_millis: int
) -> int:
    if configured_millis < 0:
        raise ValueError("workerStopTimeout must not be negative")
    if service_shutdown_millis < 0:
        raise ValueError("service shutdownTimeout must not be negative")
    if configured_millis == 0:
        configured_millis = service_shutdown_millis
    if configured_millis > service_shutdown_millis:
        raise ValueError(
            f"workerStopTimeout {configured_millis}ms exceeds service "
            f"shutdownTimeout {service_shutdown_millis}ms"
        )
    return configured_millis


def _bool(obj: Any, name: str, default: bool = False) -> bool:
    value = getattr(obj, name, None)
    return value if isinstance(value, bool) else default


class Connector(ManagedDataConnector):
    """One official Temporal client and its generated Worker registrations."""

    def __init__(self, connector_id: int, environment: ServiceExecutionEnvironment):
        cfg = environment.config.get_data_connector_by_id(connector_id)
        self._id = connector_id
        self._name = cfg.name
        self._environment = environment
        self._endpoints: dict[int, _EndpointRegistration] = {}
        self._client: Optional[Client] = None
        self._workers: list[Worker] = []
        self._worker_tasks: list[asyncio.Task[None]] = []
        self._metrics_enabled = environment.metrics.enabled
        self._activity_events = environment.metrics.scope(
            "temporal_activity", {"connector": self._name}
        ).counter_vec(
            "events_total", "Total number of Temporal Activity lifecycle events"
        )
        self._started = False
        self._request_owner: Context | None = None

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    def _config(self) -> Any:
        return self._environment.config.get_data_connector_by_id(self._id)

    def _durable_diagnostics(
        self, boundary: str, target: str
    ) -> DurableCallDiagnostics:
        def report(event: str, error: BaseException | None) -> None:
            if self._metrics_enabled:
                self._activity_events.with_({
                    "connector": self._name,
                    "boundary": boundary,
                    "target": target,
                    "event": event,
                }).inc()
            if error is None:
                return
            fields = (
                str_field("connector", self._name),
                str_field("boundary", boundary),
                str_field("target", target),
                str_field("event", event),
                err_field(error),
            )
            if event == "late_heartbeat":
                self._environment.log.warn(
                    "Temporal Activity lifecycle misuse", *fields
                )
            else:
                self._environment.log.error("Temporal Activity failed", *fields)

        return report

    def register_endpoint(
        self,
        endpoint_id: int,
        handler: EndpointHandler,
        encode_input: EndpointEncoder,
        workflow_class: type[Any] | None = None,
    ) -> None:
        if self._started:
            raise RuntimeError("cannot register endpoint after Temporal connector start")
        existing = self._endpoints.get(endpoint_id)
        if existing is not None and existing.handler is not None:
            raise ValueError(f"Temporal endpoint {endpoint_id} is already registered")
        cfg = self._environment.config.get_endpoint_config_by_id(endpoint_id)
        if cfg.id_data_connector != self._id:
            raise ValueError(
                f"endpoint {endpoint_id} does not belong to Temporal connector {self._name!r}"
            )
        registration = existing or self._endpoint_registration(endpoint_id)
        self._endpoints[endpoint_id] = replace(
            registration,
            handler=handler,
            encode_input=encode_input,
            workflow_class=workflow_class,
        )

    def register_endpoint_submission(self, endpoint_id: int) -> None:
        """Register only the immutable remote endpoint contract for a sink."""

        if endpoint_id not in self._endpoints:
            self._endpoints[endpoint_id] = self._endpoint_registration(endpoint_id)

    def _endpoint_registration(self, endpoint_id: int) -> _EndpointRegistration:
        cfg = self._environment.config.get_endpoint_config_by_id(endpoint_id)
        if cfg.id_data_connector != self._id:
            raise ValueError(
                f"endpoint {endpoint_id} does not belong to Temporal connector {self._name!r}"
            )
        return _EndpointRegistration(
            endpoint_id=endpoint_id,
            activity_type=(
                f"{_identity_name(self._name)}.endpoint."
                f"{_identity_name(cfg.name)}.v1"
            ),
            handler=None,
            workflow_type=_direct_workflow_type(self._name, cfg.name),
        )

    def _workflow_endpoint_snapshot(self) -> tuple[WorkflowEndpointConfig, ...]:
        result: list[WorkflowEndpointConfig] = []
        for endpoint_id in sorted(self._endpoints):
            registration = self._endpoints[endpoint_id]
            cfg = self._endpoint_config(endpoint_id)
            result.append(
                WorkflowEndpointConfig(
                    endpoint_id=endpoint_id,
                    name=cfg.name,
                    task_queue=_required_string(cfg, "task_queue"),
                    execution_type=cast(
                        TemporalExecutionType, cfg.temporal_execution_type
                    ),
                    activity_type=registration.activity_type,
                    workflow_type=registration.workflow_type,
                    workflow_execution_millis=_integer(
                        cfg, "workflow_execution_timeout"
                    ),
                    activity_start_to_close_millis=_integer(
                        cfg, "activity_start_to_close_timeout"
                    ),
                    activity_heartbeat_millis=_integer(
                        cfg, "activity_heartbeat_timeout"
                    ),
                    maximum_attempts=_integer(cfg, "maximum_attempts"),
                )
            )
        return tuple(result)

    def _runtime_config_snapshot(self) -> dict[str, Any]:
        """Capture the immutable generated config consumed during replay.

        The Workflow never re-reads process environment variables or the
        reloadable process snapshot. Pydantic's JSON mode also guarantees that
        only values supported by Temporal's payload converter cross the
        boundary.
        """

        return cast(
            dict[str, Any],
            self._environment.config.model_dump(
                mode="json",
                by_alias=True,
                serialize_as_any=True,
                exclude={"runtime_config"},
                exclude_none=True,
            ),
        )

    async def start(self, ctx: Context) -> None:
        if self._started:
            return
        _configure_workflow_logging(self._environment.log)
        cfg = self._config()
        _resolve_worker_stop_timeout(
            _integer(cfg, "worker_stop_timeout"),
            self._environment.service_config.shutdown_timeout,
        )
        tls = self._tls_config(cfg)
        context_interceptor = TemporalContextPropagationInterceptor(
            self._environment.tracing
        )
        connect = Client.connect(
            _required_string(cfg, "address"),
            namespace=_required_string(cfg, "namespace"),
            identity=getattr(cfg, "identity", None) or None,
            api_key=getattr(cfg, "api_key", None) or None,
            tls=tls,
            runtime=_sdk_runtime(),
            plugins=(
                _opentelemetry_plugins()
                if self._environment.tracing is not None else []
            ),
            interceptors=[context_interceptor],
        )
        self._client = await (
            asyncio.wait_for(connect, timeout=ctx.time_left)
            if ctx.time_left is not None
            else connect
        )
        # Opening the client and reconciling schedules do not admit inbound
        # work. Worker polling is started separately by ServiceApp admission,
        # after every downstream graph resource is ready.
        self._started = True
        try:
            # Validate registrations before the service reports that its
            # connector phase completed, while still keeping admission closed.
            self._build_queue_registrations()
            for endpoint_id in self._endpoints:
                endpoint_cfg = self._endpoint_config(endpoint_id)
                if _bool(endpoint_cfg, "enabled") and getattr(
                    endpoint_cfg, "schedule", None
                ):
                    await self._ensure_schedule(endpoint_cfg)
        except BaseException:
            self._started = False
            try:
                await self._shutdown_workers()
            except BaseException as shutdown_error:
                self._environment.log.error(
                    "Temporal Worker startup rollback failed",
                    str_field("connector", self._name),
                    err_field(shutdown_error),
                )
            finally:
                self._client = None
            raise

    async def start_admission(self, ctx: Context) -> None:
        """Start polling only after the ordinary runtime graph is ready."""

        if not self._started or self._client is None:
            raise RuntimeError(
                f"Temporal connector {self._name!r} is not started"
            )
        if self._worker_tasks:
            return
        self._request_owner = ctx
        cfg = self._config()
        worker_stop_timeout = _resolve_worker_stop_timeout(
            _integer(cfg, "worker_stop_timeout"),
            self._environment.service_config.shutdown_timeout,
        )
        context_interceptor = TemporalContextPropagationInterceptor(
            self._environment.tracing
        )
        queues = self._build_queue_registrations()
        try:
            for task_queue, registration in queues.items():
                workflows = list(registration.workflows)
                if registration.endpoint_workflow:
                    workflows.append(_TemporalEndpointWorkflow)
                worker = Worker(
                    self._client,
                    task_queue=task_queue,
                    activities=registration.activities,
                    workflows=workflows,
                    max_concurrent_activities=registration.max_concurrent_activities or None,
                    max_concurrent_workflow_tasks=registration.max_concurrent_workflow_tasks or None,
                    graceful_shutdown_timeout=timedelta(
                        milliseconds=worker_stop_timeout
                    ),
                    interceptors=[context_interceptor],
                )
                self._workers.append(worker)
                self._worker_tasks.append(asyncio.create_task(worker.run()))
            await asyncio.sleep(0)
            for task in self._worker_tasks:
                if task.done():
                    task.result()
        except BaseException:
            await self._shutdown_workers()
            raise

    async def stop(self, ctx: Context) -> None:
        del ctx
        if not self._started and not self._workers:
            return
        self._started = False
        try:
            await self._shutdown_workers()
        finally:
            self._client = None
            self._request_owner = None

    async def stop_admission(self, ctx: Context) -> None:
        """Stop Task Queue polling while preserving outbound submissions."""

        del ctx
        await self._shutdown_workers()
        self._request_owner = None

    def request_context(self) -> Context:
        """Inherit the real polling lifecycle owner, never create a new root."""
        if self._request_owner is None or not self._started:
            raise RuntimeError("Temporal inbound admission is not started")
        return self._request_owner.child()

    async def _shutdown_workers(self) -> None:
        shutdown_results = await asyncio.gather(
            *(worker.shutdown() for worker in self._workers),
            return_exceptions=True,
        )
        run_results: list[object] = []
        if self._worker_tasks:
            run_results = list(
                await asyncio.gather(*self._worker_tasks, return_exceptions=True)
            )
        self._workers.clear()
        self._worker_tasks.clear()
        for result in (*shutdown_results, *run_results):
            if isinstance(result, BaseException):
                raise result

    def _build_queue_registrations(self) -> dict[str, _QueueRegistration]:
        queues: dict[str, _QueueRegistration] = {}
        for endpoint_id, endpoint_registration in self._endpoints.items():
            if endpoint_registration.handler is None:
                continue
            cfg = self._endpoint_config(endpoint_id)
            if not _bool(cfg, "enabled"):
                continue
            queue = queues.setdefault(
                _required_string(cfg, "task_queue"), _QueueRegistration([], [])
            )

            if cfg.temporal_execution_type is TemporalExecutionType.ACTIVITY:
                limit = _integer(cfg, "max_concurrent_activities")
                if limit < 1:
                    raise ValueError(
                        f"Temporal Activity endpoint {cfg.name!r} requires maxConcurrentActivities"
                    )
                if queue.max_concurrent_activities not in (0, limit):
                    raise ValueError(
                        f"Temporal Task Queue {cfg.task_queue!r} has conflicting maxConcurrentActivities"
                    )
                queue.max_concurrent_activities = limit
                queue.activities.append(
                    _make_endpoint_activity(
                        endpoint_registration,
                        self._durable_diagnostics("endpoint", str(endpoint_id)),
                    )
                )
                queue.endpoint_workflow = True
            elif cfg.temporal_execution_type is TemporalExecutionType.WORKFLOW:
                limit = _integer(cfg, "max_concurrent_workflow_tasks")
                if limit < 1:
                    raise ValueError(
                        f"Temporal Workflow endpoint {cfg.name!r} requires maxConcurrentWorkflowTasks"
                    )
                if queue.max_concurrent_workflow_tasks not in (0, limit):
                    raise ValueError(
                        f"Temporal Task Queue {cfg.task_queue!r} has conflicting maxConcurrentWorkflowTasks"
                    )
                queue.max_concurrent_workflow_tasks = limit
                workflow_class = endpoint_registration.workflow_class
                if workflow_class is None:
                    raise RuntimeError(
                        f"Temporal Workflow endpoint {cfg.name!r} has no "
                        "generated statically importable Workflow class"
                    )
                queue.workflows.append(workflow_class)
            else:
                raise ValueError(
                    f"Temporal endpoint {cfg.name!r} has unsupported execution type"
                )
        return queues

    async def submit_endpoint(
        self,
        endpoint_id: int,
        envelope: EndpointEnvelope,
        wait_for_result: bool,
    ) -> EndpointResult:
        return await self.submit_endpoint_with_options(
            endpoint_id, envelope, wait_for_result, SubmissionOptions()
        )

    async def submit_endpoint_with_options(
        self,
        endpoint_id: int,
        envelope: EndpointEnvelope,
        wait_for_result: bool,
        options: SubmissionOptions,
    ) -> EndpointResult:
        workflow_submission = _WORKFLOW_SUBMISSION.get()
        if workflow_submission is not None:
            return await submit_endpoint_from_workflow(
                workflow_submission, endpoint_id, envelope, options
            )
        registration = self._endpoints.get(endpoint_id)
        if not self._started:
            raise RuntimeError(f"Temporal connector {self._name!r} is not started")
        client = self._require_client()
        if registration is None:
            raise ValueError(f"Temporal endpoint {endpoint_id} is not registered")
        cfg = self._endpoint_config(endpoint_id)
        if not _bool(cfg, "enabled"):
            raise RuntimeError(f"Temporal endpoint {cfg.name!r} is disabled")
        task_queue = options.resolve(_required_string(cfg, "task_queue"), cfg.temporal_execution_type)
        request = _EndpointWorkflowRequest(
            registration.activity_type,
            _integer(cfg, "activity_start_to_close_timeout"),
            _integer(cfg, "activity_heartbeat_timeout"),
            _integer(cfg, "maximum_attempts"),
            normalize_temporal_priority(envelope.priority),
            envelope,
            options.schedule_to_start_timeout // timedelta(microseconds=1),
        )
        workflow_type = ENDPOINT_WORKFLOW_TYPE
        workflow_input: _EndpointWorkflowRequest | DirectEndpointWorkflowRequest = (
            request
        )
        if cfg.temporal_execution_type is TemporalExecutionType.WORKFLOW:
            workflow_type = registration.workflow_type
            workflow_input = DirectEndpointWorkflowRequest(
                connector_name=self._name,
                envelope=envelope,
                endpoints=self._workflow_endpoint_snapshot(),
                runtime_config=self._runtime_config_snapshot(),
                noop_metrics=not self._environment.metrics.enabled,
                noop_tracing=self._environment.tracing is None,
            )
        workflow_id = _endpoint_workflow_id(
            self._name, cfg.name, envelope.message_id
        )
        owner = _endpoint_owner(self._name, cfg.name)
        handle = await client.start_workflow(
            workflow_type,
            workflow_input,
            id=workflow_id,
            task_queue=task_queue,
            execution_timeout=_optional_timeout(cfg, "workflow_execution_timeout"),
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
            id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            memo=_ownership_memo(owner, envelope.message_id),
            priority=Priority(priority_key=request.priority),
            result_type=EndpointResult,
        )
        await _validate_workflow_ownership(
            handle, workflow_type, owner, envelope.message_id, options.task_queue
        )
        if not wait_for_result:
            return EndpointResult()
        return cast(EndpointResult, await handle.result())

    async def _ensure_schedule(self, cfg: EndpointConfig) -> None:
        client = self._require_client()
        endpoint_id = cfg.id
        registration = self._endpoints[endpoint_id]
        schedule_id = _required_string(cfg, "schedule_id")
        owner = _endpoint_owner(self._name, cfg.name)
        envelope = EndpointEnvelope(
            version=1,
            endpoint_id=endpoint_id,
            message_id="",
            stream_id="",
            priority=0,
            scheduled=True,
            schedule_id=schedule_id,
        )
        request = _EndpointWorkflowRequest(
            registration.activity_type,
            _integer(cfg, "activity_start_to_close_timeout"),
            _integer(cfg, "activity_heartbeat_timeout"),
            _integer(cfg, "maximum_attempts"),
            normalize_temporal_priority(0),
            envelope,
        )
        workflow_type = ENDPOINT_WORKFLOW_TYPE
        workflow_input: _EndpointWorkflowRequest | DirectEndpointWorkflowRequest = (
            request
        )
        if cfg.temporal_execution_type is TemporalExecutionType.WORKFLOW:
            workflow_type = registration.workflow_type
            workflow_input = DirectEndpointWorkflowRequest(
                connector_name=self._name,
                envelope=envelope,
                endpoints=self._workflow_endpoint_snapshot(),
                runtime_config=self._runtime_config_snapshot(),
                noop_metrics=not self._environment.metrics.enabled,
                noop_tracing=self._environment.tracing is None,
            )
        overlap = ScheduleOverlapPolicy.ALLOW_ALL
        if getattr(cfg, "overlap_policy", None) == ApiOverlapPolicy.SKIP:
            overlap = ScheduleOverlapPolicy.SKIP
        catchup = timedelta(seconds=10)
        if getattr(cfg, "missed_run_policy", None) == ScheduleMissedRunPolicy.FIREONCE:
            catchup = timedelta(days=365)
        action = ScheduleActionStartWorkflow(
            workflow_type,
            workflow_input,
            id=_schedule_workflow_id(self._name, cfg.name),
            task_queue=_required_string(cfg, "task_queue"),
            execution_timeout=_optional_timeout(cfg, "workflow_execution_timeout"),
            memo=_ownership_memo(owner, schedule_id),
            priority=Priority(priority_key=request.priority),
        )
        try:
            await client.create_schedule(
                schedule_id,
                Schedule(
                    action,
                    ScheduleSpec(
                        cron_expressions=[_temporal_cron_expression(
                            _required_string(cfg, "schedule")
                        )],
                        time_zone_name=getattr(cfg, "timezone", None) or None,
                    ),
                    SchedulePolicy(overlap=overlap, catchup_window=catchup),
                ),
                memo=_ownership_memo(owner, schedule_id),
            )
        except ScheduleAlreadyRunningError:
            description = await client.get_schedule_handle(schedule_id).describe()
            _validate_memo(await description.memo(), owner, schedule_id)
            existing = description.schedule.action
            if (
                not isinstance(existing, ScheduleActionStartWorkflow)
                or existing.workflow != workflow_type
                or existing.task_queue != _required_string(cfg, "task_queue")
            ):
                raise RuntimeError(
                    f"Temporal schedule {schedule_id!r} ownership collision"
                ) from None

    def _endpoint_config(self, endpoint_id: int) -> EndpointConfig:
        return self._environment.config.get_endpoint_config_by_id(endpoint_id)

    def _require_client(self) -> Client:
        if self._client is None:
            raise RuntimeError(f"Temporal connector {self._name!r} has no client")
        return self._client

    def _tls_config(self, cfg: Any) -> bool | TLSConfig | None:
        enabled = _bool(cfg, "tls_enabled")
        server_name = getattr(cfg, "tls_server_name", None) or None
        ca_file = getattr(cfg, "tls_ca_file", None) or None
        cert_file = getattr(cfg, "tls_cert_file", None) or None
        key_file = getattr(cfg, "tls_key_file", None) or None
        if not any((enabled, server_name, ca_file, cert_file, key_file)):
            return None
        if bool(cert_file) != bool(key_file):
            raise ValueError(
                f"Temporal connector {self._name!r} requires both TLS cert and key"
            )
        return TLSConfig(
            server_root_ca_cert=Path(ca_file).read_bytes() if ca_file else None,
            client_cert=Path(cert_file).read_bytes() if cert_file else None,
            client_private_key=Path(key_file).read_bytes() if key_file else None,
            domain=server_name,
            verification_server_name=server_name,
        )


def workflow_time_nanos() -> int:
    """Return Activity wall time; kept separate for deterministic unit tests."""
    from datetime import datetime

    return int(datetime.now(timezone.utc).timestamp() * 1_000_000_000)


def _make_endpoint_activity(
    registration: _EndpointRegistration,
    diagnostics: DurableCallDiagnostics | None = None,
) -> Callable[[EndpointEnvelope], Awaitable[EndpointResult]]:
    async def invoke_endpoint(envelope: EndpointEnvelope) -> EndpointResult:
        if (
            envelope.version != 1
            or not envelope.message_id
        ):
            raise ValueError(
                f"invalid Temporal endpoint envelope for "
                f"{registration.endpoint_id}"
            )
        handler = registration.handler
        if handler is None:
            raise RuntimeError(
                f"Temporal endpoint {registration.endpoint_id} has no local Activity handler"
            )
        # Activity type (connector/endpoint names) selected this registration.
        # Endpoint numbers are local to each generated service, not wire IDs.
        fired = replace(
            envelope,
            endpoint_id=registration.endpoint_id,
            fired_at_unix_nano=workflow_time_nanos(),
        )
        durable = DurableCallContext(
            fired.message_id,
            heartbeat=activity.heartbeat,
            diagnostics=diagnostics,
        )
        return await run_durable_call_activity(durable, lambda: handler(fired))

    return activity.defn(name=registration.activity_type)(invoke_endpoint)


def _optional_timeout(obj: Any, name: str) -> Optional[timedelta]:
    milliseconds = _integer(obj, name)
    return timedelta(milliseconds=milliseconds) if milliseconds > 0 else None


def _ownership_memo(owner: str, call_id: str) -> dict[str, str]:
    return {
        _MEMO_MANAGED_BY: "servicelib",
        _MEMO_OWNER: owner,
        _MEMO_CALL_ID: call_id,
    }


def _validate_memo(memo: Any, expected_owner: str, expected_call_id: str) -> None:
    expected = _ownership_memo(expected_owner, expected_call_id)
    for key, value in expected.items():
        if memo.get(key) != value:
            raise RuntimeError(
                f"Temporal ownership collision: memo {key}={memo.get(key)!r}, "
                f"expected {value!r}"
            )


async def _validate_workflow_ownership(
    handle: Any,
    expected_type: str,
    expected_owner: str,
    expected_call_id: str,
    expected_queue: str = "",
) -> None:
    description = await handle.describe()
    if description.workflow_type != expected_type:
        raise RuntimeError(
            f"Temporal workflow {description.id!r} ownership collision: "
            f"workflow type {description.workflow_type!r}, expected {expected_type!r}"
        )
    _validate_memo(await description.memo(), expected_owner, expected_call_id)
    if expected_queue and description.task_queue != expected_queue:
        raise RuntimeError("Temporal workflow task queue collision")


def make_connector(
    connector_id: int,
    environment: ServiceExecutionEnvironment,
) -> Connector:
    cfg = environment.config.get_data_connector_by_id(connector_id)
    implementation = cfg.implementation
    if implementation not in (
        DataConnectorImplementation.TemporalPython,
        DataConnectorImplementation.TemporalPython.value,
    ):
        raise ValueError(
            f"data connector id={connector_id} is not a temporal/python connector"
        )
    existing = environment.get_managed_data_connector(connector_id)
    if existing is not None:
        if not isinstance(existing, Connector):
            raise TypeError(
                f"managed connector id={connector_id} is not a Python Temporal connector"
            )
        return existing
    connector = Connector(connector_id, environment)
    environment.add_managed_data_connector(connector)
    return connector
