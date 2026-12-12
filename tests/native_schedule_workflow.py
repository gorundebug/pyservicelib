"""Explicit lightweight native Workflow/replay check; no server auto-download.

Run: python -m tests.native_schedule_workflow --address 127.0.0.1:PORT
Use an isolated dev-server. The caller owns its startup and teardown.
"""
import argparse
import asyncio
from datetime import timedelta
import uuid

from temporalio import workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy
from temporalio.worker import Replayer, Worker

from pyservicelib_gorundebug.api.models.call_semantics import CallSemantics
from pyservicelib_gorundebug.api.models.data_connector_type import DataConnectorType
from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
from pyservicelib_gorundebug.datasource.temporal.workflow import (
    EndpointEnvelope, execute_scheduled_workflow_graph_endpoint,
)
from pyservicelib_gorundebug.datasource.temporal.workflow_context import workflow_graph_context
from pyservicelib_gorundebug.datasource.temporal.workflow_environment import TemporalWorkflowEnvironment
from pyservicelib_gorundebug.operators.input import InputStream
from pyservicelib_gorundebug.operators.map import MapStream
from pyservicelib_gorundebug.operators.functions import MapHandler
from pyservicelib_gorundebug.runtime.config import (
    InputStreamConfig, LinkConfig, MapStreamConfig, PoolConfig, ProjectSettings,
    ServiceAppConfig, ServiceConfig, StreamConfig,
)
from pyservicelib_gorundebug.runtime.config.config import DataConnectorConfig, EndpointConfig
from pyservicelib_gorundebug.runtime.serde import IntSerde, StreamSerde


def graph_config():
    service = ServiceConfig(
        id=1, name="NativeSchedule", programmingLanguage=3, modulePath="native_schedule",
        defaultCallSemantics=CallSemantics.FunctionCall, httpHost="", httpPort=0,
        statusHandler="", metricsHandler="", startupHandler="", readinessHandler="",
        livenessHandler="", kubernetesWorkloadType="Deployment", grpcHost="",
        grpcPort=8080, defaultGrpcTimeout=1000, color="#457b9d", shutdownTimeout=1000,
        environment="debug",
    )
    source = StreamConfig(id=1, name="schedule", type=TransformationType.Input,
        idService=1, idSource=0, idEndpoint=11, valueType="int", xPos=0, yPos=0,
        properties={"requestBudgetMs": 1000})
    output = StreamConfig(id=2, name="work", type=TransformationType.Map,
        idService=1, idSource=1, valueType="int", xPos=0, yPos=0)
    config = ServiceAppConfig(
        settings=ProjectSettings(name="native-schedule"), services=[service],
        streams=[source, output], links=[LinkConfig(var_from=1, to=2,
            callSemantics=CallSemantics.TaskPool, poolName="schedule")],
        types=[], dataConnectors=[DataConnectorConfig(id=10, name="clock", type=DataConnectorType.Temporal,
            implementation="temporal/python")],
        endpoints=[EndpointConfig(id=11, name="tick", functionName="Tick",
            idDataConnector=10, enabled=True, temporalExecutionType="Workflow",
            taskQueue="native", maxConcurrentWorkflowTasks=1)],
        pools=[PoolConfig(name="schedule", executorsCount=1)], log_level="ERROR",
    )
    return config, source, output


@workflow.defn(name="SDKNativeScheduleContext")
class NativeSchedule:
    @workflow.run
    async def run(self, mode: str) -> dict:
        events = []
        config, source, output = graph_config()
        env = TemporalWorkflowEnvironment(config, 1, noop_metrics=True, noop_tracing=True)
        env._serdes["int"] = StreamSerde(IntSerde("int"))
        stream = InputStream[int, int, str](InputStreamConfig(source), env)

        async def process(_stream, value, out):
            events.append("process-start")
            await workflow.sleep(timedelta(milliseconds=10))
            events.append("process-end")
            await out.out(value)

        mapped = MapStream[int, int](MapStreamConfig(output), stream, MapHandler(process))
        stream.set_source(mapped)

        class Handler:
            async def begin_request(self, ctx, sc):
                assert sc.stream is stream and sc.stream.config.properties["requestBudgetMs"] == 1000
                assert sc.stream.environment.log is env.log
                events.append("begin")
                return ctx.bounded(timedelta(seconds=0 if mode == "deadline" else 2)), 42

            async def consume_message(self, ctx, sc, state, trigger):
                assert state == 42 and trigger.schedule_id == "native"
                events.append("consume")
                await sc.collect(7)

            async def end_request(self, ctx, sc, error, state):
                assert state == 42 and sc.stream is stream
                assert isinstance(error, TimeoutError) if mode == "deadline" else error is None
                events.append("end")
                await sc.collect(99)  # Cleanup cannot reopen graph submission.

        clock = int(workflow.now().timestamp() * 1_000_000_000)
        envelope = EndpointEnvelope(
            version=1,
            endpoint_id=11,
            message_id="native",
            stream_id="native",
            priority=0,
            scheduled=mode != "continuation",
            schedule_id="native",
            scheduled_at_unix_nano=clock,
            fired_at_unix_nano=clock,
            payload=bytes(stream.serde.serialize(22)),
        )
        context = workflow_graph_context(clock + 5_000_000_000)
        try:
            reply = await execute_scheduled_workflow_graph_endpoint(
                ctx=context, environment=env, stream=stream, envelope=envelope, handler=Handler())
        except TimeoutError:
            if mode != "deadline":
                raise
            assert events == ["begin", "end"]
            return {"error": "deadline", "events": events}
        assert mode != "deadline"
        assert events == (["begin", "consume", "process-start", "process-end", "end"]
            if mode == "scheduled" else ["begin", "process-start", "process-end", "end"])
        assert not env._started and not env._tasks and not context.cancelled
        return {"value": stream.serde.deserialize(reply.payload), "events": events}


async def check(address):
    client = await Client.connect(address)
    queue = "sdk-native-schedule-" + uuid.uuid4().hex
    async with Worker(client, task_queue=queue, workflows=[NativeSchedule]):
        for mode in ("scheduled", "continuation", "deadline"):
            handle = await client.start_workflow(NativeSchedule.run, mode,
                id=queue + "-" + mode, task_queue=queue,
                execution_timeout=timedelta(seconds=15),
                retry_policy=RetryPolicy(maximum_attempts=1))
            result = await handle.result()
            if mode == "deadline":
                assert result["error"] == "deadline"
            else:
                assert result["value"] == (7 if mode == "scheduled" else 22)
            history = await handle.fetch_history()
            await Replayer(workflows=[NativeSchedule]).replay_workflow(history)
            print(f"Native Workflow and replay passed: {mode}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--address", required=True)
    arguments = parser.parse_args()
    asyncio.run(asyncio.wait_for(check(arguments.address), timeout=60))
