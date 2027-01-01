import asyncio
from dataclasses import dataclass, field

import pytest

from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
from pyservicelib_gorundebug.operators.callgroup import CallGroupStream, make_group_call, make_ordered_group_call
from pyservicelib_gorundebug.operators.substream import SubStream
from pyservicelib_gorundebug.runtime.call_group import CallGroupStopped, CallNotFinished, CallNotStarted, CallResult
from pyservicelib_gorundebug.runtime.common import SubStreamCollectorFunc
from pyservicelib_gorundebug.runtime.config import CallGroupStreamConfig, StreamConfig, SubStreamConfig
from pyservicelib_gorundebug.runtime.context.request import request_cancelled, request_deadline

from .test_substream import LocalEnvironment, make_substream, echo


@dataclass
class Results:
    first: CallResult[int] = field(default_factory=CallResult)
    second: CallResult[int] = field(default_factory=CallResult)


async def passthrough(value):
    return value


async def fixture(mode, timeout, second_body, request=passthrough, stop_early=False, ordered=False):
    environment = LocalEnvironment()
    first, _ = make_substream(environment, echo)
    second, _ = make_substream(environment, second_body)
    cfg = environment.config.config
    entry = StreamConfig(id=5, name="Input", type=TransformationType.SubStream, idService=1,
                         idSource=6, valueType="int", xPos=0, yPos=0)
    group = StreamConfig(id=6, name="Group", type=TransformationType.CallGroup, idService=1,
                         idSource=5, valueType="int", xPos=0, yPos=0,
                         callMode=mode, timeout=timeout, stopEarly=stop_early)
    cfg.streams.extend([entry, group])
    cfg.init_runtime_config()
    root = SubStream(SubStreamConfig(entry), environment)
    outcomes = {}

    class Function:
        def done(self, value, results):
            assert results.first.ok() or results.second.ok()
            return results.first.ok()

        async def results(self, value, results, out):
            assert request_deadline.get() is None
            assert request_cancelled.get() is None
            outcomes[value] = results
            await out.out(value)

    operator = CallGroupStream(CallGroupStreamConfig(group), root, Function(), Results,
        make_group_call(first, passthrough, lambda r: r.first),
        (make_ordered_group_call if ordered else make_group_call)(second, request, lambda r: r.second))
    root.set_source(operator)

    async def invoke(value):
        async def collect(result):
            assert result == value
            return True
        await root.consume(value, SubStreamCollectorFunc(collect))
        return outcomes[value]
    return environment, operator, invoke


@pytest.mark.asyncio
async def test_ordered_call_reads_earlier_results_and_registers_edges():
    async def request(value, done):
        assert isinstance(done.second.err, CallNotFinished)
        return value + done.first.value
    env, _, invoke = await fixture("Sequential", 1000, echo, request, ordered=True)
    result = await invoke(5)
    assert result.first.ok() and result.first.value == 5
    assert result.second.ok() and result.second.value == 10
    env._finish_substream_calls()
    from pyservicelib_gorundebug.runtime.graph import runtime_to_stream_app
    exported = runtime_to_stream_app(env)
    assert next(stream for stream in exported.streams if stream.id == 6).id_calls == [1, 3]


@pytest.mark.asyncio
async def test_parallel_keeps_concurrent_message_outcomes_separate():
    async def body(_, value, out):
        await asyncio.sleep(0)
        await out.out(value * 2)
        await out.out(-1)
    _, _, invoke = await fixture("Parallel", 1000, body)
    for value, result in enumerate(await asyncio.gather(*(invoke(n) for n in range(20)))):
        assert result.first.ok() and result.first.value == value
        assert result.second.ok() and result.second.value == 2 * value


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_early", [False, True])
async def test_context_end_during_request_marks_call_not_started(stop_early):
    async def request(value):
        await request_cancelled.get().wait()
        return value
    async def never(*args):
        pytest.fail("SubStream must not start after cancellation")
    _, _, invoke = await fixture("Parallel", 30, never, request, stop_early=stop_early)
    result = await invoke(10)
    assert result.first.ok()
    assert isinstance(result.second.err, CallNotStarted)
    assert isinstance(result.second.err.__cause__, CallGroupStopped if stop_early else TimeoutError)
