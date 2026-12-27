"""Transactions on a store that behaves differently from PostgreSQL."""
import asyncio
from contextvars import copy_context
from datetime import datetime, timedelta, timezone

import pytest

from pyservicelib_gorundebug.dataquery import make_endpoint_consumer, make_statement_consumer, make_transaction_endpoint
from pyservicelib_gorundebug.runtime.context.request import InContext, request_cancelled, request_deadline
from pyservicelib_gorundebug.runtime.transaction import (
    TransactionAborted, TransactionClosed, TransactionCollectorFunc, TransactionCommitFailed, TransactionConflict,
    TransactionNotStarted, TransactionOutcomeUnknown, TransactionRequired,
)

from .test_substream import make_substream
from .transaction_bench import (
    COMMIT, CONTINUE, ROLLBACK, BenchEnvironment, Endpoint, QueryHandler, Sink, decide, make_transaction,
)

pytestmark = pytest.mark.asyncio


class Failure(Exception):
    pass


class Native:
    def __init__(self, store):
        self.store, self.work, self.aborted = store, [], False
        self.operation_timeout = store.operation_timeout

    async def commit(self):
        await asyncio.sleep(0)
        self.store.log.append("commit")
        if self.store.commit_error is not None:
            raise self.store.commit_error
        self.store.written.extend(self.work)
        self.store.open -= 1

    async def rollback(self):
        self.store.log.append("rollback")
        self.store.open -= 1

    async def operation_error(self, error):
        return error, not self.store.failed_operation_aborts

    def abort(self):
        self.aborted = True


class Store:
    def __init__(self):
        self.written, self.log, self.open, self.begun = [], [], 0, []
        self.commit_error, self.begin_error = None, None
        self.failed_operation_aborts, self.operation_timeout = False, 0
        self.running = 0
        self.identity = object()

    async def begin(self, options):
        if self.begin_error is not None:
            raise self.begin_error
        self.begun.append(dict(options))
        self.open += 1
        return Native(self)

    def check_join(self, outer, inner):
        if inner["level"] == "Serializable" and outer["level"] != "Serializable":
            raise ValueError("stricter")

    def bind(self, stream, handler):
        make_transaction_endpoint(
            stream, self, lambda cfg: {"level": cfg.isolation_level, "read_only": cfg.read_only}, handler)

    def _run(self, action):
        async def run(native, sc, state, value):
            assert self.running == 0, "operations share one connection"
            self.running += 1
            try:
                await asyncio.sleep(0)
                if action is not None:
                    await action(value)
                native.work.append(value)
                await sc.collect(value)
            finally:
                self.running -= 1
        return run

    def statement(self, name="Write", action=None, then=None, handler=None):
        sink = Sink(name, then)
        make_statement_consumer(sink, handler or QueryHandler(), self._run(action))
        return sink

    def query(self):
        sink = Sink("Query")

        async def alone(sc, state, value):
            self.written.append(value)

        make_endpoint_consumer(sink, QueryHandler(), alone, store=self.identity, execute_native=self._run(None))
        return sink


async def fail(_):
    raise Failure("no")


@pytest.mark.parametrize("decision,written,outcome", [(COMMIT, [1, 2], "committed"), (ROLLBACK, [], "rolled_back")])
async def test_decision_is_executed_before_the_call_returns(decision, written, outcome):
    store = Store()
    write = store.statement()

    async def body(value, out):
        await write.consumer.consume(1)
        await write.consumer.consume(2)
        await out.out(value)

    async def collect(value):
        assert store.log == [], "the collector only decides"
        return decision

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    await tx.consume(7, TransactionCollectorFunc(collect))
    assert (store.written, store.open, write.errors) == (written, 0, [])
    assert endpoint.ended == [(outcome, None)]


@pytest.mark.parametrize("aborts", [False, True])
async def test_a_failed_operation_leaves_through_the_error_output(aborts):
    store = Store()
    store.failed_operation_aborts = aborts
    good, bad = store.statement(), store.statement("Bad", fail)

    async def body(value, out):
        await good.consumer.consume(1)
        await bad.consumer.consume(2)
        assert isinstance(bad.errors[0], Failure)
        await out.out(value)

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    collector, _ = decide(COMMIT)
    if aborts:
        with pytest.raises(TransactionAborted, match="Transaction 'Save': transaction aborted: no") as caught:
            await tx.consume(7, collector)
        assert isinstance(caught.value.__cause__, Failure)
        assert (store.written, endpoint.ended) == ([], [("failed", TransactionAborted)])
    else:
        await tx.consume(7, collector)
        assert store.written == [1]
    assert store.open == 0


async def test_the_next_operation_runs_inside_the_emission():
    store = Store()
    second = store.statement("Second")
    first = store.statement("First", then=lambda value: second.consumer.consume(value + 1))

    async def body(value, out):
        await first.consumer.consume(1)
        await out.out(value)

    tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    await asyncio.wait_for(tx.consume(0, decide(COMMIT)[0]), 5)
    assert store.written == [1, 2]


@pytest.mark.parametrize("decision", [COMMIT, ROLLBACK, CONTINUE])
@pytest.mark.parametrize("ending", ["deadline", "cancelled"])
async def test_decision_after_the_request_has_ended(decision, ending):
    store = Store()
    write = store.statement()
    signal = asyncio.Event()

    def begin(value, options):
        if ending == "deadline":
            request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=30))

    async def body(value, out):
        await write.consumer.consume(1)
        if ending == "cancelled":
            signal.set()
        await asyncio.sleep(0.05)
        late = store.statement("Late")
        await late.consumer.consume(2)
        assert ("deadline exceeded" if ending == "deadline" else "request cancelled") in str(late.errors[0])
        await out.out(value)

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind, Endpoint(begin))
    token = request_cancelled.set(signal)
    try:
        collector, seen = decide(decision)
        if decision is CONTINUE:
            with pytest.raises(TimeoutError if ending == "deadline" else asyncio.CancelledError):
                await tx.consume(7, collector)
        else:
            await tx.consume(7, collector)
    finally:
        request_cancelled.reset(token)
    assert seen == [7]
    assert store.written == ([1] if decision is COMMIT else [])
    assert request_deadline.get() is None, "a deadline of begin_request must end with the call"
    assert store.open == 0


@pytest.mark.parametrize("ending", ["deadline", "cancelled"])
async def test_no_result_rolls_back_when_the_request_ends(ending):
    store = Store()

    async def body(value, out):
        pass

    signal = asyncio.Event()
    tokens = [(request_cancelled, request_cancelled.set(signal))]
    if ending == "deadline":
        tokens.append((request_deadline, request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=30))))
    else:
        asyncio.get_running_loop().call_later(0.03, signal.set)
    try:
        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
        with pytest.raises(TimeoutError if ending == "deadline" else asyncio.CancelledError):
            await asyncio.wait_for(tx.consume(7, decide(COMMIT)[0]), 5)
    finally:
        for variable, token in tokens:
            variable.reset(token)
    assert (store.log, store.open, endpoint.ended[0][0]) == (["rollback"], 0, "rolled_back")


async def test_an_operation_is_interrupted_by_its_timeout():
    store = Store()
    store.operation_timeout, store.failed_operation_aborts = 0.02, True
    slow = store.statement("Slow", lambda _: asyncio.sleep(10))

    async def body(value, out):
        await slow.consumer.consume(1)
        await out.out(value)

    tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    with pytest.raises(TransactionAborted) as caught:
        await asyncio.wait_for(tx.consume(7, decide(COMMIT)[0]), 5)
    assert isinstance(caught.value.__cause__, TimeoutError)


async def test_parallel_branches_are_queued_and_awaited():
    store = Store()
    write = store.statement()
    tasks = []

    async def body(value, out):
        async def branch(number):
            await write.consumer.consume(number)
            await out.out(number)
        tasks.extend(asyncio.create_task(branch(number)) for number in range(8))

    tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    collector, seen = decide(*[CONTINUE] * 7, COMMIT)
    await asyncio.wait_for(tx.consume(0, collector), 5)
    await asyncio.gather(*tasks)
    assert sorted(store.written) == sorted(seen) == list(range(8))


async def test_late_operations_are_refused():
    store = Store()
    write, query = store.statement(), store.query()
    release, tasks = asyncio.Event(), []

    async def body(value, out):
        async def late():
            await release.wait()
            await write.consumer.consume(1)
            await query.consumer.consume(2)
            await out.out(99)
        tasks.append(asyncio.create_task(late()))
        await out.out(value)

    tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    collector, seen = decide(COMMIT)
    await tx.consume(7, collector)
    release.set()
    await tasks[0]
    assert [type(error) for error in write.errors + query.errors] == [TransactionClosed, TransactionClosed]
    assert (store.written, seen) == ([], [7])


async def test_statement_follows_the_invocation():
    store, env = Store(), BenchEnvironment()
    write, query = store.statement("Insert"), store.query()

    async def nested(_, value, out):
        await write.consumer.consume(value)
        await out.out(value)

    entry, _ = make_substream(env, nested)

    async def ready(value):
        return True

    from pyservicelib_gorundebug.runtime.common import SubStreamCollectorFunc

    async def body(value, out):
        await entry.consume(1, SubStreamCollectorFunc(ready))
        await query.consumer.consume(2)
        await out.out(value)

    tx, _ = make_transaction(env, "Save", body, store.bind)
    await tx.consume(7, decide(ROLLBACK)[0])
    assert store.written == []
    await tx.consume(7, decide(COMMIT)[0])
    assert store.written == [1, 2]
    await entry.consume(1, SubStreamCollectorFunc(ready))
    assert isinstance(write.errors[0], TransactionRequired) and "'Insert'" in str(write.errors[0])
    await query.consumer.consume(3)
    assert store.written == [1, 2, 3]


@pytest.mark.parametrize("inner_decision,outer_error", [(COMMIT, None), (ROLLBACK, TransactionAborted)])
async def test_a_nested_call_joins(inner_decision, outer_error):
    store, env = Store(), BenchEnvironment()
    write = store.statement()

    async def inner_body(value, out):
        await write.consumer.consume(2)
        await out.out(value)

    inner, inner_endpoint = make_transaction(env, "Inner", inner_body, store.bind)

    async def body(value, out):
        await write.consumer.consume(1)
        await inner.consume(value, decide(inner_decision)[0])
        assert store.log == []
        await write.consumer.consume(3)
        await out.out(value)

    outer, _ = make_transaction(env, "Outer", body, store.bind)
    if outer_error is None:
        await outer.consume(7, decide(COMMIT)[0])
    else:
        with pytest.raises(outer_error, match="'Inner' was rolled back"):
            await outer.consume(7, decide(COMMIT)[0])
    assert inner_endpoint.ended == [("joined" if inner_decision is COMMIT else "rolled_back", None)]
    assert store.written == ([1, 2, 3] if outer_error is None else [])
    assert len(store.begun) == 1


async def test_nested_isolation_and_another_store():
    store, other, env = Store(), Store(), BenchEnvironment()
    write, other_write = store.statement(), other.statement()

    async def inner_body(value, out):
        await other_write.consumer.consume(1)
        await out.out(value)

    strict, _ = make_transaction(env, "Strict", inner_body, store.bind, isolationLevel="Serializable")
    separate, _ = make_transaction(env, "Separate", inner_body, other.bind)
    refused = []

    async def body(value, out):
        try:
            await strict.consume(value, decide(COMMIT)[0])
        except TransactionNotStarted as error:
            refused.append(error)
        await separate.consume(value, decide(COMMIT)[0])
        assert other.written == [1]
        await write.consumer.consume(2)
        await out.out(value)

    outer, _ = make_transaction(env, "Outer", body, store.bind)
    await outer.consume(7, decide(ROLLBACK)[0])
    assert "stricter" in str(refused[0])
    assert (store.written, other.written, store.open, other.open) == ([], [1], 0, 0)


@pytest.mark.parametrize("raised,expected,outcome", [
    (TransactionConflict(), TransactionConflict, "failed"),
    (TransactionCommitFailed(), TransactionCommitFailed, "failed"),
    (TransactionOutcomeUnknown(), TransactionOutcomeUnknown, "unknown"),
    (Failure("link"), TransactionOutcomeUnknown, "unknown"),
])
async def test_commit_errors(raised, expected, outcome):
    store = Store()
    store.commit_error = raised

    async def body(value, out):
        await out.out(value)

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    with pytest.raises(expected, match="'Save'") as caught:
        await tx.consume(7, decide(COMMIT)[0])
    if isinstance(raised, Failure):
        assert caught.value.__cause__ is raised
    assert endpoint.ended == [(outcome, expected)]


async def test_cancelling_the_task_during_the_commit_is_an_unknown_outcome():
    store = Store()
    started = asyncio.Event()

    async def body(value, out):
        await out.out(value)

    async def commit(self):
        started.set()
        await asyncio.sleep(10)

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    original, Native.commit = Native.commit, commit
    try:
        task = asyncio.create_task(tx.consume(7, decide(COMMIT)[0]))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
    finally:
        Native.commit = original
    assert isinstance(caught.value.__cause__, TransactionOutcomeUnknown)
    assert endpoint.ended == [("unknown", asyncio.CancelledError)]


@pytest.mark.parametrize("reason", ["refused", "store", "disabled", "busy"])
async def test_not_started(reason):
    store = Store()

    def begin(value, options):
        if reason == "refused":
            raise Failure("refused")

    async def body(value, out):
        raise AssertionError("must not run")

    store.begin_error = Failure("no connection") if reason == "store" else None
    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind, Endpoint(begin))
    if reason == "disabled":
        tx.environment.config.get_endpoint_config_by_id(tx.endpoint_id).enabled = False
    if reason == "busy":
        async def begin_forever(options):
            await asyncio.sleep(10)
        store.begin = begin_forever
        token = request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=20))
    with pytest.raises(TransactionNotStarted):
        await asyncio.wait_for(tx.consume(7, decide(COMMIT)[0]), 5)
    if reason == "busy":
        request_deadline.reset(token)
    assert store.open == 0
    assert len(endpoint.ended) == (1 if reason in ("store", "busy") else 0)


@pytest.mark.parametrize("where", ["body", "behind a statement", "collector"])
async def test_an_exception_rolls_back_and_continues(where):
    store = Store()
    ended = []

    class Handler(QueryHandler):
        async def end_request(self, sc, error, state):
            ended.append(error)
            await super().end_request(sc, error, state)

    write = store.statement(then=fail if where == "behind a statement" else None, handler=Handler())

    async def body(value, out):
        await write.consumer.consume(1)
        if where == "body":
            raise Failure("no")
        await out.out(value)

    async def collect(value):
        raise Failure("no")

    tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    with pytest.raises(Failure):
        await tx.consume(7, TransactionCollectorFunc(collect))
    assert (store.written, store.open, endpoint.ended) == ([], 0, [("rolled_back", Failure)])
    assert write.errors == [], "the graph behind an operation did not fail the operation"
    assert len(ended) == 1


async def test_an_operation_cannot_wait_for_its_own_connection():
    store = Store()
    other = store.statement("Other")
    write = store.statement("Write", other_action := (lambda value: other.consumer.consume(value)))
    assert other_action is not None

    async def body(value, out):
        await write.consumer.consume(1)
        await out.out(value)

    tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
    await asyncio.wait_for(tx.consume(7, decide(ROLLBACK)[0]), 5)
    assert "before it has finished" in str(other.errors[0])


async def test_no_task_is_started():
    store = Store()
    write = store.statement()
    seen = []

    async def body(value, out):
        await write.consumer.consume(1)
        seen.append(asyncio.all_tasks())
        asyncio.get_running_loop().call_later(0.02, lambda: seen.append(asyncio.all_tasks()))
        # No decision yet: the call waits for the end of the request.

    signal = asyncio.Event()
    tokens = request_cancelled.set(signal), request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=60))
    before = asyncio.all_tasks()
    try:
        tx, _ = make_transaction(BenchEnvironment(), "Save", body, store.bind)
        with pytest.raises(TimeoutError):
            await tx.consume(7, decide(COMMIT)[0])
    finally:
        request_cancelled.reset(tokens[0])
        request_deadline.reset(tokens[1])
    assert seen == [before, before]


async def test_a_workflow_cannot_open_one():
    class Workflow(BenchEnvironment):
        is_durable_workflow = True

    store = Store()

    async def body(value, out):
        raise AssertionError("must not run")

    tx, _ = make_transaction(Workflow(), "Save", body, store.bind)
    with pytest.raises(TransactionNotStarted, match="Activity"):
        await tx.consume(7, decide(COMMIT)[0])
    assert store.begun == []


async def test_in_context_passes_values_errors_and_cancellation():
    variable = request_deadline
    inner = copy_context()
    moment = datetime.now(timezone.utc)
    inner.run(variable.set, moment)

    async def work():
        await asyncio.sleep(0)
        assert variable.get() is moment
        variable.set(None)
        try:
            async with asyncio.timeout(0.01):
                await asyncio.sleep(10)
        except TimeoutError:
            assert variable.get() is None
            return "value"

    assert await InContext(inner, work()) == "value"
    assert variable.get() is None

    async def broken():
        await asyncio.sleep(0)
        raise Failure("no")

    with pytest.raises(Failure):
        await InContext(copy_context(), broken())
