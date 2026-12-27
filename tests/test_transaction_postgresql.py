"""Transactions on a real PostgreSQL: make test-postgresql."""
import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from pyservicelib_gorundebug.dataquery.postgresqlsqlalchemy import (
    Query, make_execute_endpoint_consumer, make_execute_statement, make_rows_endpoint_consumer, make_rows_statement,
    make_transaction_endpoint,
)
from pyservicelib_gorundebug.runtime.context.request import request_deadline
from pyservicelib_gorundebug.runtime.transaction import (
    TransactionAborted, TransactionCollectorFunc, TransactionCommitFailed, TransactionConflict,
    TransactionNotStarted, TransactionOutcomeUnknown,
)

from .transaction_bench import (
    COMMIT, CONTINUE, ROLLBACK, BenchEnvironment, Endpoint, QueryHandler, Sink, decide, make_transaction,
)

DSN = os.getenv("SA_QUERY_TEST_POSTGRES_DSN")
pytestmark = [pytest.mark.asyncio, pytest.mark.skipif(not DSN, reason="requires disposable PostgreSQL")]


class Execute(QueryHandler):
    def __init__(self, sql):
        self.sql = sql

    async def build_query(self, sc, state, value):
        return Query(text(self.sql), {"value": value} if ":value" in self.sql else {})

    async def handle_result(self, sc, state, result):
        await sc.collect(result.rowcount)


class Rows(Execute):
    async def handle_row(self, sc, state, row):
        await sc.collect(row[0])


class Database:
    def __init__(self, engine, admin):
        self.engine, self.admin = engine, admin

    async def run(self, sql):
        async with self.admin.begin() as connection:
            await connection.execute(text(sql))

    async def read(self, sql="SELECT value FROM items ORDER BY value"):
        async with self.admin.connect() as connection:
            return list((await connection.execute(text(sql))).scalars())

    def execute(self, sql="INSERT INTO items VALUES (:value)", then=None):
        sink = Sink("Write", then)
        make_execute_statement(sink, Execute(sql))
        return sink

    def rows(self, sql, then=None):
        sink = Sink("Read", then)
        make_rows_statement(sink, Rows(sql), fetch_size=2)
        return sink

    def bind(self, **options):
        return lambda stream, handler: make_transaction_endpoint(stream, self.engine, handler, **options)

    async def check_clean(self):
        assert self.engine.pool.checkedout() == 0
        for _ in range(50):
            open_ones = await self.read(
                "SELECT pid FROM pg_stat_activity WHERE state LIKE 'idle in transaction%' "
                "OR (state = 'active' AND pid <> pg_backend_pid() AND backend_type = 'client backend')")
            if not open_ones:
                return
            await asyncio.sleep(0.05)
        raise AssertionError("a transaction was left open")


@asynccontextmanager
async def database(pool_size=1):
    engine = create_async_engine(DSN, pool_size=pool_size, max_overflow=0, pool_timeout=5)
    admin = create_async_engine(DSN)
    db = Database(engine, admin)
    try:
        await db.run("DROP TABLE IF EXISTS items")
        await db.run("CREATE TABLE items (value int PRIMARY KEY)")
        yield db
        await db.check_clean()
    finally:
        await engine.dispose()
        await admin.dispose()


async def call(tx, collector=None, value=0):
    await asyncio.wait_for(tx.consume(value, collector or decide(COMMIT)[0]), 20)


@pytest.mark.parametrize("decision,written", [(COMMIT, [1, 2]), (ROLLBACK, [])])
async def test_decision(decision, written):
    async with database() as db:
        write = db.execute()

        async def body(value, out):
            await write.consumer.consume(1)
            await write.consumer.consume(2)
            assert await db.read() == []
            await out.out(value)

        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        await call(tx, decide(decision)[0])
        assert (await db.read(), write.values, write.errors) == (written, [1, 1], [])
        assert endpoint.ended == [("committed" if decision is COMMIT else "rolled_back", None)]


async def test_a_failed_statement_forbids_the_commit():
    async with database() as db:
        write = db.execute()

        async def body(value, out):
            for number in (1, 1, 2):
                await write.consumer.consume(number)
            await out.out(value)

        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        with pytest.raises(TransactionAborted, match="duplicate key"):
            await call(tx)
        assert (await db.read(), len(write.errors)) == ([], 2)
        assert endpoint.ended == [("failed", TransactionAborted)]


async def test_an_application_error_leaves_the_transaction_usable():
    async with database() as db:
        class Refusing(Execute):
            async def handle_result(self, sc, state, result):
                raise ValueError("application")

        write, refused = db.execute(), Sink("Refused")
        make_execute_statement(refused, Refusing("INSERT INTO items VALUES (:value)"))

        async def body(value, out):
            await refused.consumer.consume(1)
            await write.consumer.consume(2)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        await call(tx)
        assert (await db.read(), str(refused.errors[0])) == ([1, 2], "application")


async def test_rows_are_read_before_the_next_statement_runs():
    async with database() as db:
        write = db.execute()
        read = db.rows("SELECT * FROM generate_series(1, 5)", write.consumer.consume)

        async def body(value, out):
            await read.consumer.consume(0)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        await call(tx)
        assert (await db.read(), read.errors, write.errors) == ([1, 2, 3, 4, 5], [], [])


async def test_parallel_branches_share_the_connection():
    async with database() as db:
        write, tasks = db.execute(), []

        async def body(value, out):
            async def branch(number):
                await write.consumer.consume(number)
                await out.out(number)
            tasks.extend(asyncio.create_task(branch(number)) for number in range(8))

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        await call(tx, decide(*[CONTINUE] * 7, COMMIT)[0])
        await asyncio.gather(*tasks)
        assert (await db.read(), write.errors) == (list(range(8)), [])


async def test_queries_of_the_same_connector_join():
    async with database() as db:
        execute, rows = Sink("Execute"), Sink("Rows")
        make_execute_endpoint_consumer(execute, db.engine, Execute("INSERT INTO items VALUES (:value)"))
        make_rows_endpoint_consumer(rows, db.engine, Rows("SELECT value FROM items"))

        async def body(value, out):
            await execute.consumer.consume(1)
            await rows.consumer.consume(0)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        await call(tx, decide(ROLLBACK)[0])
        assert (rows.values, await db.read()) == ([1], [])
        await execute.consumer.consume(5)
        assert (await db.read(), execute.errors) == ([5], [])


@pytest.mark.parametrize("decision", [COMMIT, ROLLBACK])
async def test_nested(decision):
    async with database() as db:
        env, write = BenchEnvironment(), db.execute()

        async def inner_body(value, out):
            await write.consumer.consume(2)
            await out.out(value)

        inner, inner_endpoint = make_transaction(env, "Inner", inner_body, db.bind())
        strict, _ = make_transaction(env, "Strict", inner_body, db.bind(), isolationLevel="Serializable")

        async def body(value, out):
            await write.consumer.consume(1)
            with pytest.raises(TransactionNotStarted, match="stricter"):
                await strict.consume(value, decide(COMMIT)[0])
            await inner.consume(value, decide(decision)[0])
            await out.out(value)

        outer, _ = make_transaction(env, "Outer", body, db.bind())
        if decision is COMMIT:
            await call(outer)
            assert (await db.read(), inner_endpoint.ended) == ([1, 2], [("joined", None)])
        else:
            with pytest.raises(TransactionAborted):
                await call(outer)
            assert await db.read() == []


async def test_options():
    async with database() as db:
        level = db.rows("SELECT current_setting('transaction_isolation') || ' ' || current_setting('transaction_read_only')")
        env = BenchEnvironment()

        async def body(value, out):
            await level.consumer.consume(0)
            await out.out(value)

        def stricter(value, options):
            options.isolation_level = "Serializable"

        for handler, options in (
            (None, {}), (None, {"isolationLevel": "RepeatableRead", "readOnly": True}), (Endpoint(stricter), {}),
        ):
            tx, _ = make_transaction(env, f"Save {len(level.values)}", body, db.bind(), handler, **options)
            await call(tx)
        assert level.values == ["read committed off", "repeatable read on", "serializable off"]


async def test_serializable_conflict():
    async with database(2) as db:
        env, both = BenchEnvironment(), asyncio.Barrier(2)
        read, write = db.rows("SELECT count(*) FROM items"), db.execute()

        async def body(value, out):
            await read.consumer.consume(0)
            await both.wait()
            await write.consumer.consume(value)
            await out.out(value)

        tx, _ = make_transaction(env, "Save", body, db.bind(), isolationLevel="Serializable")
        results = await asyncio.gather(call(tx, value=1), call(tx, value=2), return_exceptions=True)
        failed = [error for error in results if error is not None]
        assert len(failed) == 1
        # The server reports it from the commit, or from the write before it.
        assert isinstance(failed[0], TransactionConflict) or isinstance(failed[0].__cause__, TransactionConflict)
        assert len(await db.read()) == 1


DEFERRED = """
CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN {} RETURN NULL; END $$"""


async def on_commit(db, action):
    await db.run(DEFERRED.format(action))
    await db.run("CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY DEFERRED "
                 "FOR EACH ROW EXECUTE FUNCTION at_commit()")


@pytest.mark.parametrize("action,expected,outcome", [
    ("RAISE EXCEPTION 'rejected';", TransactionCommitFailed, "failed"),
    ("RAISE EXCEPTION 'conflict' USING ERRCODE = '40001';", TransactionConflict, "failed"),
    ("PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);", TransactionOutcomeUnknown, "unknown"),
])
async def test_commit_is_rejected_or_lost(action, expected, outcome):
    async with database() as db:
        await on_commit(db, action)
        write = db.execute()

        async def body(value, out):
            await write.consumer.consume(value)
            await out.out(value)

        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        with pytest.raises(expected) as caught:
            await call(tx)
        assert caught.value.__cause__ is not None
        assert (endpoint.ended, await db.read()) == ([(outcome, expected)], [])
        # The pool still works.
        await db.run("DROP TRIGGER last ON items")
        await call(tx, value=9)
        assert await db.read() == [9]


async def test_a_cancelled_commit_is_unknown_and_closes_the_connection():
    async with database() as db:
        await on_commit(db, "PERFORM pg_sleep(1);")
        write = db.execute()

        async def body(value, out):
            await write.consumer.consume(1)
            await out.out(value)

        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        task = asyncio.create_task(tx.consume(0, decide(COMMIT)[0]))
        for _ in range(200):
            if await db.read("SELECT pid FROM pg_stat_activity WHERE query = 'COMMIT' AND state = 'active'"):
                break
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
        assert isinstance(caught.value.__cause__, TransactionOutcomeUnknown)
        assert endpoint.ended == [("unknown", asyncio.CancelledError)]
        assert db.engine.pool.checkedout() == 0
        await asyncio.sleep(1.2)


async def test_connection_lost_in_the_body_and_stale_in_the_pool():
    async with database() as db:
        pid, write = db.rows("SELECT pg_backend_pid()"), db.execute()
        kill = True

        async def body(value, out):
            await pid.consumer.consume(0)
            await write.consumer.consume(1)
            if kill:
                await db.run(f"SELECT pg_terminate_backend({pid.values[-1]})")
                await write.consumer.consume(2)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        with pytest.raises(TransactionAborted):
            await call(tx)
        assert await db.read() == []
        kill = False
        await call(tx)
        await db.run("DELETE FROM items")
        # The idle connection dies in the pool; nothing has run, so BEGIN takes another one.
        await db.run(f"SELECT pg_terminate_backend({pid.values[-1]})")
        await asyncio.sleep(0.1)
        await call(tx)
        assert await db.read() == [1]


@pytest.mark.parametrize("decision", [COMMIT, ROLLBACK, CONTINUE])
async def test_deadline_between_statements(decision):
    async with database() as db:
        write = db.execute()

        def begin(value, options):
            request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=300))

        async def body(value, out):
            await write.consumer.consume(1)
            await asyncio.sleep(0.35)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind(), Endpoint(begin))
        if decision is CONTINUE:
            with pytest.raises(TimeoutError):
                await call(tx, decide(decision)[0])
        else:
            await call(tx, decide(decision)[0])
        assert await db.read() == ([1] if decision is COMMIT else [])


async def test_a_statement_is_interrupted_by_its_timeout():
    async with database() as db:
        slow = db.execute("SELECT pg_sleep(20)")

        async def body(value, out):
            await slow.consumer.consume(0)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind(operation_timeout_ms=200))
        with pytest.raises(TransactionAborted):
            await call(tx)
        assert isinstance(slow.errors[0], TimeoutError)


async def test_cancelling_the_task_during_a_statement():
    async with database() as db:
        write, slow = db.execute(), db.execute("SELECT pg_sleep(20)")

        async def body(value, out):
            await write.consumer.consume(1)
            await slow.consumer.consume(0)
            await out.out(value)

        tx, endpoint = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        task = asyncio.create_task(tx.consume(0, decide(COMMIT)[0]))
        await asyncio.sleep(0.3)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 10)
        assert endpoint.ended == [("rolled_back", asyncio.CancelledError)]
        assert await db.read() == []


async def test_own_sql_cannot_end_the_transaction_unnoticed():
    async with database() as db:
        write, end = db.execute(), db.execute("COMMIT")

        async def body(value, out):
            await write.consumer.consume(1)
            await end.consumer.consume(0)
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        with pytest.raises(TransactionOutcomeUnknown, match="own SQL"):
            await call(tx)


async def test_exceptions_and_waiting_for_the_pool():
    async with database() as db:
        write = db.execute()

        async def body(value, out):
            await write.consumer.consume(value)
            if value == 1:
                raise KeyError("body")
            await out.out(value)

        tx, _ = make_transaction(BenchEnvironment(), "Save", body, db.bind())
        with pytest.raises(KeyError):
            await call(tx, value=1)

        async def collect(value):
            # The only connection is busy: waiting for it ends with the deadline.
            token = request_deadline.set(datetime.now(timezone.utc) + timedelta(milliseconds=100))
            try:
                with pytest.raises(TransactionNotStarted, match="deadline exceeded"):
                    await tx.consume(3, decide(COMMIT)[0])
            finally:
                request_deadline.reset(token)
            return COMMIT

        await call(tx, TransactionCollectorFunc(collect), value=2)
        assert await db.read() == [2]
