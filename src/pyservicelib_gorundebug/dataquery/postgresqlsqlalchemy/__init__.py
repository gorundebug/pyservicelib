"""SQLAlchemy Core Query adapter using an async connector-owned engine.

Statements are SQLAlchemy expressions or text() with separate bound parameters.
No ORM session, delivery queue, automatic replay or schema creation is introduced.
See https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html.
"""
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy.engine import CursorResult, Row
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.sql import Executable

from .. import EndpointHandler, StreamContext, make_endpoint_consumer, make_statement_consumer
from .transaction import (
    BeginTransaction as BeginTransaction, PostgreSQLTransaction, TransactionContext as TransactionContext,
    TransactionHandler as TransactionHandler, TransactionOptions as TransactionOptions,
    make_transaction_endpoint as make_transaction_endpoint,
)
from ...runtime.common import Consumer, TypedQueryStream
from ...runtime.context.request import request_context_error


@dataclass(frozen=True)
class Query:
    statement: Executable
    parameters: Mapping[str, Any] | None = None


class RowsHandler[S, T, R, E](EndpointHandler[S, T, R, E], Protocol):
    async def build_query(self, sc: StreamContext[T, R, E], state: S, value: T) -> Query: ...
    async def handle_row(self, sc: StreamContext[T, R, E], state: S, row: Row[Any]) -> None: ...


class ExecuteHandler[S, T, R, E](EndpointHandler[S, T, R, E], Protocol):
    async def build_query(self, sc: StreamContext[T, R, E], state: S, value: T) -> Query: ...
    async def handle_result(self, sc: StreamContext[T, R, E], state: S, result: CursorResult[Any]) -> None: ...


def _check_request() -> None:
    if (reason := request_context_error()) is not None:
        raise RuntimeError(reason)


async def _read_rows[S, T, R, E](
    connection: AsyncConnection, query: Query, handler: RowsHandler[S, T, R, E],
    sc: StreamContext[T, R, E], state: S, fetch_size: int,
) -> None:
    _check_request()
    async with connection.stream(
        query.statement, query.parameters,
        execution_options={"yield_per": fetch_size},
    ) as rows:
        async for row in rows:
            _check_request()
            await handler.handle_row(sc, state, row)
        _check_request()


async def _execute_joined[S, T, R, E](
    connection: AsyncConnection, handler: ExecuteHandler[S, T, R, E], sc: StreamContext[T, R, E], state: S, value: T,
) -> None:
    query = await handler.build_query(sc, state, value)
    _check_request()
    result = await connection.execute(query.statement, query.parameters)
    try:
        await handler.handle_result(sc, state, result)
    finally:
        result.close()


def _check_fetch_size(fetch_size: int) -> None:
    if isinstance(fetch_size, bool) or not isinstance(fetch_size, int) or fetch_size <= 0:
        raise ValueError("Query fetch_size must be a positive integer")


def make_rows_endpoint_consumer[S, T, R, E](
    stream: TypedQueryStream[T, R, E], engine: AsyncEngine,
    handler: RowsHandler[S, T, R, E], *, fetch_size: int = 256, operation_timeout_ms: int = 0,
) -> Consumer[T]:
    """Iterate a server-side cursor; never collect the complete selection.

    The driver cursor requires a transaction. Successful iteration commits it;
    an exception rolls it back. Already emitted results cannot be retracted.
    Cursor and connection are released before EndRequest, including cancellation.
    Inside a transaction of the same engine the Query runs on its connection.
    """
    _check_fetch_size(fetch_size)

    async def execute(sc: StreamContext[T, R, E], state: S, value: T) -> None:
        query = await handler.build_query(sc, state, value)
        _check_request()
        async with engine.begin() as connection:
            await _read_rows(connection, query, handler, sc, state, fetch_size)

    async def joined(tx: PostgreSQLTransaction, sc: StreamContext[T, R, E], state: S, value: T) -> None:
        await _read_rows(tx.connection, await handler.build_query(sc, state, value), handler, sc, state, fetch_size)

    return make_endpoint_consumer(
        stream, handler, execute, operation_timeout_ms=operation_timeout_ms, store=engine, execute_native=joined)


def make_execute_endpoint_consumer[S, T, R, E](
    stream: TypedQueryStream[T, R, E], engine: AsyncEngine,
    handler: ExecuteHandler[S, T, R, E], *, operation_timeout_ms: int = 0,
) -> Consumer[T]:
    """Commit once before mapping a result; never retry an ambiguous write.

    Execute is for bounded command results. Use Rows for streaming selections.
    Result remains usable only for handle_result and closes before EndRequest.
    Inside a transaction of the same engine the Query runs on its connection.
    """
    async def execute(sc: StreamContext[T, R, E], state: S, value: T) -> None:
        query = await handler.build_query(sc, state, value)
        _check_request()
        result: CursorResult[Any] | None = None
        try:
            async with engine.begin() as connection:
                result = await connection.execute(query.statement, query.parameters)
                _check_request()
            await handler.handle_result(sc, state, result)
        finally:
            if result is not None:
                result.close()

    async def joined(tx: PostgreSQLTransaction, sc: StreamContext[T, R, E], state: S, value: T) -> None:
        await _execute_joined(tx.connection, handler, sc, state, value)

    return make_endpoint_consumer(
        stream, handler, execute, operation_timeout_ms=operation_timeout_ms, store=engine, execute_native=joined)


def make_rows_statement[S, T, R, E](
    stream: TypedQueryStream[T, R, E], handler: RowsHandler[S, T, R, E], *, fetch_size: int = 256,
) -> Consumer[T]:
    """Read rows on the connection of the current transaction.

    All rows are read before the first result is emitted, so a selection inside
    a transaction is held in memory.
    """
    _check_fetch_size(fetch_size)

    async def run(tx: PostgreSQLTransaction, sc: StreamContext[T, R, E], state: S, value: T) -> None:
        await _read_rows(tx.connection, await handler.build_query(sc, state, value), handler, sc, state, fetch_size)

    return make_statement_consumer(stream, handler, run)


def make_execute_statement[S, T, R, E](
    stream: TypedQueryStream[T, R, E], handler: ExecuteHandler[S, T, R, E],
) -> Consumer[T]:
    """Execute once on the connection of the current transaction."""
    async def run(tx: PostgreSQLTransaction, sc: StreamContext[T, R, E], state: S, value: T) -> None:
        await _execute_joined(tx.connection, handler, sc, state, value)

    return make_statement_consumer(stream, handler, run)
