"""PostgreSQL transactions on one pooled asyncpg connection.

SQLAlchemy executes the statements in AUTOCOMMIT mode, so it neither begins nor
ends anything by itself; BEGIN, COMMIT and ROLLBACK are plain SQL of this module.
"""
from dataclasses import dataclass
from typing import Any, Literal, Protocol, cast

import asyncpg
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from ..transaction import BeginTransaction as BeginTransaction, TransactionContext as TransactionContext
from ..transaction import TransactionHandler as CommonTransactionHandler
from ..transaction import make_transaction_endpoint as make_common_endpoint
from ...runtime.config import EndpointConfig
from ...runtime.transaction import (
    TransactionAborted, TransactionCommitFailed, TransactionConflict, TransactionEndpoint, TransactionError,
    TransactionOutcomeUnknown, TypedTransaction,
)

type IsolationLevel = Literal["ReadCommitted", "RepeatableRead", "Serializable"]

# Ordered from the weakest guarantee to the strictest.
_LEVELS: dict[str, str] = {
    "ReadCommitted": "READ COMMITTED",
    "RepeatableRead": "REPEATABLE READ",
    "Serializable": "SERIALIZABLE",
}
_RANKS = list(_LEVELS)
# For the statements of this module. They must not inherit the operation timeout
# that the connector gives to the driver.
_CONTROL_TIMEOUT_SECONDS = 5.0


@dataclass
class TransactionOptions:
    """Read from the endpoint for every call; begin_request may change them.

    No level keeps the default of the database.
    """

    isolation_level: IsolationLevel | None = None
    read_only: bool = False


class TransactionHandler[S, T](CommonTransactionHandler[S, T, TransactionOptions], Protocol):
    """The endpoint function of a Transaction node."""


def _check_level(level: str | None) -> None:
    if level is not None and level not in _LEVELS:
        raise ValueError(f"unknown isolation level {level!r}")


def _begin_sql(options: TransactionOptions) -> str:
    _check_level(options.isolation_level)
    level = f" ISOLATION LEVEL {_LEVELS[options.isolation_level]}" if options.isolation_level is not None else ""
    return f"BEGIN{level}{' READ ONLY' if options.read_only else ''}"


def _sql_state(error: BaseException | None) -> str:
    """The state of the server, also behind the wrapper of SQLAlchemy."""
    while error is not None:
        state = getattr(error, "sqlstate", None) or getattr(getattr(error, "orig", None), "sqlstate", None)
        if isinstance(state, str):
            return state
        error = error.__cause__
    return ""


def _is_conflict(error: BaseException) -> bool:
    return _sql_state(error) in ("40001", "40P01")  # serialization failure, deadlock


def _commit_error(error: Exception) -> TransactionError:
    state = _sql_state(error)
    if _is_conflict(error):
        return TransactionConflict()
    if not state or state == "40003" or state.startswith(("08", "57P")):
        # No answer, completion unknown, connection failure, server shutdown.
        return TransactionOutcomeUnknown()
    return TransactionCommitFailed()


class PostgreSQLTransaction:
    def __init__(self, connection: AsyncConnection, driver: Any, operation_timeout: float) -> None:
        self.connection = connection
        self.operation_timeout = operation_timeout
        self._driver = driver

    def abort(self) -> None:
        self._driver.terminate()

    async def discard(self) -> None:
        """Close the connection; the server rolls back what is still open on it."""
        self.abort()
        await self.connection.invalidate()
        await self.connection.close()

    async def operation_error(self, error: Exception) -> tuple[Exception, bool]:
        if _is_conflict(error):
            conflict = TransactionConflict()
            conflict.__cause__ = error
            error = conflict
        if self._driver.is_closed() or not self._driver.is_in_transaction():
            return error, False
        # asyncpg does not tell an open transaction from a failed one; the server does.
        try:
            await self._driver.execute("SELECT 1", timeout=_CONTROL_TIMEOUT_SECONDS)
        except Exception:
            return error, False
        return error, True

    async def commit(self) -> None:
        if self._driver.is_closed():
            await self.discard()
            raise TransactionAborted() from ConnectionError("the connection was closed before the commit")
        if not self._driver.is_in_transaction():
            await self.discard()
            raise TransactionOutcomeUnknown() from RuntimeError(
                "an operation ended the transaction with its own SQL")
        try:
            status = await self._driver.execute("COMMIT", timeout=_CONTROL_TIMEOUT_SECONDS)
        except Exception as error:
            # Only an answer of the server proves that the connection can be reused.
            if not _sql_state(error) or self._driver.is_closed() or self._driver.is_in_transaction():
                await self.discard()
            else:
                await self.connection.close()
            raise _commit_error(error) from error
        except BaseException:
            await self.discard()
            raise
        await self.connection.close()
        if status != "COMMIT":
            # PostgreSQL answers COMMIT of a failed transaction with a silent rollback.
            raise TransactionAborted() from RuntimeError("the transaction had failed before the commit")

    async def rollback(self) -> None:
        if self._driver.is_closed():
            await self.discard()
            return
        try:
            if self._driver.is_in_transaction():
                await self._driver.execute("ROLLBACK", timeout=_CONTROL_TIMEOUT_SECONDS)
        except BaseException:
            await self.discard()
            raise
        await self.connection.close()


class _Store:
    def __init__(self, engine: AsyncEngine, operation_timeout: float) -> None:
        self._engine = engine
        self._operation_timeout = operation_timeout

    @property
    def identity(self) -> object:
        return self._engine

    def check_join(self, outer: TransactionOptions, inner: TransactionOptions) -> None:
        """An outer call without a level counts as Read Committed, the default of PostgreSQL."""
        _check_level(inner.isolation_level)
        if inner.isolation_level is None:
            return
        current = outer.isolation_level or "ReadCommitted"
        if _RANKS.index(inner.isolation_level) > _RANKS.index(current):
            raise ValueError(
                f"isolation level {inner.isolation_level} is stricter than {current} of the enclosing transaction")

    async def begin(self, options: TransactionOptions) -> PostgreSQLTransaction:
        begin = _begin_sql(options)
        attempt = 0
        while True:
            connection = await self._engine.connect()
            transaction: PostgreSQLTransaction | None = None
            try:
                await connection.execution_options(isolation_level="AUTOCOMMIT")
                driver = (await connection.get_raw_connection()).driver_connection
                if not isinstance(driver, asyncpg.Connection):
                    raise TypeError("PostgreSQL transactions require the asyncpg driver")
                transaction = PostgreSQLTransaction(connection, driver, self._operation_timeout)
                await driver.execute(begin)
                return transaction
            except BaseException as error:
                if transaction is None:
                    await connection.close()
                    raise
                stale = transaction._driver.is_closed()
                await transaction.discard()
                # A pooled connection may be stale. Nothing has been executed yet,
                # so another one can be taken.
                if not isinstance(error, Exception) or not stale or attempt == 2:
                    raise
                attempt += 1


def _options(config: EndpointConfig) -> TransactionOptions:
    level = cast(IsolationLevel | None, config.isolation_level)  # Checked with the configuration.
    return TransactionOptions(isolation_level=level, read_only=bool(config.read_only))


def make_transaction_endpoint[S, T](
    stream: TypedTransaction[T, Any], engine: AsyncEngine, handler: TransactionHandler[S, T],
    *, operation_timeout_ms: int = 0,
) -> TransactionEndpoint[T]:
    """Bind a Transaction to the pool of its connector.

    ``operation_timeout_ms`` applies to each operation of the transaction, not
    to the whole call; set ``request_deadline`` in begin_request for that.
    """
    if isinstance(operation_timeout_ms, bool) or not isinstance(operation_timeout_ms, int) or operation_timeout_ms < 0:
        raise ValueError("Query operation timeout must be a nonnegative integer")
    return make_common_endpoint(stream, _Store(engine, operation_timeout_ms / 1000), _options, handler)
