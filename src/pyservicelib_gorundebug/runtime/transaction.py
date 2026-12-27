#  Copyright (c) 2026 Sergey Alexeev
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.
"""A callable graph whose body runs inside a transaction of its endpoint."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from contextvars import Context
from enum import Enum, StrEnum
from typing import TYPE_CHECKING, Protocol

from .common import TypedStream

if TYPE_CHECKING:
    from .config.stream_types import TransactionStreamConfig


class TransactionDecision(Enum):
    """The answer of a TransactionCollector to one result."""

    CONTINUE = "continue"
    COMMIT = "commit"
    # The call then returns normally: a rollback is a decision, not a failure.
    ROLLBACK = "rollback"


class TransactionOutcome(StrEnum):
    """How a call ended, for end_request of the transaction endpoint."""

    COMMITTED = "committed"
    ROLLED_BACK = "rolled_back"
    # The call ran inside an enclosing transaction, which has not committed yet.
    JOINED = "joined"
    # Nothing was written.
    FAILED = "failed"
    # The commit was sent but not confirmed.
    UNKNOWN = "unknown"


class TransactionError(Exception):
    """A failure of the transaction itself; the original error is __cause__.

    The SDK never repeats a transaction: its body may act outside the store.
    """

    kind = "transaction failed"

    def __init__(self, transaction: str = "") -> None:
        super().__init__(transaction)
        self.transaction = transaction

    def __str__(self) -> str:
        text = f"Transaction {self.transaction!r}: {self.kind}" if self.transaction else self.kind
        return f"{text}: {self.__cause__}" if self.__cause__ is not None else text


class TransactionNotStarted(TransactionError):
    """begin_request refused, or the store gave no transaction."""

    kind = "transaction not started"


class TransactionAborted(TransactionError):
    """Commit was decided, but the transaction could no longer be committed. Nothing was written."""

    kind = "transaction aborted"


class TransactionConflict(TransactionError):
    """Rejected because of another transaction. Nothing was written; the caller can repeat the call."""

    kind = "transaction conflict"


class TransactionCommitFailed(TransactionError):
    """The store rejected the commit. Nothing was written."""

    kind = "transaction commit failed"


class TransactionOutcomeUnknown(TransactionError):
    """The commit was sent but not confirmed: check the data before repeating the call."""

    kind = "transaction outcome unknown"


class TransactionClosed(TransactionError):
    """An operation started after the transaction had ended."""

    kind = "transaction closed"


class TransactionRequired(TransactionError):
    """A Statement ran outside a transaction."""

    kind = "transaction required"


class TransactionCollector[R](Protocol):
    """Receives the results of one Transaction call and decides how it ends.

    It only decides: the SDK commits or rolls back after ``out`` has returned
    and before ``consume`` returns, so reply to a client after ``consume``.
    ``out`` runs outside the transaction and must not use the store. After the
    deadline it is still called, sees the ended request and decides.
    """

    async def out(self, value: R) -> TransactionDecision: ...


class TransactionCollectorFunc[R]:
    def __init__(self, fn: Callable[[R], Awaitable[TransactionDecision]]) -> None:
        self._fn = fn

    async def out(self, value: R) -> TransactionDecision:
        return await self._fn(value)


class Transaction[T, R](Protocol):
    """A service-local graph that runs inside a transaction, callable from business code.

    The caller leads it to an end: every path of the body brings a result, and
    the collector decides. When the request ends without a decision, or the
    body raises, the transaction is rolled back. A call inside another
    transaction of the same store joins it: COMMIT then commits nothing by
    itself, and ROLLBACK forbids the outer commit.
    """

    async def consume(self, value: T, collector: TransactionCollector[R]) -> None: ...


class TransactionHandle[T, R](Transaction[T, R], Protocol):
    """A callable Transaction that knows its configuration.

    Business functions need only Transaction.
    """

    @property
    def config(self) -> TransactionStreamConfig: ...


# Runs the graph and returns the decision, or CONTINUE when the request ended
# without one. The context belongs to the caller and carries no transaction; the
# callback refuses operations that start after the decision.
type TransactionBody = Callable[[Context, Callable[[], None]], Awaitable[TransactionDecision]]


class TransactionEndpoint[T](Protocol):
    """Opens a transaction around a body and ends it. Implemented by the SDK for each store."""

    async def run_transaction(self, value: T, body: TransactionBody) -> None: ...


class TypedTransaction[T, R](TypedStream[T], ABC):
    """Adds construction-time wiring to the callable entry."""

    @abstractmethod
    async def consume(self, value: T, collector: TransactionCollector[R]) -> None: ...

    @abstractmethod
    def set_source(self, source: TypedStream[R]) -> None: ...

    @abstractmethod
    def set_transaction_endpoint(self, endpoint: TransactionEndpoint[T]) -> None: ...

    @property
    @abstractmethod
    def endpoint_id(self) -> int: ...
