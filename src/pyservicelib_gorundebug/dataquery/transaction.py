"""Transactions of storage adapters. This part does not know any store."""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar, copy_context
from dataclasses import dataclass
from typing import Any, Protocol

from .metrics import EndpointMetrics
from ..runtime.common import CollectFunc, SinkStreamContext, Stream
from ..runtime.config import EndpointConfig
from ..runtime.context.request import InContext, on_request_cancelled, request_context_error, request_time_left
from ..runtime.environment.log import Logger, err_field, str_field
from ..runtime.transaction import (
    TransactionAborted, TransactionBody, TransactionClosed, TransactionDecision, TransactionEndpoint,
    TransactionError, TransactionNotStarted, TransactionOutcome, TransactionOutcomeUnknown,
    TransactionRequired, TypedTransaction,
)

# Bounds COMMIT and ROLLBACK. They do not inherit the deadline of the call: a
# decision taken after it is still executed.
_END_TIMEOUT_SECONDS = 5.0


class NativeTransaction(Protocol):
    """One open transaction on one connection; the scope calls it sequentially.

    commit and rollback release the connection. When the end is not confirmed,
    also because of a cancellation, they close it instead of returning it to the
    pool.
    """

    # Seconds for one operation, zero for no limit.
    operation_timeout: float

    async def commit(self) -> None:
        """Raise TransactionAborted, TransactionConflict, TransactionCommitFailed or
        TransactionOutcomeUnknown with the original error as the cause."""
        ...

    async def rollback(self) -> None: ...

    async def operation_error(self, error: Exception) -> tuple[Exception, bool]:
        """Translate the failure of one operation and tell whether the transaction can
        still be committed. Stores differ in this."""
        ...

    def abort(self) -> None:
        """Break the connection at once, also while an operation is using it."""
        ...


class TransactionStore[N: NativeTransaction, O](Protocol):
    """Implemented by a storage adapter. O holds the options of that store."""

    @property
    def identity(self) -> object:
        """The same object for all endpoints sharing one pool."""
        ...

    async def begin(self, options: O) -> N: ...

    def check_join(self, outer: O, inner: O) -> None:
        """Refuse a nested call that needs more than the outer one gives."""
        ...


@dataclass(frozen=True)
class TransactionContext:
    """Framework metadata for a transaction endpoint."""

    stream: Stream
    log: Logger


@dataclass(frozen=True)
class BeginTransaction[S]:
    state: S
    error: Exception | None = None


class TransactionHandler[S, T, O](Protocol):
    """The endpoint function of a Transaction.

    begin_request runs before the transaction opens. It may change the options,
    set ``request_deadline`` for this call, or refuse by an error; then nothing
    is started and end_request is not called. end_request runs after the end.
    """

    async def begin_request(self, tc: TransactionContext, value: T, options: O) -> BeginTransaction[S]: ...

    async def end_request(
        self, tc: TransactionContext, outcome: TransactionOutcome, error: BaseException | None, state: S,
    ) -> None: ...


@asynccontextmanager
async def _request_limit(seconds: float = 0) -> AsyncIterator[None]:
    """Interrupt the block when the request ends. It starts no task.

    The end of a request is an ordinary error here, not CancelledError: the
    graph must be able to bring it to the result, where the caller decides.
    """
    if (reason := request_context_error()) is not None:
        raise TimeoutError(reason) if reason == "deadline exceeded" else RuntimeError(reason)
    left = request_time_left()
    if seconds:
        left = seconds if left is None else min(left, seconds)
    cancelled = False
    try:
        async with asyncio.timeout(left) as limit:
            def interrupt() -> None:
                nonlocal cancelled
                if not limit.expired():
                    cancelled = True
                    limit.reschedule(asyncio.get_running_loop().time())

            with on_request_cancelled(interrupt):
                yield
    except TimeoutError as error:
        if not limit.expired():
            raise
        if cancelled:
            raise RuntimeError("request cancelled") from error
        raise TimeoutError("deadline exceeded") from error


class _Root:
    """One native transaction. The lock queues its operations."""

    def __init__(self, store: object, name: str, native: Any, options: Any) -> None:
        self.store = store
        self.name = name
        self.native = native
        self.options = options
        self.loop = asyncio.get_running_loop()
        self.lock = asyncio.Lock()
        # Forbids the commit.
        self.failure: BaseException | None = None


class TransactionScope:
    """The part of a transaction owned by one call.

    A nested call on the same store has its own scope over the same root.
    """

    def __init__(self, root: _Root, outer: TransactionScope | None) -> None:
        self.root = root
        self.outer = outer
        self._sealed = False

    def seal(self) -> None:
        self._sealed = True

    def check_open(self) -> None:
        scope: TransactionScope | None = self
        while scope is not None:
            if scope.root is self.root and scope._sealed:
                raise TransactionClosed(self.root.name)
            scope = scope.outer

    def check_not_inside_operation(self) -> None:
        """Turn a certain deadlock into an error: a function that holds the
        connection waits for work that needs the same connection."""
        if self.root in _executing.get():
            raise RuntimeError(
                f"operation of Transaction {self.root.name!r} calls the same transaction before it has finished")

    async def operation(self, run: Callable[[Any], Awaitable[None]]) -> None:
        root = self.root
        self.check_not_inside_operation()
        self.check_open()
        if asyncio.get_running_loop() is not root.loop:
            raise RuntimeError(f"Transaction {root.name!r} belongs to another event loop")
        async with _request_limit():
            await root.lock.acquire()
        token = _executing.set((*_executing.get(), root))
        try:
            self.check_open()
            try:
                async with _request_limit(root.native.operation_timeout):
                    await run(root.native)
            except Exception as error:
                translated, usable = await root.native.operation_error(error)
                if not usable and root.failure is None:
                    root.failure = translated
                if translated is error:
                    raise
                raise translated
            except BaseException as error:
                root.failure = root.failure or error
                raise
        finally:
            _executing.reset(token)
            root.lock.release()


_current: ContextVar[TransactionScope | None] = ContextVar("transaction_scope", default=None)
_executing: ContextVar[tuple[_Root, ...]] = ContextVar("transaction_operations", default=())


def find_transaction(store: object) -> TransactionScope | None:
    """The open transaction of a store in this invocation, or None."""
    scope = _current.get()
    while scope is not None and scope.root.store is not store:
        scope = scope.outer
    return scope


def current_transaction(statement: str) -> TransactionScope:
    """The innermost transaction, which selects the connection of a Statement."""
    scope = _current.get()
    if scope is None:
        raise TransactionRequired() from RuntimeError(f"Statement {statement!r} runs only inside a Transaction")
    return scope


class Emissions[T, R, E]:
    """Keeps results while the connection is busy.

    Links are synchronous by default, so the next operation may start inside an
    emission.
    """

    def __init__(self, sc: SinkStreamContext[T, R, E]) -> None:
        self._pending: list[Callable[[], Awaitable[None]]] = []

        def keep(collect: Callable[[Any], Awaitable[None]]) -> CollectFunc[Any]:
            async def emit(value: Any) -> None:
                self._pending.append(lambda: collect(value))
            return CollectFunc(emit)

        async def drop(_: Any) -> None:
            pass

        stream: Any = sc.stream
        self.context = SinkStreamContext[T, R, E](stream, keep(sc.collect), keep(sc.error_collect))
        # Given to end_request after the graph behind the operation has failed.
        self.closed = SinkStreamContext[T, R, E](stream, CollectFunc(drop), CollectFunc(drop))

    async def deliver(self) -> None:
        for emit in self._pending:
            await emit()


class _TransactionEndpoint[N: NativeTransaction, S, T, O]:
    def __init__(
        self, stream: TypedTransaction[T, Any], store: TransactionStore[N, O],
        options: Callable[[EndpointConfig], O], handler: TransactionHandler[S, T, O],
    ) -> None:
        self._stream = stream
        self._store = store
        self._options = options
        self._handler = handler
        self._metrics = EndpointMetrics(stream) if stream.environment.metrics.enabled else None

    async def run_transaction(self, value: T, body: TransactionBody) -> None:
        """Run in the task of the caller, unless a link of the graph moves the body."""
        # begin_request may set request variables; they must end with the call.
        await InContext(copy_context(), self._measured(value, body))

    async def _measured(self, value: T, body: TransactionBody) -> None:
        started = self._metrics.begin() if self._metrics is not None else None
        error: BaseException | None = None
        try:
            await self._run(value, body)
        except BaseException as raised:
            error = raised
            raise
        finally:
            if self._metrics is not None:
                self._metrics.finish(started, error, False)

    async def _run(self, value: T, body: TransactionBody) -> None:
        name, environment = self._stream.name, self._stream.environment
        tc = TransactionContext(self._stream, environment.log)
        try:
            endpoint = environment.config.get_endpoint_config_by_id(self._stream.endpoint_id)
            if endpoint.query_operation != "Transaction":
                raise ValueError(f"endpoint {endpoint.name!r} is not a transaction endpoint")
            if endpoint.enabled is False:
                raise ValueError(f"endpoint {endpoint.name!r} is disabled")
            options = self._options(endpoint)
            begun = await self._handler.begin_request(tc, value, options)
            if begun.error is not None:
                raise begun.error
        except Exception as error:
            raise TransactionNotStarted(name) from error
        outcome, failure = TransactionOutcome.FAILED, None
        try:
            outcome, failure = await self._call(options, body)
        except BaseException as error:
            failure = error
        try:
            await self._handler.end_request(tc, outcome, failure, begun.state)
        except Exception as error:
            if failure is None:
                raise
            raise error from failure
        if failure is not None:
            raise failure

    async def _open(self, options: O) -> tuple[TransactionScope, bool]:
        outer = find_transaction(self._store.identity)
        if outer is not None:
            outer.check_not_inside_operation()
            outer.check_open()
            self._store.check_join(outer.root.options, options)
            return TransactionScope(outer.root, _current.get()), True
        async with _request_limit():
            native = await self._store.begin(options)
        return TransactionScope(_Root(self._store.identity, self._stream.name, native, options), _current.get()), False

    async def _call(self, options: O, body: TransactionBody) -> tuple[TransactionOutcome, BaseException | None]:
        name = self._stream.name
        try:
            scope, joined = await self._open(options)
        except Exception as error:
            refused = TransactionNotStarted(name)
            refused.__cause__ = error
            return TransactionOutcome.FAILED, refused
        caller_context = copy_context()
        token = _current.set(scope)
        try:
            decision = await body(caller_context, scope.seal)
        except BaseException as error:
            await self._finish(scope, joined, TransactionDecision.ROLLBACK)
            return TransactionOutcome.ROLLED_BACK, error
        finally:
            _current.reset(token)
        outcome, failure = await self._finish(scope, joined, decision)
        if decision is TransactionDecision.CONTINUE and failure is None:
            reason = request_context_error()
            failure = (asyncio.CancelledError(reason) if reason == "request cancelled"
                       else TimeoutError("transaction deadline exceeded"))
        return outcome, failure

    async def _finish(
        self, scope: TransactionScope, joined: bool, decision: TransactionDecision,
    ) -> tuple[TransactionOutcome, BaseException | None]:
        """Wait for the operation that is executing and refuse later ones."""
        scope.seal()
        root, interrupted = scope.root, None
        while True:
            try:
                await root.lock.acquire()
                break
            except asyncio.CancelledError as error:
                # The task of the caller ends now, so its connection must end too.
                interrupted = error
                root.failure = root.failure or error
                root.native.abort()
        try:
            if joined:
                return self._finish_joined(root, decision, interrupted)
            if decision is TransactionDecision.COMMIT and root.failure is None:
                return await self._commit(root.native)
            cancelled = await self._rollback(root.native)
            if interrupted or cancelled:
                return TransactionOutcome.ROLLED_BACK, interrupted or cancelled
            if decision is TransactionDecision.COMMIT:
                return TransactionOutcome.FAILED, self._aborted(root)
            return TransactionOutcome.ROLLED_BACK, None
        finally:
            root.lock.release()

    def _aborted(self, root: _Root) -> TransactionError:
        aborted = TransactionAborted(self._stream.name)
        aborted.__cause__ = root.failure
        return aborted

    def _finish_joined(
        self, root: _Root, decision: TransactionDecision, interrupted: BaseException | None,
    ) -> tuple[TransactionOutcome, BaseException | None]:
        if decision is not TransactionDecision.COMMIT:
            root.failure = root.failure or RuntimeError(f"nested Transaction {self._stream.name!r} was rolled back")
            return TransactionOutcome.ROLLED_BACK, interrupted
        if root.failure is not None:
            return TransactionOutcome.FAILED, interrupted or self._aborted(root)
        return TransactionOutcome.JOINED, None

    async def _commit(self, native: N) -> tuple[TransactionOutcome, BaseException | None]:
        try:
            async with asyncio.timeout(_END_TIMEOUT_SECONDS):
                await native.commit()
            return TransactionOutcome.COMMITTED, None
        except TransactionOutcomeUnknown as error:
            error.transaction = self._stream.name
            return TransactionOutcome.UNKNOWN, error
        except TransactionError as error:
            error.transaction = self._stream.name
            return TransactionOutcome.FAILED, error
        except BaseException as error:
            unknown = TransactionOutcomeUnknown(self._stream.name)
            if isinstance(error, Exception):
                unknown.__cause__ = error
                return TransactionOutcome.UNKNOWN, unknown
            # A cancelled task must stay cancelled; the cause tells the outcome.
            error.__cause__ = unknown
            return TransactionOutcome.UNKNOWN, error

    async def _rollback(self, native: N) -> asyncio.CancelledError | None:
        try:
            async with asyncio.timeout(_END_TIMEOUT_SECONDS):
                await native.rollback()
        except asyncio.CancelledError as error:
            return error
        except Exception as error:
            # The connection is closed, so the store rolls back by itself.
            self._stream.environment.log.warn(
                "Transaction rollback was not confirmed, the connection is closed",
                str_field("transaction", self._stream.name), err_field(error))
        return None


def make_transaction_endpoint[N: NativeTransaction, S, T, O](
    stream: TypedTransaction[T, Any], store: TransactionStore[N, O],
    options: Callable[[EndpointConfig], O], handler: TransactionHandler[S, T, O],
) -> TransactionEndpoint[T]:
    """Connect a store to a Transaction.

    ``options`` reads the current endpoint configuration for every call.
    """
    endpoint = _TransactionEndpoint(stream, store, options, handler)
    stream.set_transaction_endpoint(endpoint)
    return endpoint
