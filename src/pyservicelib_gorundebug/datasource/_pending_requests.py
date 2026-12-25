"""Finds the request that waits for a pipeline result."""

from contextvars import ContextVar, Token
from typing import Any, Optional

from ..runtime.context.request import stream_id_from_context

# The requests this code runs for, innermost first: (owner, request, outer).
_bound_requests: ContextVar[Optional[tuple[Any, Any, Any]]] = ContextVar(
    "bound_requests", default=None
)


class PendingRequests[Q]:
    """The messages of one source endpoint that wait for a result.

    Several messages of one upstream request carry the same stream ID, so the ID
    alone does not identify a request. ``bind`` stores the request itself in the
    context, and a result finds exactly the request it belongs to. A reply which
    comes back through another transport has a new context: it is matched by the
    stream ID, provided that only one request waits with this ID.
    """

    def __init__(self) -> None:
        self._by_stream: dict[str, list[Q]] = {}

    def __len__(self) -> int:
        return sum(map(len, self._by_stream.values()))

    def bind(self, stream_id: str, request: Q) -> Token:
        """Register the request. Pass the returned token to ``remove``."""
        self._by_stream.setdefault(stream_id, []).append(request)
        return _bound_requests.set((self, request, _bound_requests.get()))

    def remove(self, stream_id: str, request: Q, token: Token) -> None:
        """Forget a finished request. Late results no longer find it."""
        remaining = [item for item in self._by_stream.get(stream_id, ()) if item is not request]
        if remaining:
            self._by_stream[stream_id] = remaining
        else:
            self._by_stream.pop(stream_id, None)
        _bound_requests.reset(token)

    def find(self, endpoint: Any) -> Optional[Q]:
        """Return the waiting request for a result, or None when there is none."""
        stream_id = stream_id_from_context()
        waiting = self._by_stream.get(stream_id or "", [])
        bound = _bound_requests.get()
        while bound is not None:
            owner, request, bound = bound
            if owner is self:
                return request if any(item is request for item in waiting) else None
        if len(waiting) > 1:
            endpoint.environment.log.error(
                f"{endpoint.name}: result cannot be matched: "
                f"{len(waiting)} requests wait with the same stream ID {stream_id}"
            )
        return waiting[0] if len(waiting) == 1 else None
