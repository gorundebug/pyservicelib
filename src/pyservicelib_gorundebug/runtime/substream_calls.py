#  Copyright (c) 2026 Sergey Alexeev
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.
"""SubStream calls declared by the function makers of one graph."""

from __future__ import annotations

from collections.abc import Container, Iterable
from dataclasses import dataclass
from typing import Protocol

from ..api.models.endpoint import Endpoint
from ..api.models.stream import Stream
from ..api.models.transformation_type import TransformationType
from .config import StreamConfig


# Entries that business code may call.
_ENTRIES = (TransformationType.SubStream, TransformationType.Transaction)


class SubStreamConfiguration(Protocol):
    @property
    def id(self) -> int: ...
    @property
    def name(self) -> str: ...


class SubStreamEntry(Protocol):
    """A callable SubStream or Transaction returned by an accessor of the generated service."""

    @property
    def config(self) -> SubStreamConfiguration: ...


@dataclass(frozen=True, slots=True)
class GraphStream:
    id: int
    name: str


class SubStreamCalls:
    """Collects registrations and validates them once the graph is complete."""

    def __init__(self) -> None:
        self._calls: list[tuple[GraphStream, GraphStream]] = []
        self._failures: list[str] = []
        self._finished = False

    def register(self, caller: GraphStream | None, entry: SubStreamEntry) -> None:
        if self._finished:
            raise RuntimeError("SubStream call registered after the graph was built")
        if caller is None:
            self._failures.append(
                "register_substream_call needs the environment passed to a function maker: "
                "the service environment has no calling stream"
            )
            return
        if entry is None:
            self._failures.append(f'stream "{caller.name}" registers a call without a SubStream')
            return
        call = (caller, GraphStream(entry.config.id, entry.config.name))
        if any(known[0].id == caller.id and known[1].id == call[1].id for known in self._calls):
            self._failures.append(
                f'stream "{caller.name}" registers the call of SubStream "{call[1].name}" twice'
            )
            return
        self._calls.append(call)

    def finish(self, configs: Iterable[StreamConfig], registered: Container[int]) -> None:
        """Close the registration and reject calls the graph cannot contain."""
        self._finished = True
        streams = {config.id: config for config in configs if config.id in registered}
        failures = list(self._failures)
        for caller, entry in self._calls:
            if caller.id not in streams:
                failures.append(
                    f'stream "{caller.name}" that calls SubStream "{entry.name}" is not in the graph'
                )
            config = streams.get(entry.id)
            if config is None or config.type not in _ENTRIES:
                failures.append(
                    f'stream "{caller.name}" calls "{entry.name}", which is not a SubStream or a Transaction of this graph'
                )
        if not failures:
            cycle = self._cycle(streams)
            if cycle is not None:
                failures.append("SubStream calls form a cycle: " + " -> ".join(cycle))
        if failures:
            raise ValueError("invalid SubStream calls: " + "; ".join(failures))

    def _cycle(self, streams: dict[int, StreamConfig]) -> list[str] | None:
        consumers: dict[int, list[int]] = {}
        for config in streams.values():
            for source in (config.id_source, *(config.id_sources or ())):
                # The error output of a stream has the negated ID of that stream.
                consumers.setdefault(abs(source), []).append(config.id)
        by_caller: dict[int, list[GraphStream]] = {}
        for caller, entry in self._calls:
            by_caller.setdefault(caller.id, []).append(entry)

        def called(entry: GraphStream) -> list[GraphStream]:
            # The body of an entry ends at another entry or an Input: the link
            # that returns the result to the entry is not a call.
            # The endpoint function of a Transaction runs as part of its call.
            result = list(by_caller.get(entry.id, ()))
            visited: set[int] = set()
            pending = list(consumers.get(entry.id, ()))
            while pending:
                current = pending.pop()
                if current in visited:
                    continue
                visited.add(current)
                if streams[current].type in (*_ENTRIES, TransformationType.Input):
                    continue
                result.extend(by_caller.get(current, ()))
                pending.extend(consumers.get(current, ()))
            return result

        done: set[int] = set()

        def visit(entry: GraphStream, active: list[GraphStream]) -> list[str] | None:
            for index, previous in enumerate(active):
                if previous.id == entry.id:
                    return [step.name for step in active[index:]] + [entry.name]
            if entry.id in done:
                return None
            for following in called(entry):
                cycle = visit(following, [*active, entry])
                if cycle is not None:
                    return cycle
            done.add(entry.id)
            return None

        for _, entry in self._calls:
            cycle = visit(entry, [])
            if cycle is not None:
                return cycle
        return None

    def add_to_graph(self, streams: list[Stream], endpoints: list[Endpoint]) -> None:
        """Write the calls into the exported graph.

        The function behind a stream with an endpoint belongs to that endpoint.
        """
        owners: dict[int, Endpoint] = {endpoint.id: endpoint for endpoint in endpoints}
        by_id = {stream.id: stream for stream in streams}
        for caller, entry in self._calls:
            stream = by_id.get(caller.id)
            if stream is None:
                continue
            owner = stream if stream.id_endpoint is None else owners.get(stream.id_endpoint)
            if owner is not None and entry.id not in (owner.id_calls or []):
                owner.id_calls = [*(owner.id_calls or []), entry.id]
