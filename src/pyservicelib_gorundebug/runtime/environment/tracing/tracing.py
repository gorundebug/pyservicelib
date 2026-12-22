#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

from abc import ABC, abstractmethod
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from types import TracebackType
from typing import TYPE_CHECKING, ContextManager, Iterator, Mapping, MutableMapping, Optional, Protocol

if TYPE_CHECKING:
    from ...config.config import EndpointConfig

type AttributeValue = str | int | float | bool


class TracedStream(Protocol):
    @property
    def trace_attributes(self) -> tuple["Attribute", ...]: ...


class EndpointConfigLookup(Protocol):
    def get_endpoint_config_by_id(self, endpoint_id: int) -> "EndpointConfig": ...


class EndpointTracingEnvironment(Protocol):
    @property
    def config(self) -> EndpointConfigLookup: ...


# ── Attribute ─────────────────────────────────────────────────────────────────

@dataclass(frozen=True, slots=True)
class Attribute:
    key: str
    value: AttributeValue


def string_attr(key: str, value: str) -> Attribute:
    return Attribute(key=key, value=value)


def int64_attr(key: str, value: int) -> Attribute:
    return Attribute(key=key, value=value)


def float64_attr(key: str, value: float) -> Attribute:
    return Attribute(key=key, value=value)


def bool_attr(key: str, value: bool) -> Attribute:
    return Attribute(key=key, value=value)


# ── SpanContext ───────────────────────────────────────────────────────────────

@dataclass(frozen=True, slots=True)
class SpanContext:
    trace_id: str = ''
    span_id: str = ''
    is_valid: bool = False


NOOP_SPAN_CONTEXT = SpanContext()


# ── StatusCode ────────────────────────────────────────────────────────────────

class StatusCode:
    UNSET = 0
    OK = 1
    ERROR = 2


# ── Span ──────────────────────────────────────────────────────────────────────

class Span(ABC):
    @abstractmethod
    def end(self) -> None: ...

    @abstractmethod
    def set_attributes(self, *attrs: Attribute) -> None: ...

    @abstractmethod
    def record_error(self, err: Exception) -> None: ...

    @abstractmethod
    def set_status(self, code: int, description: str) -> None: ...

    @abstractmethod
    def add_event(self, name: str, *attrs: Attribute) -> None: ...

    @abstractmethod
    def span_context(self) -> SpanContext: ...

    def scoped(self) -> ContextManager["Span"]:
        """Set this span as the current span for the duration of the block.
        Child spans created within the block will be linked to this span."""
        return nullcontext(self)


# ── Noop span ─────────────────────────────────────────────────────────────────

class _NoopSpan(Span):
    def end(self) -> None: pass
    def set_attributes(self, *attrs: Attribute) -> None: pass
    def record_error(self, err: Exception) -> None: pass
    def set_status(self, code: int, description: str) -> None: pass
    def add_event(self, name: str, *attrs: Attribute) -> None: pass
    def span_context(self) -> SpanContext: return NOOP_SPAN_CONTEXT

    # A noop span is immutable and can safely act as its own context manager.
    # This avoids allocating a contextlib generator on every unsampled stream
    # hop, which is the normal production path when trace sampling is disabled.
    def scoped(self) -> ContextManager[Span]:
        return self

    def __enter__(self) -> "_NoopSpan":
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None) -> None:
        pass


NOOP_SPAN: Span = _NoopSpan()


# ── Tracer ────────────────────────────────────────────────────────────────────

class Tracer(ABC):
    @abstractmethod
    def start(self, span_name: str, *attrs: Attribute) -> tuple[None, Span]: ...


# ── Tracing ───────────────────────────────────────────────────────────────────

class Tracing(ABC):
    @abstractmethod
    def tracer(self, name: str) -> Tracer: ...

    @contextmanager
    def extract(self, carrier: Mapping[str, str]) -> Iterator[bool]:
        """Activate a remote transport context and yield whether it is sampled."""
        del carrier
        yield False

    def inject(self, carrier: MutableMapping[str, str]) -> None:
        """Inject the current span context into a transport carrier."""
        del carrier


# ── TracingEngine ─────────────────────────────────────────────────────────────

class TracingEngine(ABC):
    @property
    @abstractmethod
    def tracing(self) -> Tracing: ...

    async def shutdown(self) -> None:
        pass


# ── Context sampling ──────────────────────────────────────────────────────────

_sampling_var: ContextVar[bool] = ContextVar('_tracing_sampling', default=False)


def enable_sampling() -> None:
    """Mark the current coroutine context for tracing."""
    _sampling_var.set(True)


@contextmanager
def sampling_scope(enabled: bool) -> Iterator[None]:
    token = _sampling_var.set(enabled)
    try:
        yield
    finally:
        _sampling_var.reset(token)


def sampling_enabled() -> bool:
    """Return True if the current coroutine context has tracing enabled."""
    return recording_enabled() and _sampling_var.get()


def sampling_requested_by_carrier(carrier: Mapping[str, str]) -> bool:
    """Return whether x-trace or a sampled W3C traceparent requests tracing."""
    if carrier.get("x-trace"):
        return True
    parts = carrier.get("traceparent", "").split("-")
    if len(parts) != 4 or len(parts[3]) != 2:
        return False
    try:
        return bool(int(parts[3], 16) & 1)
    except ValueError:
        return False


def data_source_endpoint_tracing_enabled(environment: EndpointTracingEnvironment, endpoint_id: int) -> bool:
    """Read the current reloadable source-endpoint tracing policy."""
    from ...config.endpoint_types import TemporalEndpointConfig
    from ....api.models.temporal_execution_type import TemporalExecutionType

    endpoint = environment.config.get_endpoint_config_by_id(endpoint_id)
    if isinstance(endpoint, TemporalEndpointConfig) and endpoint.temporal_execution_type == TemporalExecutionType.ACTIVITY:
        return False
    return bool(endpoint.tracing_enabled)


# ── Helpers ───────────────────────────────────────────────────────────────────

def start_span(tracer: Optional[Tracer], operation: str, *attrs: Attribute) -> tuple[None, Span]:
    """Start a span. Returns (ctx, noop_span) when tracer is None or sampling is off."""
    if tracer is None or not sampling_enabled():
        return None, NOOP_SPAN
    return tracer.start(operation, *attrs)


def start_stream_span(tracer: Optional[Tracer], operation: str, stream: TracedStream) -> tuple[None, Span]:
    """Start an operator span using the stream's precomputed immutable attributes."""
    if tracer is None or not sampling_enabled():
        return None, NOOP_SPAN
    return tracer.start(operation, *stream.trace_attributes)


def start_endpoint_span(
    tracer: Optional[Tracer],
    operation: str,
    stream_name: str,
    endpoint_name: str,
    attr1_key: Optional[str] = None,
    attr1_value: str = "",
    attr2_key: Optional[str] = None,
    attr2_value: str = "",
    *,
    pipeline_name: Optional[str] = None,
    component_name: Optional[str] = None,
) -> tuple[None, Span]:
    """Start a transport span; fixed arguments avoid packing a variadic tuple."""
    if tracer is None or not sampling_enabled():
        return None, NOOP_SPAN
    attrs = [string_attr("stream", stream_name), string_attr("endpoint", endpoint_name)]
    if pipeline_name is not None:
        attrs.append(string_attr("pipeline", pipeline_name))
    if component_name is not None:
        attrs.append(string_attr("component", component_name))
    if attr1_key is not None or attr2_key is not None:
        attrs.append(string_attr(attr1_key or "", attr1_value))
    if attr2_key is not None:
        attrs.append(string_attr(attr2_key, attr2_value))
    return tracer.start(operation, *attrs)


def span_event(span: Optional[Span], name: str, *attrs: Attribute) -> None:
    if span is not None and span is not NOOP_SPAN:
        span.add_event(name, *attrs)


def span_error(span: Optional[Span], err: Exception) -> None:
    if span is not None and span is not NOOP_SPAN:
        span.record_error(err)
        span.set_status(StatusCode.ERROR, str(err))


def span_attrs(span: Optional[Span], *attrs: Attribute) -> None:
    if span is not None and span is not NOOP_SPAN:
        span.set_attributes(*attrs)
from ...execution_policy import recording_enabled
