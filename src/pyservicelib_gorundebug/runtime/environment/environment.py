#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

from abc import ABC, abstractmethod
from collections.abc import Callable
import inspect
from dataclasses import dataclass
from threading import RLock
from typing import Optional, Protocol, runtime_checkable

from ..config import ServiceAppConfig, ServiceConfig
from ..context import Context
from ..substream_calls import GraphStream, SubStreamCalls, SubStreamEntry
from .log import Logger, LogsEngine, err_field, str_field, int_field
from .metrics import Metrics, MetricsEngine, MetricsScope, Int64Gauge
from .tracing import Tracing, TracingEngine


@runtime_checkable
class Lifecycle(Protocol):
    async def start(self, ctx: Context) -> None: ...
    async def stop(self, ctx: Context) -> None: ...


@runtime_checkable
class AdmissionLifecycle(Lifecycle, Protocol):
    """A component whose inbound admission stops before graph draining."""

    async def stop_admission(self, ctx: Context) -> None: ...


# Mandatory two-phase target: docs/config-listener-contract.md.
# Verify is pure; apply repeats deterministic parsing and publishes node state.
# See the registration method for the mandatory contract.
class ConfigListener(Protocol):
    def verify_config(self, config: ServiceAppConfig) -> Exception | None: ...
    def apply_config(self, config: ServiceAppConfig) -> None: ...


@dataclass(frozen=True)
class ConfigListenerFunctions:
    verify_config: Callable[[ServiceAppConfig], Exception | None]
    apply_config: Callable[[ServiceAppConfig], None]


class ConfigApplyContractError(BaseException):
    """Fatal listener contract violation, not a rejected configuration."""


@dataclass(frozen=True)
class ConfigListenerIdentity:
    kind: str
    id: int
    name: str
    generation: int = 0


@dataclass
class _Listener:
    callback: ConfigListener
    identity: ConfigListenerIdentity
    index: int
    scope: MetricsScope
    observed: Int64Gauge
    applied: Int64Gauge



class ServiceEnvironment(ABC):

    def register_config_listener(self, listener: ConfigListener) -> None:
        """Register a synchronous service-lifetime listener; no initial replay.
        VerifyConfig is pure: validate without active-state mutation, external resource
        creation or retained preparation. All listeners verify before any apply;
        any verification error/panic rejects the candidate without application.
        ApplyConfig receives the same immutable candidate and may repeat deterministic
        parsing. It has no error return and must not fail. The developer owns atomic
        publication within the node and resource lifetimes. No cleanup/rollback hooks
        or request-wide generation consistency are provided. Never silently ignore an
        unexpected apply failure; it is a programming contract violation.
        Example (parse_settings is pure; state.store synchronizes readers):
            def verify(cfg):
                try: parse_settings(cfg)
                except ValueError as error: return error
                return None
            def apply(cfg):
                state.store(parse_settings(cfg))  # unexpected errors must propagate
            env.register_config_listener(ConfigListenerFunctions(verify, apply))
        See docs/config-listener-contract.md.
        """
        self._register_config_listener(listener)

    def register_substream_call(self, entry: SubStreamEntry) -> None:
        """Declare that the function built by this maker calls a SubStream or a Transaction.

        Use the environment that the maker received: it knows the calling
        stream. Pass the value returned by the service accessor, next to the
        place that puts it into the Dependencies of the function. The graph is
        validated when it is complete; a mistake stops the startup.
        """
        self._register_substream_call(None, entry)

    def _register_substream_call(self, caller: GraphStream | None, entry: SubStreamEntry) -> None:
        """SDK-only registration; the maker environment supplies the stream."""
        self._graph_substream_calls().register(caller, entry)

    def _graph_substream_calls(self) -> SubStreamCalls:
        calls: SubStreamCalls = self.__dict__.setdefault("_substream_calls", SubStreamCalls())
        return calls

    def _register_config_listener(self, listener: ConfigListener, identity: ConfigListenerIdentity | None = None) -> None:
        """SDK-only registration; maker scope supplies the node identity."""
        for name in ("verify_config", "apply_config"):
            callback = getattr(listener, name, None)
            if not callable(callback) or inspect.iscoroutinefunction(callback):
                raise TypeError("config listener requires synchronous verify_config and apply_config")
        with self._config_listener_lock:
            if getattr(self, "_config_listeners_closed", False):
                raise RuntimeError("config listener registered after service stop")
            if not hasattr(self, "_config_listeners"):
                self._config_listeners: list[_Listener] = []
            identity = identity or ConfigListenerIdentity("service", 0, self.service_name, self.config.generation)
            index = sum(e.identity.kind == identity.kind and e.identity.id == identity.id for e in self._config_listeners)
            scope = self.metrics.scope("service", {"service": self.service_name, "node_kind": identity.kind,
                "node": identity.name, "node_id": str(identity.id), "listener": str(index)})
            observed = scope.gauge("config_listener_observed_generation", "Latest verified generation", {})
            applied = scope.gauge("config_listener_applied_generation", "Last applied generation", {})
            observed.set(identity.generation)
            applied.set(identity.generation)
            self._config_listeners.append(_Listener(listener, identity, index, scope, observed, applied))

    def _listener_failure(self, entry: _Listener, config: ServiceAppConfig, phase: str, event: str, error: BaseException) -> None:
        entry.scope.counter("config_listener_updates_total", "Configuration listener outcomes", {"phase": phase, "event": event}).inc()
        self.log.error("configuration listener failure", str_field("phase", phase),
            str_field("node", entry.identity.name), str_field("node_kind", entry.identity.kind),
            int_field("node_id", entry.identity.id), int_field("listener", entry.index),
            int_field("generation", config.generation), err_field(error))

    def _verify_config_listeners(self, config: ServiceAppConfig) -> tuple[_Listener, ...]:
        listeners = tuple(getattr(self, "_config_listeners", ()))
        failed = False
        for entry in listeners:
            entry.observed.set(config.generation)
            try:
                error = entry.callback.verify_config(config)
                if error is not None and not isinstance(error, Exception):
                    raise TypeError("verify_config must return an exception or None synchronously")
            except Exception as panic:
                failed = True
                self._listener_failure(entry, config, "verify", "panic", panic)
            else:
                if error is not None:
                    failed = True
                    self._listener_failure(entry, config, "verify", "error", error)
        if failed:
            raise ValueError("configuration verification rejected candidate")
        return listeners

    def _apply_config_listeners(self, listeners: tuple[_Listener, ...], config: ServiceAppConfig) -> None:
        for entry in listeners:
            try:
                if entry.callback.apply_config(config) is not None:
                    raise TypeError("apply_config must return None synchronously")
            except Exception as error:
                self._listener_failure(entry, config, "apply", "panic", error)
                raise ConfigApplyContractError("ApplyConfig violated its contract") from error
        for entry in listeners:
            entry.applied.set(config.generation)
            entry.scope.counter("config_listener_updates_total", "Configuration listener outcomes", {"phase": "apply", "event": "success"}).inc()

    def _close_config_listeners(self) -> None:
        with self._config_listener_lock:
            self._config_listeners_closed = True
            self._config_listeners = []

    @property
    @abstractmethod
    def service_name(self) -> str:
        pass

    @property
    @abstractmethod
    def log(self) -> Logger:
        pass

    @property
    @abstractmethod
    def metrics(self) -> Metrics:
        pass

    @property
    @abstractmethod
    def tracing(self) -> Optional[Tracing]:
        pass

    @property
    @abstractmethod
    def service_dependency(self) -> Optional["ServiceDependency"]:
        pass


class ServiceDependency(ABC):

    @abstractmethod
    async def get_logs_engine(self, config: ServiceConfig, env: ServiceEnvironment) -> Optional[LogsEngine]:
        pass

    @abstractmethod
    async def get_metrics_engine(self, config: ServiceConfig, env: ServiceEnvironment) -> Optional[MetricsEngine]:
        pass

    async def get_tracing_engine(self, config: ServiceConfig, env: ServiceEnvironment) -> Optional[TracingEngine]:
        return None


class _MakerEnvironment(ServiceEnvironment):
    def __init__(self, owner: ServiceEnvironment, identity: ConfigListenerIdentity, caller: GraphStream | None):
        self._owner, self._identity, self._caller = owner, identity, caller
        # A Workflow maker has no service object: it takes the generated
        # SubStream accessors from its environment.
        for name in dir(type(owner)):
            if name.startswith("get_") and name.endswith("_substream"):
                setattr(self, name, getattr(owner, name))

    def register_config_listener(self, listener: ConfigListener) -> None:
        self._owner._register_config_listener(listener, self._identity)

    def register_substream_call(self, entry: SubStreamEntry) -> None:
        self._owner._register_substream_call(self._caller, entry)

    @property
    def service_name(self): return self._owner.service_name
    @property
    def log(self): return self._owner.log
    @property
    def metrics(self): return self._owner.metrics
    @property
    def tracing(self): return self._owner.tracing
    @property
    def service_dependency(self): return self._owner.service_dependency


def config_listener_environment(owner: ServiceEnvironment, kind: str, config, generation: int, *, stream=None) -> ServiceEnvironment:
    """Bind a maker to its node.

    Listeners belong to the stream or endpoint in config. SubStream calls belong
    to the stream the maker serves: the maker of an endpoint function passes it
    separately because several streams can share an endpoint.
    """
    if stream is None and kind == "stream":
        stream = config
    caller = None if stream is None else GraphStream(stream.id, stream.name)
    return _MakerEnvironment(owner, ConfigListenerIdentity(kind, config.id, config.name, generation), caller)
