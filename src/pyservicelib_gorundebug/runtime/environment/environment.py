#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

from abc import ABC, abstractmethod
from collections.abc import Callable
import inspect
from typing import Optional, Protocol, runtime_checkable

from ..config import ServiceAppConfig, ServiceConfig
from ..context import Context
from .log import Logger, LogsEngine, err_field
from .metrics import Metrics, MetricsEngine
from .tracing import Tracing, TracingEngine


@runtime_checkable
class Lifecycle(Protocol):
    async def start(self, ctx: Context) -> None: ...
    async def stop(self, ctx: Context) -> None: ...


@runtime_checkable
class AdmissionLifecycle(Lifecycle, Protocol):
    """A component whose inbound admission stops before graph draining."""

    async def stop_admission(self, ctx: Context) -> None: ...


ConfigListener = Callable[[ServiceAppConfig], None]


class ServiceEnvironment(ABC):

    def register_config_listener(self, listener: ConfigListener) -> None:
        """Observe future accepted snapshots synchronously, for this service's lifetime."""
        if not callable(listener) or inspect.iscoroutinefunction(listener):
            raise TypeError("config listener must be a synchronous callable")
        if getattr(self, "_config_listeners_closed", False):
            raise RuntimeError("config listener registered after service stop")
        if not hasattr(self, "_config_listeners"):
            self._config_listeners: list[ConfigListener] = []
        self._config_listeners.append(listener)

    def _notify_config_listeners(self, config: ServiceAppConfig) -> None:
        if getattr(self, "_config_listeners_closed", False):
            return
        for listener in tuple(getattr(self, "_config_listeners", ())):
            try:
                listener(config)
            except Exception as error:
                self.log.error("config listener failed", err_field(error))

    def _close_config_listeners(self) -> None:
        self._config_listeners_closed = True
        self._config_listeners = []

    @property
    @abstractmethod
    def config(self) -> ServiceAppConfig:
        pass

    @property
    @abstractmethod
    def service_config(self) -> ServiceConfig:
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
    async def get_logs_engine(self, env: ServiceEnvironment) -> Optional[LogsEngine]:
        pass

    @abstractmethod
    async def get_metrics_engine(self, env: ServiceEnvironment) -> Optional[MetricsEngine]:
        pass

    async def get_tracing_engine(self, env: ServiceEnvironment) -> Optional[TracingEngine]:
        return None
