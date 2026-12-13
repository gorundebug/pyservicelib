import pytest

from pyservicelib_gorundebug.runtime.config import ServiceAppConfig
from pyservicelib_gorundebug.runtime.serviceapp import ServiceApp
from .test_serviceapp_shutdown import RecordingLogger


def snapshot() -> ServiceAppConfig:
    return ServiceAppConfig(
        log_level="info", services=[], streams=[], links=[], types=[],
        data_connectors=[], endpoints=[], pools=[], settings={"name": "listener-test"},
    )


def test_listeners_observe_installed_config_and_stop_with_service() -> None:
    app = ServiceApp()
    app._log = RecordingLogger()
    initial, next_config = snapshot(), snapshot()
    app.set_config(initial)
    calls = []

    def first(config: ServiceAppConfig) -> None:
        assert config is next_config
        assert app.config is config
        calls.append("first")
        app.register_config_listener(lambda _: calls.append("late"))

    def broken(_: ServiceAppConfig) -> None:
        raise RuntimeError("observer failure")

    app.register_config_listener(first)
    app.register_config_listener(broken)
    app.register_config_listener(lambda _: calls.append("last"))
    assert calls == []
    assert app.config is initial
    app.reload_config(next_config)
    assert calls == ["first", "last"]
    assert len(app._log.records) == 1
    calls.clear()
    app.reload_config(next_config)
    assert calls == ["first", "last", "late"]
    app._close_config_listeners()
    calls.clear()
    app.reload_config(initial)
    assert calls == []
    with pytest.raises(RuntimeError, match="after service stop"):
        app.register_config_listener(first)


def test_listener_must_be_synchronous() -> None:
    async def asynchronous(_: ServiceAppConfig) -> None:
        pass

    with pytest.raises(TypeError, match="synchronous"):
        ServiceApp().register_config_listener(asynchronous)


def test_business_environment_has_no_configuration_getters():
    from pyservicelib_gorundebug.runtime.environment.environment import ServiceEnvironment
    from pyservicelib_gorundebug.runtime.common import ServiceExecutionEnvironment
    assert not hasattr(ServiceEnvironment, "service_config")
    assert not hasattr(ServiceEnvironment, "config")
    assert not hasattr(ServiceEnvironment, "service_context")
    assert hasattr(ServiceExecutionEnvironment, "service_config")
    assert hasattr(ServiceExecutionEnvironment, "config")
