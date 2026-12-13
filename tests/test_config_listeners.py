import pytest
from pyservicelib_gorundebug.runtime.config import ServiceAppConfig
from pyservicelib_gorundebug.runtime.serviceapp import ServiceApp
from pyservicelib_gorundebug.runtime.environment import ConfigListenerFunctions, ConfigApplyContractError
from pyservicelib_gorundebug.runtime.environment.metrics import NoopMetrics
from .test_serviceapp_shutdown import RecordingLogger

class App(ServiceApp):
    @property
    def service_name(self): return "test"
    @property
    def metrics(self): return NoopMetrics()

def snapshot():
    return ServiceAppConfig(log_level="info", services=[], streams=[], links=[], types=[],
        data_connectors=[], endpoints=[], pools=[], settings={"name":"test"})

@pytest.mark.parametrize("throws", [False, True])
def test_verification_barrier_and_recovery(throws):
    app = App()
    app._log = RecordingLogger()
    initial, next_config = snapshot(), snapshot()
    app.set_config(initial)
    calls = []
    reject = True
    def verify(cfg):
        assert cfg is next_config and app.config is initial
        calls.append("verify:first")
        if reject:
            if throws: raise ValueError("bad")
            return ValueError("bad")
    def apply(cfg):
        assert cfg is next_config and app.config is cfg
        calls.append("apply:first")
    app.register_config_listener(ConfigListenerFunctions(verify, apply))
    def verify_last(cfg):
        calls.append("verify:last")
    def apply_last(cfg):
        calls.append("apply:last")
    app.register_config_listener(ConfigListenerFunctions(verify_last, apply_last))
    assert calls == []
    with pytest.raises(ValueError): app.reload_config(next_config)
    assert app.config is initial
    assert calls == ["verify:first", "verify:last"]
    calls.clear()
    reject = False
    app.reload_config(next_config)
    assert calls == ["verify:first", "verify:last", "apply:first", "apply:last"]
    app._close_config_listeners()
    with pytest.raises(RuntimeError): app.reload_config(initial)
    with pytest.raises(RuntimeError): app.register_config_listener(ConfigListenerFunctions(verify, apply))

def test_apply_failure_is_not_rejection():
    app = App(); app._log = RecordingLogger(); app.set_config(snapshot())
    def apply(cfg): raise ValueError("impossible")
    app.register_config_listener(ConfigListenerFunctions(lambda _: None, apply))
    with pytest.raises(ConfigApplyContractError): app.reload_config(snapshot())

def test_listener_must_be_synchronous():
    async def verify(cfg): pass
    with pytest.raises(TypeError): App().register_config_listener(ConfigListenerFunctions(verify, lambda _: None))

def test_business_environment_has_no_configuration_getters():
    from pyservicelib_gorundebug.runtime.environment.environment import ServiceEnvironment
    from pyservicelib_gorundebug.runtime.common import ServiceExecutionEnvironment
    assert not hasattr(ServiceEnvironment, "service_config")
    assert not hasattr(ServiceEnvironment, "config")
    assert not hasattr(ServiceEnvironment, "service_context")
    assert hasattr(ServiceExecutionEnvironment, "service_config")
    assert hasattr(ServiceExecutionEnvironment, "config")


def test_loaded_snapshot_keeps_generation_when_rebuilding_indexes():
    first = ServiceAppConfig.from_dict({"settings": {"name": "first"}})
    assert first is not None
    generation = first.generation
    assert generation > 0
    first.init_runtime_config()
    assert first.generation == generation
    assert first.model_copy(deep=True).generation == generation
    assert "_generation" not in first.model_dump()
    second = ServiceAppConfig.from_dict({"settings": {"name": "second"}})
    assert second is not None and second.generation > generation


def test_loaded_delay_config_exposes_duration_to_makers_and_listeners():
    from pyservicelib_gorundebug.runtime.config.stream_types import DelayStreamConfig
    from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
    cfg = ServiceAppConfig.from_dict({"settings": {"name": "delays"}, "streams": [
        {"id": 1, "idService": 1, "idSource": 0, "name": "pause", "type": 16, "duration": 0, "xPos": 0, "yPos": 0}]})
    assert cfg is not None
    stream = cfg.get_stream_config_by_id(1)
    assert stream.type == TransformationType.Delay
    assert DelayStreamConfig(stream).duration == 0
