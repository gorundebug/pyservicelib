from types import SimpleNamespace

import pytest
import yaml

from pyservicelib_gorundebug.api.models.transformation_type import TransformationType as Type
from pyservicelib_gorundebug.runtime.config import config_to_stream_app
from pyservicelib_gorundebug.runtime.config.app_to_yaml import app_to_yaml
from pyservicelib_gorundebug.runtime.config.query import QueryEndpointConfig

from .test_substream_calls import App, call, stream
from .transaction_bench import BenchEnvironment, make_transaction


async def body(value, out):
    await out.out(value)


def bind(entry, handler):
    entry.set_transaction_endpoint(object())


def transaction(**options):
    env = BenchEnvironment()
    entry, _ = make_transaction(env, "Save", body, bind, **options)
    return env, entry


def test_options_reach_the_status_document():
    env, entry = transaction(isolationLevel="Serializable", readOnly=True)
    endpoint = env.config.get_endpoint_config_by_id(entry.endpoint_id)
    assert (endpoint.isolation_level, endpoint.read_only) == ("Serializable", True)
    app = config_to_stream_app(env.config.config)
    document = yaml.safe_load(app_to_yaml(app))
    connector = next(iter(document["dataConnectors"].values()))
    written = next(iter(connector["endpoints"].values()))
    assert {key: written[key] for key in ("queryOperation", "isolationLevel", "readOnly")} == {
        "queryOperation": "Transaction", "isolationLevel": "Serializable", "readOnly": True}
    assert "fetchSize" not in written


@pytest.mark.parametrize("fields,message", [
    ({"queryOperation": "Rows", "readOnly": True}, "transaction options"),
    ({"queryOperation": "Execute", "isolationLevel": "Serializable"}, "transaction options"),
    ({"queryOperation": "Transaction", "isolationLevel": "Snapshot"}, "isolationLevel"),
])
def test_invalid_options(fields, message):
    env, _ = transaction()
    with pytest.raises(ValueError, match=message):
        env.config.config.endpoints.append(QueryEndpointConfig(
            id=9, name="Other", idDataConnector=1, functionName="Other", **fields))
        env.config.config.init_runtime_config()


def test_calls_accept_a_transaction_and_find_its_cycles():
    inp, save, step = stream(1, "Orders", Type.Input), stream(2, "Save", Type.Transaction, 3), stream(3, "Write", Type.Statement, 2)

    class Graph(App):
        config = SimpleNamespace(streams=[inp, save, step])

    def graph():
        result = Graph()
        result._streams = {item.id: object() for item in (inp, save, step)}
        return result

    valid = graph()
    call(valid, inp, save)
    valid._finish_substream_calls()
    for caller in (step, save):
        cyclic = graph()
        call(cyclic, caller, save)
        with pytest.raises(ValueError, match="Save -> Save"):
            cyclic._finish_substream_calls()


def test_metrics_are_labelled_by_statement():
    from pyservicelib_gorundebug.dataquery.metrics import _scope
    seen = []
    metrics = SimpleNamespace(scope=lambda name, labels: seen.append((name, labels)))
    _scope(SimpleNamespace(environment=SimpleNamespace(metrics=metrics), endpoint_id=None, name="Insert",
                           config=SimpleNamespace(query_operation="Execute")))
    assert seen == [("dataquery_statement", {"statement": "Insert", "operation": "Execute"})]


def test_an_incomplete_transaction_is_not_built():
    env = BenchEnvironment()
    with pytest.raises(ValueError, match="an endpoint"):
        make_transaction(env, "Save", body, lambda *_: None)
