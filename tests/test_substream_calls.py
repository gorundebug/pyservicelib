# Copyright (c) 2026 Sergey Alexeev
# Licensed under the MIT License. See LICENSE for details.

from types import SimpleNamespace

import pytest

from pyservicelib_gorundebug.api.models.endpoint import Endpoint
from pyservicelib_gorundebug.api.models.stream import Stream as ApiStream
from pyservicelib_gorundebug.api.models.transformation_type import TransformationType as Type
from pyservicelib_gorundebug.runtime.environment import config_listener_environment
from pyservicelib_gorundebug.runtime.serviceapp import ServiceApp


def stream(id, name, type, source=0, sources=None):
    return SimpleNamespace(id=id, name=name, type=type, id_source=source, id_sources=sources)


ORDERS = stream(1, "Orders", Type.Input)
DECIDE = stream(2, "Decide", Type.Map, 1)
SEARCH = stream(3, "Search", Type.SubStream, 4)
SEARCH_STEP = stream(4, "Search Step", Type.Map, 3)
PRICE = stream(5, "Price", Type.SubStream, 6)
PRICE_STEP = stream(6, "Price Step", Type.Map, 5)
RECOVER = stream(7, "Recover", Type.Map, -4)
STREAMS = [ORDERS, DECIDE, SEARCH, SEARCH_STEP, PRICE, PRICE_STEP, RECOVER]
ENDPOINT = SimpleNamespace(id=40, name="Create Order")


class App(ServiceApp):
    @property
    def config(self):
        return SimpleNamespace(streams=STREAMS)


def app():
    result = App()
    result._streams = {config.id: object() for config in STREAMS}
    return result


def entry(config):
    return SimpleNamespace(config=config)


def call(owner, caller, target):
    config_listener_environment(owner, "stream", caller, 0).register_substream_call(entry(target))


def test_calls_are_attributed_to_streams_and_exported():
    owner = app()
    call(owner, DECIDE, SEARCH)
    call(owner, SEARCH_STEP, PRICE)
    config_listener_environment(owner, "endpoint", ENDPOINT, 0, stream=ORDERS).register_substream_call(entry(SEARCH))
    owner._finish_substream_calls()
    streams = [ApiStream.model_construct(id=1, id_endpoint=40), ApiStream.model_construct(id=2), ApiStream.model_construct(id=4)]
    endpoints = [Endpoint.model_construct(id=40)]
    owner._graph_substream_calls().add_to_graph(streams, endpoints)
    assert [item.id_calls for item in streams] == [None, [3], [5]]
    assert endpoints[0].id_calls == [3]


@pytest.mark.parametrize("calls, message", [
    ([(DECIDE, SEARCH), (DECIDE, SEARCH)], '"Decide" registers the call of SubStream "Search" twice'),
    ([(DECIDE, SEARCH_STEP)], '"Search Step", which is not a SubStream'),
    ([(DECIDE, stream(90, "Other", Type.SubStream))], '"Other", which is not a SubStream'),
    ([(stream(91, "Ghost", Type.Map), SEARCH)], '"Ghost" that calls SubStream "Search" is not in the graph'),
    ([(SEARCH_STEP, SEARCH)], "cycle: Search -> Search"),
    ([(SEARCH_STEP, PRICE), (PRICE_STEP, SEARCH)], "cycle: Price -> Search -> Price"),
    ([(RECOVER, SEARCH)], "cycle: Search -> Search"),
])
def test_mistakes_stop_the_startup(calls, message):
    owner = app()
    for caller, target in calls:
        call(owner, caller, target)
    with pytest.raises(ValueError, match=message):
        owner._finish_substream_calls()


def test_service_environment_and_missing_entry_are_reported():
    owner = app()
    owner.register_substream_call(entry(SEARCH))
    config_listener_environment(owner, "stream", DECIDE, 0).register_substream_call(None)
    with pytest.raises(ValueError, match='function maker.*"Decide" registers a call without a SubStream'):
        owner._finish_substream_calls()


def test_registration_after_the_graph_is_built_is_an_error():
    owner = app()
    owner._finish_substream_calls()
    with pytest.raises(RuntimeError, match="after the graph was built"):
        call(owner, DECIDE, SEARCH)


def test_maker_environment_exposes_generated_accessors():
    class Generated(App):
        def get_search_substream(self):
            return SEARCH

    assert config_listener_environment(Generated(), "stream", DECIDE, 0).get_search_substream() is SEARCH
