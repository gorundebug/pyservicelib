import unittest
from pyservicelib_gorundebug.runtime.config.properties import Properties, PropertyError
from pyservicelib_gorundebug.runtime.config.config import EndpointConfig


class TypedPropertiesTests(unittest.TestCase):
    def test_typed_nested_values_and_duration(self):
        raw = {'large': 2**64-1, 'custom': {'sequence': [True, None, 3, 'hello'], 'delay': '250us'}, 'millis': 0.125}
        properties = Properties(raw)
        raw['large'] = 1
        self.assertEqual(properties.uint64('large'), 2**64-1)
        self.assertIsNone(properties.int('missing'))
        nested = properties.object('custom')
        self.assertEqual(nested.duration('delay'), 250000)
        self.assertEqual(properties.duration('millis'), 125000)
        sequence = nested.array('sequence')
        self.assertTrue(sequence[0].bool())
        self.assertTrue(sequence[1].is_null())
        with self.assertRaisesRegex(PropertyError, r'custom.sequence\[3\]'):
            sequence[3].int()

    def test_invalid_is_not_missing(self):
        properties = Properties({'null': None, 'fraction': 1.5, 'negative': -1, 'quoted': '12', 'overflow': 256, 'tooFine': '0.1ns'})
        self.assertTrue(properties.has('null'))
        self.assertTrue(properties.is_null('null'))
        for method, key in [('int', 'null'), ('int', 'fraction'), ('uint', 'negative'), ('int', 'quoted'), ('uint8', 'overflow'), ('duration', 'tooFine')]:
            with self.assertRaises(PropertyError):
                getattr(properties, method)(key)

    def test_model_preserves_unknown_keys(self):
        record = EndpointConfig.from_dict({'id': 7, 'name': 'endpoint', 'idDataConnector': 1, 'functionName': 'Receive', 'unknown': {'delay': '100ns'}})
        self.assertEqual(record.properties.object('unknown').duration('delay'), 100)
        restored = EndpointConfig.model_validate(record.model_dump(by_alias=True))
        self.assertEqual(restored.properties.object('unknown').duration('delay'), 100)


def test_temporal_snapshot_preserves_properties_through_json():
    import json
    from types import SimpleNamespace
    from pyservicelib_gorundebug.runtime.config import ServiceAppConfig
    from pyservicelib_gorundebug.datasource.temporal.connector import Connector
    config = ServiceAppConfig.from_dict({
        "settings": {"name": "snapshot"},
        "RootKey": {"Large": 2**64 - 1, "nullable": None},
        "endpoints": [{"id": 7, "name": "tick", "idDataConnector": 1,
                       "functionName": "Receive", "CustomDelay": "250us"}],
    })
    connector = SimpleNamespace(_environment=SimpleNamespace(config=config))
    wire = Connector._runtime_config_snapshot(connector)
    restored = ServiceAppConfig.from_dict(json.loads(json.dumps(wire)))
    assert restored.properties.object("RootKey").uint64("Large") == 2**64 - 1
    assert restored.properties.object("RootKey").is_null("nullable")
    assert restored.endpoints[0].properties.duration("CustomDelay") == 250000
