from typing import Any

import yaml

from pyservicelib_gorundebug.api.models.call_semantics import CallSemantics
from pyservicelib_gorundebug.api.models.data_connector import DataConnector
from pyservicelib_gorundebug.api.models.data_connector_type import DataConnectorType
from pyservicelib_gorundebug.api.models.endpoint import Endpoint
from pyservicelib_gorundebug.api.models.kubernetes_workload_type import KubernetesWorkloadType
from pyservicelib_gorundebug.api.models.programming_language import ProgrammingLanguage
from pyservicelib_gorundebug.api.models.project_settings import ProjectSettings
from pyservicelib_gorundebug.api.models.service import Service
from pyservicelib_gorundebug.api.models.stream import Stream
from pyservicelib_gorundebug.api.models.stream_app import StreamApp
from pyservicelib_gorundebug.api.models.transformation_type import TransformationType
from pyservicelib_gorundebug.runtime.config.app_to_yaml import app_to_yaml


def stream(identity: int, name: str, kind: TransformationType, **fields: Any) -> Stream:
    return Stream(id=identity, name=name, type=kind, idSource=0, idService=1, xPos=0, yPos=0, **fields)


def test_declared_calls_are_written_by_stream_key() -> None:
    app = StreamApp(
        settings=ProjectSettings(name="Test"),
        services=[Service(
            id=1, name="Worker", programmingLanguage=ProgrammingLanguage.Python, modulePath="", defaultCallSemantics=CallSemantics.FunctionCall,
            httpHost="", httpPort=8080, statusHandler="", metricsHandler="", startupHandler="", readinessHandler="", livenessHandler="",
            kubernetesWorkloadType=KubernetesWorkloadType.Deployment, grpcHost="", grpcPort=9090, defaultGrpcTimeout=0, color="", shutdownTimeout=0, environment="",
        )],
        streams=[
            stream(1, "Decide", TransformationType.Map, idCalls=[2, 9]),
            stream(2, "Lookup Customer", TransformationType.SubStream),
            stream(3, "Notify", TransformationType.Map, idCalls=[9]),
        ],
        links=[],
        types=[],
        dataConnectors=[DataConnector(id=6, name="Transport", type=DataConnectorType.HTTP)],
        endpoints=[Endpoint(id=5, idDataConnector=6, name="Orders", functionName="Orders", idCalls=[2])],
        pools=[],
    )
    document: dict[str, Any] = yaml.safe_load(app_to_yaml(app))
    service = next(iter(document["services"].values()))
    streams = next(iter(service["pipelines"].values()))
    assert streams["decide"]["calls"] == ["lookupCustomer"]
    assert "calls" not in streams["notify"]
    endpoints = next(iter(document["dataConnectors"].values()))["endpoints"]
    assert endpoints["orders"]["calls"] == ["lookupCustomer"]
