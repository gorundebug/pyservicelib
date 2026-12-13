#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT)
#   file for details.

from .properties import Properties
from abc import ABC, abstractmethod
from typing import Optional, Any

from ...api.models.data_connector_type import DataConnectorType
from ...api.models.data_connector_implementation import DataConnectorImplementation
from ...api.models.kafka_sasl_mechanism import KafkaSaslMechanism
from ...api.models.kafka_security_protocol import KafkaSecurityProtocol


def data_connector_protocol(connector_type: DataConnectorType) -> Optional[str]:
    if connector_type == DataConnectorType.Pulsar:
        return "pulsar"
    if connector_type == DataConnectorType.RedisStreams:
        return "redisstreams"
    if connector_type == DataConnectorType.RabbitMQ:
        return "rabbitmq"
    if connector_type == DataConnectorType.NATS:
        return "nats"
    if connector_type == DataConnectorType.JetStream:
        return "jetstream"
    if connector_type == DataConnectorType.gRPC:
        return "grpc"
    return None


class DataConnectorConfig(ABC):

    @property
    @abstractmethod
    def id(self) -> int:
        pass

    @property
    @abstractmethod
    def name(self) -> str:
        pass

    @property
    @abstractmethod
    def type(self) -> DataConnectorType:
        pass

    @property
    @abstractmethod
    def implementation(self) -> DataConnectorImplementation:
        pass

    @abstractmethod
    def to_dict(self) -> dict[str, Any]:
        pass

    @property
    def properties(self) -> Properties:
        return Properties()


class HttpDataConnectorConfig(DataConnectorConfig):

    def __init__(self, id: int, name: str, implementation: DataConnectorImplementation,
                 host: Optional[str] = None, port: Optional[int] = None,
                 module: Optional[str] = None, use_dedicated_listener: bool = False,
                 properties: Optional[Properties] = None):
        self._id = id
        self._name = name
        self._implementation = implementation
        self._host = host
        self._port = port
        self._module = module
        self._use_dedicated_listener = use_dedicated_listener
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.HTTP

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    @property
    def host(self) -> Optional[str]:
        return self._host

    @property
    def port(self) -> Optional[int]:
        return self._port

    @property
    def module(self) -> Optional[str]:
        return self._module

    @property
    def use_dedicated_listener(self) -> bool:
        return self._use_dedicated_listener

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
        }
        if self._host is not None:
            result["host"] = self._host
        if self._port is not None:
            result["port"] = self._port
        if self._module is not None:
            result["module"] = self._module
        if self._use_dedicated_listener:
            result["useDedicatedListener"] = self._use_dedicated_listener
        return {**self.properties._to_dict(), **result}

    @property
    def properties(self) -> Properties:
        return self._properties


class GrpcDataConnectorConfig(DataConnectorConfig):

    def __init__(self, id: int, name: str, implementation: DataConnectorImplementation,
                 address: Optional[str] = None, module: Optional[str] = None,
                 connections_count: int = 1,
                 properties: Optional[Properties] = None):
        self._id = id
        self._name = name
        self._implementation = implementation
        self._address = address
        self._module = module
        if connections_count < 1:
            raise ValueError("gRPC connections_count must be at least 1")
        self._connections_count = connections_count
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.gRPC

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    @property
    def address(self) -> Optional[str]:
        return self._address

    @property
    def module(self) -> Optional[str]:
        return self._module

    @property
    def connections_count(self) -> int:
        return self._connections_count

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
        }
        if self._address is not None:
            result["address"] = self._address
        if self._module is not None:
            result["module"] = self._module
        result["connectionsCount"] = self._connections_count
        return {**self.properties._to_dict(), **result}

    @property
    def properties(self) -> Properties:
        return self._properties


class KafkaDataConnectorConfig(DataConnectorConfig):

    def __init__(self, id: int, name: str, implementation: DataConnectorImplementation,
                 brokers: Optional[str] = None, version: Optional[str] = None,
                 dial_timeout: float = 0.0, use_partitioner: bool = False,
                 async_: bool = False,
                 security_protocol: KafkaSecurityProtocol = KafkaSecurityProtocol.PLAINTEXT,
                 sasl_mechanism: KafkaSaslMechanism = KafkaSaslMechanism.PLAIN,
                 username: Optional[str] = None, password: Optional[str] = None,
                 properties: Optional[Properties] = None):
        self._id = id
        self._name = name
        self._implementation = implementation
        self._brokers = brokers
        self._version = version
        self._dial_timeout = dial_timeout
        self._use_partitioner = use_partitioner
        self._async = async_
        self._security_protocol = security_protocol
        self._sasl_mechanism = sasl_mechanism
        self._username = username
        self._password = password
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.Kafka

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    @property
    def brokers(self) -> Optional[str]:
        return self._brokers

    @property
    def version(self) -> Optional[str]:
        return self._version

    @property
    def dial_timeout(self) -> float:
        return self._dial_timeout

    @property
    def use_partitioner(self) -> bool:
        return self._use_partitioner

    @property
    def async_(self) -> bool:
        return self._async

    @property
    def security_protocol(self) -> KafkaSecurityProtocol:
        return self._security_protocol

    @property
    def sasl_mechanism(self) -> KafkaSaslMechanism:
        return self._sasl_mechanism

    @property
    def username(self) -> Optional[str]:
        return self._username

    @property
    def password(self) -> Optional[str]:
        return self._password

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
        }
        if self._brokers is not None:
            result["brokers"] = self._brokers
        if self._version is not None:
            result["version"] = self._version
        if self._dial_timeout:
            result["dialTimeout"] = self._dial_timeout
        if self._use_partitioner:
            result["usePartitioner"] = self._use_partitioner
        if self._async:
            result["async"] = self._async
        result["securityProtocol"] = self._security_protocol.value
        result["saslMechanism"] = self._sasl_mechanism.value
        if self._username is not None:
            result["username"] = self._username
        if self._password is not None:
            result["password"] = self._password
        return {**self.properties._to_dict(), **result}

    @property
    def properties(self) -> Properties:
        return self._properties


class CustomDataConnectorConfig(DataConnectorConfig):

    def __init__(self, id: int, name: str, implementation: DataConnectorImplementation,
                 properties: Optional[Properties] = None):
        self._id = id
        self._name = name
        self._implementation = implementation
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.Custom

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.properties._to_dict(),
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
        }

    @property
    def properties(self) -> Properties:
        return self._properties


class CronDataConnectorConfig(DataConnectorConfig):

    def __init__(self, id: int, name: str,
                 implementation: DataConnectorImplementation,
                 properties: Optional[Properties] = None):
        self._id = id
        self._name = name
        self._implementation = implementation
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.Cron

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.properties._to_dict(),
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
        }

    @property
    def properties(self) -> Properties:
        return self._properties


class TemporalDataConnectorConfig(DataConnectorConfig):

    def __init__(
        self,
        id: int,
        name: str,
        implementation: DataConnectorImplementation,
        address: str,
        namespace: str,
        identity: str = "",
        api_key: str = "",
        tls_enabled: bool = False,
        tls_server_name: str = "",
        tls_ca_file: str = "",
        tls_cert_file: str = "",
        tls_key_file: str = "",
        worker_stop_timeout: int = 0,
        properties: Optional[Properties] = None,
    ):
        if not address:
            raise ValueError("Temporal address must not be empty")
        if not namespace:
            raise ValueError("Temporal namespace must not be empty")
        self._id = id
        self._name = name
        self._implementation = implementation
        self._address = address
        self._namespace = namespace
        self._identity = identity
        self._api_key = api_key
        self._tls_enabled = tls_enabled
        self._tls_server_name = tls_server_name
        self._tls_ca_file = tls_ca_file
        self._tls_cert_file = tls_cert_file
        self._tls_key_file = tls_key_file
        self._worker_stop_timeout = worker_stop_timeout
        self._properties = properties if properties is not None else Properties()

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self) -> str:
        return self._name

    @property
    def type(self) -> DataConnectorType:
        return DataConnectorType.Temporal

    @property
    def implementation(self) -> DataConnectorImplementation:
        return self._implementation

    @property
    def address(self) -> str:
        return self._address

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def identity(self) -> str:
        return self._identity

    @property
    def api_key(self) -> str:
        return self._api_key

    @property
    def tls_enabled(self) -> bool:
        return self._tls_enabled

    @property
    def tls_server_name(self) -> str:
        return self._tls_server_name

    @property
    def tls_ca_file(self) -> str:
        return self._tls_ca_file

    @property
    def tls_cert_file(self) -> str:
        return self._tls_cert_file

    @property
    def tls_key_file(self) -> str:
        return self._tls_key_file

    @property
    def worker_stop_timeout(self) -> int:
        return self._worker_stop_timeout

    def to_dict(self) -> dict[str, Any]:
        return {
            **self.properties._to_dict(),
            "id": self._id,
            "name": self._name,
            "type": self.type.value,
            "implementation": self._implementation.value,
            "address": self._address,
            "namespace": self._namespace,
            "identity": self._identity,
            "apiKey": self._api_key,
            "tlsEnabled": self._tls_enabled,
            "tlsServerName": self._tls_server_name,
            "tlsCaFile": self._tls_ca_file,
            "tlsCertFile": self._tls_cert_file,
            "tlsKeyFile": self._tls_key_file,
            "workerStopTimeout": self._worker_stop_timeout,
        }

    @property
    def properties(self) -> Properties:
        return self._properties
