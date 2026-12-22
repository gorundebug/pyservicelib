from pydantic import BaseModel, ConfigDict, Field, model_validator
from ...api.models.join_storage_type import JoinStorageType


class HashMapJoinStorageConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    @property
    def storage_type(self) -> JoinStorageType:
        return JoinStorageType.HashMap


class RocksDBJoinStorageConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")
    path: str = Field(min_length=1)

    @property
    def storage_type(self) -> JoinStorageType:
        return JoinStorageType.RocksDB


class AerospikeJoinStorageConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    hosts: str = Field(min_length=1)
    namespace: str = Field(min_length=1)
    set: str = Field(min_length=1)
    username: str = ""
    password: str = ""
    timeout_ms: int = Field(alias="timeoutMs", gt=0)

    @property
    def storage_type(self) -> JoinStorageType:
        return JoinStorageType.Aerospike


type JoinStorageConfig = HashMapJoinStorageConfig | RocksDBJoinStorageConfig | AerospikeJoinStorageConfig


class JoinStorageGroup(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)
    hash_map: HashMapJoinStorageConfig | None = Field(default=None, alias="hashMap")
    rocksdb: RocksDBJoinStorageConfig | None = None
    aerospike: AerospikeJoinStorageConfig | None = None

    @model_validator(mode="after")
    def validate_selection(self):
        if sum(value is not None for value in (self.hash_map, self.rocksdb, self.aerospike)) != 1:
            raise ValueError("exactly one join storage must be specified")
        return self

    def get(self) -> JoinStorageConfig:
        if self.hash_map is not None:
            return self.hash_map
        if self.rocksdb is not None:
            return self.rocksdb
        assert self.aerospike is not None
        return self.aerospike
