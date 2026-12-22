#  Copyright (c) 2024 Sergey Alexeev
#  Email: sergeyalexeev@yahoo.com
#
#   Licensed under the MIT License. See the [LICENSE](https://opensource.org/licenses/MIT) file for details.

from typing import Hashable, Callable
from ..config.join_storage_types import JoinStorageGroup, HashMapJoinStorageConfig, RocksDBJoinStorageConfig, AerospikeJoinStorageConfig
from ..serde import Serializer
from .join_payload import make_join_payload

from ..common import ServiceEnvironment
from .storage import JoinStorageConfig, JoinStorage
from .hashmap import make_hashmap_storage

class JoinStorageFactory[K: Hashable]:

    @classmethod
    def make_storage(cls, group: JoinStorageGroup, env: ServiceEnvironment, cfg: JoinStorageConfig, serializer: Callable[[int], Serializer]) -> JoinStorage[K]:
        storage = group.get()
        if isinstance(storage, HashMapJoinStorageConfig):
            return make_hashmap_storage(env, cfg)
        if isinstance(storage, (RocksDBJoinStorageConfig, AerospikeJoinStorageConfig)):
            from .hashmap import KeyedJoinStorage
            name, payload = make_join_payload(storage, env.service_name, cfg.name)
            return KeyedJoinStorage(env, cfg, name, payload, serializer)
        raise ValueError(f"invalid join storage configuration {type(storage).__name__}")
