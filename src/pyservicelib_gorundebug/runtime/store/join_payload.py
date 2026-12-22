"""Temporary serialized value groups for the existing Join lifetime engine."""

import asyncio
import hashlib
import math
import struct
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ..config.join_storage_types import RocksDBJoinStorageConfig, AerospikeJoinStorageConfig
from ..serde import Serializer
from ..utils.asyncrwlock import AsyncRWLock
from .storage import StoreStoppedError


def encode_values(values: list[list[Any]], serializer: Callable[[int], Serializer]) -> bytes:
    data = bytearray(struct.pack("!I", len(values)))
    for index, group in enumerate(values):
        data.extend(struct.pack("!I", len(group)))
        if not group:
            continue
        codec = serializer(index)
        if codec.is_stub:
            raise ValueError(f"join input {index} has no serializer")
        for value in group:
            encoded = codec.serialize_obj(value, bytearray())
            data.extend(struct.pack("!I", len(encoded)))
            data.extend(encoded)
    return bytes(data)


def decode_values(data: bytes, serializer: Callable[[int], Serializer]) -> list[list[Any]]:
    offset = 0

    def read_count() -> int:
        nonlocal offset
        count, = struct.unpack_from("!I", data, offset)
        offset += 4
        if count > len(data) - offset:
            raise ValueError("invalid join payload length")
        return count

    values = []
    for index in range(read_count()):
        group = []
        count = read_count()
        if count:
            codec = serializer(index)
            if codec.is_stub:
                raise ValueError(f"join input {index} has no serializer")
            for _ in range(count):
                size = read_count()
                group.append(codec.deserialize_obj(data[offset:offset + size]))
                offset += size
        values.append(group)
    if offset != len(data):
        raise ValueError("trailing bytes in join payload")
    return values


async def _blocking(fn, *args):
    # Hold the lifecycle read lock until native work actually returns, even if
    # the waiting coroutine is cancelled.
    task = asyncio.create_task(asyncio.to_thread(fn, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        try:
            await task
        finally:
            raise


class JoinPayload:
    def __init__(self):
        self._lock = AsyncRWLock()
        self._client = None

    async def start(self):
        async with self._lock.write_lock():
            self._client = await _blocking(self._open)

    async def stop(self):
        async with self._lock.write_lock():
            if self._client is not None:
                await _blocking(self._close, self._client)
                self._client = None

    async def get(self, key: str) -> bytes:
        async with self._lock.read_lock():
            if self._client is None:
                raise StoreStoppedError()
            return await _blocking(self._get, self._client, key)

    async def put(self, key: str, data: bytes, ttl: float):
        async with self._lock.read_lock():
            if self._client is None:
                raise StoreStoppedError()
            await _blocking(self._put, self._client, key, data, ttl)

    async def delete(self, key: str):
        async with self._lock.read_lock():
            if self._client is None:
                raise StoreStoppedError()
            await _blocking(self._delete, self._client, key)


class RocksDBJoinPayload(JoinPayload):
    def __init__(self, path: str, service: str, stream: str):
        super().__init__()
        if not path:
            raise ValueError("RocksDB path must not be empty")
        identifier = hashlib.sha256(f"{service}\0{stream}".encode()).hexdigest()[:32]
        self._path = Path(path) / f"join-{identifier}"

    def _open(self):
        from rocksdict import Options, Rdict, WriteOptions
        self._path.parent.mkdir(parents=True, exist_ok=True)
        options = Options(raw_mode=True)
        options.create_if_missing(True)
        if self._path.exists():
            Rdict.destroy(str(self._path), options)
        db = Rdict(str(self._path), options)
        write = WriteOptions()
        write.disable_wal = True
        db.set_write_options(write)
        return db

    def _close(self, db):
        from rocksdict import Rdict
        db.close()
        Rdict.destroy(str(self._path))

    def _get(self, db, key):
        value = db.get(key.encode())
        if value is None:
            raise ValueError("join payload not found")
        return value

    def _put(self, db, key, value, ttl):
        db[key.encode()] = value

    def _delete(self, db, key):
        db.delete(key.encode())


class AerospikeJoinPayload(JoinPayload):
    def __init__(self, cfg: AerospikeJoinStorageConfig):
        super().__init__()
        self._hosts = []
        for address in cfg.hosts.split(","):
            host, separator, port = address.strip().rpartition(":")
            self._hosts.append((host.strip("[]"), int(port)) if separator else (port, 3000))
        self._namespace = cfg.namespace
        self._set = cfg.set
        self._user = cfg.username
        self._password = cfg.password
        self._timeout = cfg.timeout_ms
        if not self._namespace or not self._set or self._timeout <= 0:
            raise ValueError("aerospikeNamespace, aerospikeSet and positive aerospikeTimeout are required")

    def _key(self, key):
        return self._namespace, self._set, key

    def _policy(self):
        return {"total_timeout": self._timeout, "socket_timeout": self._timeout, "max_retries": 0}

    def _open(self):
        import aerospike
        config = {"hosts": self._hosts, "policies": {"timeout": self._timeout}}
        client = aerospike.client(config)
        client.connect(self._user, self._password) if self._user else client.connect()
        probe = "probe-" + uuid.uuid4().hex
        try:
            self._put(client, probe, b"probe", 1)
            self._delete(client, probe)
        except Exception:
            client.close()
            raise
        return client

    def _close(self, client):
        client.close()

    def _get(self, client, key):
        _, _, bins = client.get(self._key(key), policy={**self._policy(), "read_touch_ttl_percent": -1})
        value = bins.get("payload")
        if not isinstance(value, (bytes, bytearray)):
            raise ValueError("invalid join payload")
        return bytes(value)

    def _put(self, client, key, value, ttl):
        # The SDK timer owns logical expiry; database TTL also cleans up records
        # left by an interrupted process.
        client.put(self._key(key), {"payload": bytearray(value)},
                   policy={**self._policy(), "ttl": min(2**32 - 3, math.ceil(max(0, ttl) + 60))})

    def _delete(self, client, key):
        from aerospike.exception import RecordNotFound
        try:
            client.remove(self._key(key), policy=self._policy())
        except RecordNotFound:
            pass


def make_join_payload(cfg: RocksDBJoinStorageConfig | AerospikeJoinStorageConfig, service: str, stream: str):
    if isinstance(cfg, RocksDBJoinStorageConfig):
        return "rocksdb", RocksDBJoinPayload(cfg.path, service, stream)
    return "aerospike", AerospikeJoinPayload(cfg)
