"""Strict bounded cache contracts; an empty cached value is different from a miss."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator

NODE_IDS = ("node-a", "node-b", "node-c")
MAX_VALUE_BYTES = 4096
MAX_BODY_BYTES = 16384
NodeId = Literal["node-a", "node-b", "node-c"]
Key = Annotated[str, Field(strict=True, pattern=r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")]
TTL = Annotated[StrictInt, Field(ge=50, le=60000)]
Count = Annotated[StrictInt, Field(ge=0)]


class CacheError(ValueError):
    def __init__(self, code, message, *, status=400, node_id=None, key=None, generation_id=None):
        super().__init__(message)
        self.code, self.status = code, status
        self.node_id, self.key, self.generation_id = node_id, key, generation_id


class CacheMiss(CacheError):
    def __init__(self, *, node_id, key, generation_id):
        super().__init__(
            "cache_miss",
            "Key is absent or expired.",
            status=404,
            node_id=node_id,
            key=key,
            generation_id=generation_id,
        )


class NodeUnavailable(CacheError):
    def __init__(self, node_id, reason):
        super().__init__(
            "node_unavailable",
            "The selected cache node is unavailable.",
            status=503,
            node_id=node_id,
        )
        self.reason = reason


class ProtocolError(CacheError):
    def __init__(self, node_id, message):
        super().__init__("protocol_error", message, status=502, node_id=node_id)


class NodeRejected(CacheError):
    pass


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class PutRequest(StrictModel):
    value: str
    ttl_ms: TTL = 30000

    @field_validator("value")
    @classmethod
    def utf8_bound(cls, value):
        try:
            size = len(value.encode("utf-8"))
        except UnicodeError as error:
            raise ValueError("value must be valid UTF-8") from error
        if size > MAX_VALUE_BYTES:
            raise ValueError("value exceeds 4096 UTF-8 bytes")
        return value


class NodeIdentity(StrictModel):
    node_id: NodeId
    generation_id: Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]


class StoredValue(NodeIdentity):
    key: Key
    replaced: bool
    evicted_count: Count
    ttl_remaining_ms: TTL


class CachedValue(NodeIdentity):
    key: Key
    value: str
    ttl_remaining_ms: Annotated[StrictInt, Field(ge=1, le=60000)]

    _bounded_value = field_validator("value")(PutRequest.utf8_bound.__func__)


class DeleteResult(NodeIdentity):
    key: Key
    deleted: bool


class NodeStats(NodeIdentity):
    pid: Annotated[StrictInt, Field(gt=0)]
    max_entries: Annotated[StrictInt, Field(ge=1, le=256)]
    max_bytes: Annotated[StrictInt, Field(ge=128, le=1048576)]
    current_entries: Count
    current_bytes: Count
    gets: Count
    hits: Count
    misses: Count
    puts: Count
    overwrites: Count
    deletes: Count
    expirations: Count
    evictions: Count
    rejected_puts: Count
