"""Bounded async routing client; no transparent retries, fallbacks or membership changes."""

import asyncio
import json

import httpx
from pydantic import ValidationError

from .models import (
    MAX_BODY_BYTES,
    NODE_IDS,
    CachedValue,
    CacheMiss,
    DeleteResult,
    NodeId,
    NodeIdentity,
    NodeRejected,
    NodeStats,
    NodeUnavailable,
    ProtocolError,
    PutRequest,
    StoredValue,
)
from .routing import KEY, Membership, active_ids, rendezvous_owner, strict_json

# A valid UTF-8 value may expand up to six times when JSON escapes control bytes.
MAX_RESPONSE_BYTES = 32768


class CacheRouter:
    def __init__(
        self, membership: Membership, *, active_node_ids=None, deadline_seconds=1.0, transport=None
    ):
        if not isinstance(membership, Membership):
            raise ValueError("validated Membership is required")
        # Revalidate even a deserialized or manually constructed membership object.
        membership.__post_init__()
        if type(deadline_seconds) not in {int, float} or not 0.05 <= deadline_seconds <= 5:
            raise ValueError("deadline must be between 0.05 and 5 seconds")
        self.membership = membership
        self.active_node_ids = active_ids(NODE_IDS if active_node_ids is None else active_node_ids)
        self.deadline_seconds = float(deadline_seconds)
        self._transport = transport
        self._client = None

    async def __aenter__(self):
        if self._client is not None:
            raise RuntimeError("router context is already open")
        self._client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            timeout=self.deadline_seconds,
            transport=self._transport,
            headers={"Accept-Encoding": "identity"},
            limits=httpx.Limits(max_connections=4, max_keepalive_connections=3),
        )
        return self

    async def __aexit__(self, *_args):
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    def owner(self, key: str) -> str:
        return rendezvous_owner(key, self.active_node_ids)

    async def put(self, key: str, value: str, *, ttl_ms: int = 30000) -> StoredValue:
        request = PutRequest(value=value, ttl_ms=ttl_ms)
        body = json.dumps(
            request.model_dump(), ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        if len(body) > MAX_BODY_BYTES:
            raise ValueError("serialized request exceeds 16384 bytes")
        return await self._request(
            "PUT",
            self.owner(key),
            f"/v1/items/{key}",
            StoredValue,
            key=key,
            body=body,
        )

    async def get(self, key: str) -> CachedValue:
        return await self._request("GET", self.owner(key), f"/v1/items/{key}", CachedValue, key=key)

    async def delete(self, key: str) -> DeleteResult:
        return await self._request(
            "DELETE", self.owner(key), f"/v1/items/{key}", DeleteResult, key=key
        )

    async def node_stats(self, node_id: NodeId) -> NodeStats:
        if node_id not in NODE_IDS:
            raise ValueError("node ID is not allowlisted")
        return await self._request("GET", node_id, "/stats", NodeStats)

    async def _request(self, method, node_id, path, model, *, key=None, body=None):
        if self._client is None:
            raise RuntimeError("router must be used as an async context manager")
        url = self.membership.endpoints[node_id] + path
        try:
            async with asyncio.timeout(self.deadline_seconds):
                async with self._client.stream(
                    method,
                    url,
                    content=body,
                    headers={"Content-Type": "application/json"} if body is not None else None,
                ) as response:
                    if response.status_code == 503:
                        raise NodeUnavailable(node_id, "503")
                    if response.headers.get("content-encoding", "identity").lower() != "identity":
                        raise ProtocolError(node_id, "Encoded response bodies are not accepted.")
                    media = response.headers.get("content-type", "").split(";")[0].strip().lower()
                    if media != "application/json":
                        raise ProtocolError(node_id, "Expected a JSON response.")
                    raw = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(raw) + len(chunk) > MAX_RESPONSE_BYTES:
                            raise ProtocolError(node_id, "Response body exceeds the byte bound.")
                        raw.extend(chunk)
                        await asyncio.sleep(0)
                    try:
                        result = strict_json(bytes(raw))
                    except (ValueError, UnicodeError, RecursionError, OverflowError) as error:
                        raise ProtocolError(node_id, "Response JSON is invalid.") from error
                    if response.status_code not in {200, 201}:
                        self._raise_error(result, response.status_code, node_id, key, method)
                    try:
                        value = model.model_validate(result)
                    except ValidationError as error:
                        raise ProtocolError(node_id, "Response schema is invalid.") from error
                    if value.node_id != node_id or (key is not None and value.key != key):
                        raise ProtocolError(node_id, "Response belongs to a different node or key.")
                    if model is StoredValue:
                        expected_status = 200 if value.replaced else 201
                        if response.status_code != expected_status:
                            raise ProtocolError(node_id, "Put status and replacement disagree.")
                    elif response.status_code != 200:
                        raise ProtocolError(node_id, "Unexpected successful response status.")
                    if model is NodeStats and (
                        value.current_entries > value.max_entries
                        or value.current_bytes > value.max_bytes
                        or value.hits + value.misses != value.gets
                        or value.current_entries
                        != (
                            value.puts
                            - value.overwrites
                            - value.deletes
                            - value.expirations
                            - value.evictions
                        )
                        or (value.current_entries == 0) != (value.current_bytes == 0)
                        or value.current_bytes < value.current_entries
                    ):
                        raise ProtocolError(node_id, "Node statistics violate cache invariants.")
                    return value
        except (TimeoutError, httpx.TimeoutException) as error:
            raise NodeUnavailable(node_id, "deadline") from error
        except httpx.RequestError as error:
            raise NodeUnavailable(node_id, "transport") from error

    @staticmethod
    def _raise_error(value, status, node_id, key, method):
        if type(value) is not dict or set(value) != {"error"} or type(value["error"]) is not dict:
            raise ProtocolError(node_id, "Malformed error response.")
        error = value["error"]
        if set(error) != {"code", "message", "node_id", "generation_id", "key"}:
            raise ProtocolError(node_id, "Error identity is incomplete.")
        try:
            identity = NodeIdentity.model_validate(
                {name: error[name] for name in ("node_id", "generation_id")}
            )
            KEY.validate_python(error["key"])
        except ValidationError as exc:
            raise ProtocolError(node_id, "Invalid error identity.") from exc
        if (
            identity.node_id != node_id
            or error["key"] != key
            or type(error["message"]) is not str
            or len(error["message"]) > 200
        ):
            raise ProtocolError(node_id, "Error belongs to a different request.")
        if method == "GET" and status == 404 and error["code"] == "cache_miss":
            raise CacheMiss(node_id=node_id, key=key, generation_id=identity.generation_id)
        if method == "PUT" and status == 413 and error["code"] == "value_too_large":
            raise NodeRejected(
                "value_too_large",
                "The pair exceeds the selected node's byte budget.",
                status=413,
                node_id=node_id,
                key=key,
                generation_id=identity.generation_id,
            )
        raise ProtocolError(node_id, "Unexpected node rejection.")
