"""Stable rendezvous ownership; membership changes are explicit and immutable."""

import hashlib
import json
import math
import os
import stat
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from urllib.parse import urlsplit

from pydantic import Field, TypeAdapter, field_validator

from .models import NODE_IDS, Key, NodeId, StrictModel

ALGORITHM = "sha256-rendezvous-cachegrid-v1"
KEY = TypeAdapter(Key)


def endpoint(value):
    if type(value) is not str or any(ord(char) < 33 or ord(char) == 127 for char in value):
        raise ValueError("endpoint must be text")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as error:
        raise ValueError("endpoint must be an explicit loopback HTTP URL") from error
    if (
        parsed.scheme != "http"
        or parsed.hostname != "127.0.0.1"
        or not port
        or parsed.username
        or parsed.password
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("endpoint must be an explicit loopback HTTP URL")
    return f"http://127.0.0.1:{port}"


class NodeEndpoint(StrictModel):
    id: NodeId
    url: str

    _url = field_validator("url")(endpoint)


class Manifest(StrictModel):
    schema_version: int
    nodes: list[NodeEndpoint] = Field(min_length=3, max_length=3)


def active_ids(values):
    if not isinstance(values, (list, tuple)) or not values:
        raise ValueError("active node IDs must be a nonempty list or tuple")
    if any(type(value) is not str or value not in NODE_IDS for value in values):
        raise ValueError("active node ID is not allowlisted")
    if len(values) != len(set(values)):
        raise ValueError("active node IDs must be unique")
    return tuple(sorted(values))


def rendezvous_owner(key, nodes=NODE_IDS):
    key = KEY.validate_python(key)
    identifiers = active_ids(nodes)
    return min(
        identifiers,
        key=lambda node: (
            -int.from_bytes(
                hashlib.sha256(
                    b"cachegrid-v1\0" + key.encode("utf-8") + b"\0" + node.encode("ascii")
                ).digest(),
                "big",
            ),
            node,
        ),
    )


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def strict_json(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def number(value):
        result = float(value)
        if not math.isfinite(result):
            raise ValueError("nonfinite JSON number")
        return result

    def constant(_value):
        raise ValueError("nonfinite JSON constant")

    try:
        value = json.loads(
            raw, object_pairs_hook=pairs, parse_float=number, parse_constant=constant
        )
    except (RecursionError, OverflowError) as error:
        raise ValueError("JSON nesting or number exceeds the parser limit") from error
    pending = [(value, 1)]
    while pending:
        item, depth = pending.pop()
        if isinstance(item, (list, dict)):
            if depth > 16:
                raise ValueError("JSON container depth exceeds 16")
            children = item.values() if isinstance(item, dict) else item
            pending.extend((child, depth + 1) for child in children)
    return value


@dataclass(frozen=True)
class Membership:
    endpoints: MappingProxyType
    manifest_sha256: str

    def __post_init__(self):
        if not isinstance(self.endpoints, MappingProxyType):
            raise ValueError("membership endpoints must be immutable")
        if set(self.endpoints) != set(NODE_IDS):
            raise ValueError("membership must contain exactly the fixed nodes")
        normalized = {name: endpoint(url) for name, url in self.endpoints.items()}
        if normalized != dict(self.endpoints) or len(set(normalized.values())) != 3:
            raise ValueError("membership endpoints must be canonical and distinct")
        value = {
            "schema_version": 1,
            "nodes": [{"id": name, "url": normalized[name]} for name in sorted(normalized)],
        }
        if self.manifest_sha256 != hashlib.sha256(canonical(value)).hexdigest():
            raise ValueError("membership hash is invalid")
        object.__setattr__(self, "endpoints", MappingProxyType(dict(normalized)))

    @classmethod
    def from_dict(cls, value):
        manifest = Manifest.model_validate(value)
        if manifest.schema_version != 1 or {node.id for node in manifest.nodes} != set(NODE_IDS):
            raise ValueError("manifest must contain each fixed node ID exactly once")
        if len({node.url for node in manifest.nodes}) != 3:
            raise ValueError("node endpoints must be distinct")
        nodes = {node.id: node.url for node in manifest.nodes}
        normalized = {
            "schema_version": 1,
            "nodes": [{"id": name, "url": nodes[name]} for name in sorted(nodes)],
        }
        return cls(MappingProxyType(nodes), hashlib.sha256(canonical(normalized)).hexdigest())

    @classmethod
    def from_manifest(cls, path: Path):
        path = Path(path).absolute()
        if path.resolve() != path or path.is_symlink():
            raise ValueError("manifest must not use redirected paths")
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > 4096:
            raise ValueError("manifest file type, links or size is invalid")
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as stream:
            opened = os.fstat(stream.fileno())
            if (
                (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
                or not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
            ):
                raise ValueError("manifest changed while opening")
            raw = stream.read(4097)
        if len(raw) > 4096:
            raise ValueError("manifest is oversized")
        return cls.from_dict(strict_json(raw))
