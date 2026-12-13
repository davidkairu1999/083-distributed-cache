import hashlib
import json
import os
from types import MappingProxyType

import pytest

from cachegrid.routing import Membership, canonical, rendezvous_owner, strict_json


def manifest():
    return {
        "schema_version": 1,
        "nodes": [
            {"id": name, "url": f"http://127.0.0.1:{18031 + index}"}
            for index, name in enumerate(("node-a", "node-b", "node-c"))
        ],
    }


def test_independent_frozen_routing_vectors():
    expected = {
        "demo-000": "node-c",
        "demo-001": "node-c",
        "demo-002": "node-a",
        "demo-003": "node-a",
        "demo-004": "node-b",
        "demo-005": "node-b",
        "demo-006": "node-b",
        "demo-008": "node-c",
        "demo-013": "node-a",
    }
    assert {key: rendezvous_owner(key) for key in expected} == expected
    assert rendezvous_owner("demo-004", ("node-a", "node-c")) == "node-a"
    assert rendezvous_owner("Key") != rendezvous_owner("key")


def test_order_independence_removal_locality_and_rejoin():
    for index in range(1000):
        key = f"key-{index}"
        initial = rendezvous_owner(key)
        assert rendezvous_owner(key, ("node-c", "node-b", "node-a")) == initial
        reduced = rendezvous_owner(key, ("node-c", "node-a"))
        assert initial == "node-b" or reduced == initial
        assert rendezvous_owner(key) == initial


def test_digest_tie_breaks_by_ascending_node_id(monkeypatch):
    class Tied:
        def digest(self):
            return b"\x01" * 32

    monkeypatch.setattr(hashlib, "sha256", lambda _value: Tied())
    assert rendezvous_owner("tie", ("node-c", "node-a", "node-b")) == "node-a"


@pytest.mark.parametrize("nodes", [[], (), ["node-a", "node-a"], ["node-d"], "node-a", [True]])
def test_membership_subset_is_explicit_and_bounded(nodes):
    with pytest.raises(ValueError):
        rendezvous_owner("a", nodes)


def test_manifest_hash_and_membership_are_order_independent_and_immutable():
    data = manifest()
    first = Membership.from_dict(data)
    data["nodes"].reverse()
    second = Membership.from_dict(data)
    assert first == second
    with pytest.raises(TypeError):
        first.endpoints["node-a"] = "http://127.0.0.1:1"
    backing = dict(first.endpoints)
    copied = Membership(MappingProxyType(backing), first.manifest_sha256)
    backing["node-a"] = "http://example.com:80"
    assert copied.endpoints == first.endpoints
    with pytest.raises(ValueError):
        Membership(first.endpoints, "0" * 64)


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1:80",
        "http://localhost:80",
        "http://0.0.0.0:80",
        "http://127.0.0.1",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65536",
        "http://u:p@127.0.0.1:80",
        "http://127.0.0.1:80/a",
        "http://127.0.0.1:80?x=1",
        "http://127.0.0.1:80#x",
        "http://127.0.0.1:80/\n",
        "http://[::1]:80",
    ],
)
def test_endpoint_allowlist_rejects_redirects_and_external_destinations(url):
    value = manifest()
    value["nodes"][0]["url"] = url
    with pytest.raises(ValueError):
        Membership.from_dict(value)


@pytest.mark.parametrize("mutation", ["version", "duplicate", "endpoint", "extra", "too_many"])
def test_invalid_manifest(mutation):
    value = manifest()
    if mutation == "version":
        value["schema_version"] = True
    elif mutation == "duplicate":
        value["nodes"][1]["id"] = "node-a"
    elif mutation == "endpoint":
        value["nodes"][1]["url"] = value["nodes"][0]["url"]
    elif mutation == "extra":
        value["fallback"] = True
    else:
        value["nodes"].append({"id": "node-d", "url": "http://127.0.0.1:80"})
    with pytest.raises(ValueError):
        Membership.from_dict(value)


def test_manifest_file_bound_and_link_rejection(tmp_path):
    path = tmp_path / "nodes.json"
    path.write_bytes(canonical(manifest()))
    assert Membership.from_manifest(path) == Membership.from_dict(manifest())
    link = tmp_path / "linked.json"
    link.symlink_to(path)
    with pytest.raises(ValueError):
        Membership.from_manifest(link)
    link.unlink()
    os.link(path, link)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)
    link.unlink()
    path.write_bytes(b"x" * 4097)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)
    path.unlink()
    os.mkfifo(path)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)


@pytest.mark.parametrize(
    "raw",
    [
        b'{"x":1,"x":2}',
        b'{"x":NaN}',
        b'{"x":1e999}',
        b'{"x":Infinity}',
        b"[" * 19 + b"0" + b"]" * 19,
    ],
)
def test_strict_json_rejects_nonfinite_duplicate_or_nested_data(raw):
    with pytest.raises(ValueError):
        strict_json(raw)


def test_explicit_json_depth_boundary():
    assert strict_json(b"[" * 16 + b"0" + b"]" * 16) == json.loads("[" * 16 + "0" + "]" * 16)
    with pytest.raises(ValueError):
        strict_json(b"[" * 17 + b"0" + b"]" * 17)
