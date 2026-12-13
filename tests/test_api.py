import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from cachegrid.api import BodyLimitMiddleware, create_app
from cachegrid.models import MAX_BODY_BYTES
from cachegrid.store import CacheStore


def test_http_storage_status_identity_stats_and_miss():
    with TestClient(create_app("node-a", max_entries=2, max_bytes=128)) as client:
        health = client.get("/health").json()
        assert health["status"] == "ready" and health["node_id"] == "node-a"
        first = client.put("/v1/items/a", json={"value": "", "ttl_ms": 60000})
        assert first.status_code == 201
        assert first.json()["generation_id"] == health["generation_id"]
        assert client.get("/v1/items/a").json()["value"] == ""
        assert client.put("/v1/items/a", json={"value": "next"}).status_code == 200
        assert client.delete("/v1/items/a").json()["deleted"]
        assert not client.delete("/v1/items/a").json()["deleted"]
        missing = client.get("/v1/items/a")
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "cache_miss"
        stats = client.get("/stats").json()
        assert (stats["puts"], stats["overwrites"], stats["hits"], stats["misses"]) == (2, 1, 1, 1)
        assert stats["current_bytes"] == 0


@pytest.mark.parametrize(
    "body",
    [
        {"value": True},
        {"value": "v", "ttl_ms": True},
        {"value": "v", "ttl_ms": 1},
        {"value": "v", "extra": 1},
        {"value": "é" * 2049},
        {"value": "v", "ttl_ms": 50.0},
        {"value": "\ud800"},
        [],
    ],
)
def test_invalid_schema_returns_bounded_error_without_input(body):
    with TestClient(create_app("node-a")) as client:
        response = client.put("/v1/items/a", content=json.dumps(body))
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "invalid_request"
        assert "input" not in response.text
        assert client.get("/stats").json()["puts"] == 0


@pytest.mark.parametrize(
    "raw",
    [
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":1e999}',
        b'{"value":"a","value":"b"}',
        b"{broken}",
        b"\xff",
        b"[" * 1500 + b"0" + b"]" * 1500,
    ],
)
def test_malformed_json_is_portably_rejected(raw):
    with TestClient(create_app("node-a")) as client:
        response = client.put(
            "/v1/items/a", content=raw, headers={"Content-Type": "application/json"}
        )
        assert response.status_code == 400
        assert response.json()["error"]["code"] == "invalid_json"


def test_body_and_capacity_bounds_are_distinct():
    with TestClient(create_app("node-b", max_bytes=128)) as client:
        huge_body = client.put("/v1/items/a", content=b" " * (MAX_BODY_BYTES + 1))
        assert huge_body.status_code == 413
        assert huge_body.json()["error"]["code"] == "body_too_large"
        client.put("/v1/items/a", json={"value": "keep"})
        oversized_pair = client.put("/v1/items/a", json={"value": "x" * 128})
        assert oversized_pair.status_code == 413
        assert oversized_pair.json()["error"]["code"] == "value_too_large"
        assert client.get("/v1/items/a").json()["value"] == "keep"


def test_http_ttl_uses_store_clock_and_purges_stats():
    now = [0]
    store = CacheStore("node-c", clock_ns=lambda: now[0])
    with TestClient(create_app("node-c", store=store)) as client:
        client.put("/v1/items/a", json={"value": "v", "ttl_ms": 50})
        now[0] = 50_000_000
        assert client.get("/stats").json()["expirations"] == 1
        assert client.get("/v1/items/a").status_code == 404
    with pytest.raises(ValueError):
        create_app("node-a", store=store)


def test_upload_deadline_bounds_infinite_empty_frames():
    async def run():
        sent = []

        async def receive():
            await asyncio.sleep(0.001)
            return {"type": "http.request", "body": b"", "more_body": True}

        async def send(event):
            sent.append(event)

        async def app(*_args):
            raise AssertionError("incomplete upload reached application")

        middleware = BodyLimitMiddleware(app, upload_seconds=0.02)
        await asyncio.wait_for(middleware({"type": "http"}, receive, send), 0.5)
        assert sent[0]["status"] == 408

    asyncio.run(run())


def test_disconnect_ends_upload_without_application_or_response():
    async def run():
        async def receive():
            return {"type": "http.disconnect"}

        async def forbidden(*_args):
            raise AssertionError("disconnected request advanced")

        await BodyLimitMiddleware(forbidden)({"type": "http"}, receive, forbidden)

    asyncio.run(run())


def test_body_replay_synthesizes_one_bounded_frame():
    async def run():
        events = iter(
            [
                {"type": "http.request", "body": b'{"value":', "more_body": True},
                {"type": "http.request", "body": b'"v"}', "more_body": False},
            ]
        )

        async def receive():
            return next(events)

        async def app(_scope, replay, _send):
            assert await replay() == {
                "type": "http.request",
                "body": b'{"value":"v"}',
                "more_body": False,
            }

        await BodyLimitMiddleware(app)({"type": "http"}, receive, None)

    asyncio.run(run())
