import asyncio
import json
import time

import httpx
import pytest

from cachegrid.api import create_app
from cachegrid.client import CacheRouter
from cachegrid.models import CacheMiss, NodeRejected, NodeUnavailable, ProtocolError
from cachegrid.routing import Membership
from cachegrid.store import CacheStore


def membership():
    return Membership.from_dict(
        {
            "schema_version": 1,
            "nodes": [
                {"id": name, "url": f"http://127.0.0.1:{18031 + index}"}
                for index, name in enumerate(("node-a", "node-b", "node-c"))
            ],
        }
    )


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks, delay=0):
        self.chunks, self.delay, self.closed = chunks, delay, False

    async def __aiter__(self):
        for chunk in self.chunks:
            if self.delay:
                await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self):
        self.closed = True


def response(value, status=200, *, headers=None):
    return httpx.Response(
        status,
        headers=headers or {"content-type": "application/json"},
        stream=Chunks([json.dumps(value).encode()]),
    )


def cached(**updates):
    value = {
        "node_id": "node-a",
        "generation_id": "a" * 32,
        "key": "demo-002",
        "value": "",
        "ttl_remaining_ms": 100,
    }
    value.update(updates)
    return value


def test_actual_asgi_protocol_roundtrip_and_typed_errors():
    async def run():
        app = create_app("node-a", max_bytes=128)
        async with CacheRouter(membership(), transport=httpx.ASGITransport(app)) as router:
            first = await router.put("demo-002", "", ttl_ms=60000)
            assert not first.replaced and first.node_id == "node-a"
            assert (await router.get("demo-002")).value == ""
            assert (await router.put("demo-002", "keep")).replaced
            with pytest.raises(NodeRejected) as caught:
                await router.put("demo-002", "x" * 128)
            assert caught.value.code == "value_too_large"
            assert (await router.get("demo-002")).value == "keep"
            assert (await router.node_stats("node-a")).rejected_puts == 1
            assert (await router.delete("demo-002")).deleted
            assert not (await router.delete("demo-002")).deleted
            with pytest.raises(CacheMiss):
                await router.get("demo-002")

    asyncio.run(run())


@pytest.mark.parametrize(
    "patch",
    [
        {"node_id": "node-b"},
        {"key": "different"},
        {"generation_id": "bad"},
        {"value": True},
        {"ttl_remaining_ms": 0},
        {"extra": 1},
    ],
)
def test_untrusted_success_identity_and_schema(patch):
    async def run():
        transport = httpx.MockTransport(lambda _request: response(cached(**patch)))
        async with CacheRouter(membership(), transport=transport) as router:
            with pytest.raises(ProtocolError):
                await router.get("demo-002")

    asyncio.run(run())


@pytest.mark.parametrize(
    "status,value",
    [
        (302, {}),
        (404, {}),
        (
            404,
            {
                "error": {
                    "code": "cache_miss",
                    "message": "missing",
                    "node_id": "node-b",
                    "generation_id": "a" * 32,
                    "key": "demo-002",
                }
            },
        ),
        (
            500,
            {
                "error": {
                    "code": "cache_miss",
                    "message": "missing",
                    "node_id": "node-a",
                    "generation_id": "a" * 32,
                    "key": "demo-002",
                }
            },
        ),
    ],
)
def test_errors_never_become_fabricated_misses(status, value):
    async def run():
        calls = []

        def handle(request):
            calls.append(request.url)
            return response(value, status)

        async with CacheRouter(membership(), transport=httpx.MockTransport(handle)) as router:
            with pytest.raises(ProtocolError):
                await router.get("demo-002")
        assert len(calls) == 1

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["transport", "503"])
def test_unavailability_does_not_change_owner_or_retry(kind):
    async def run():
        calls = []

        def handle(request):
            calls.append(request.url)
            if kind == "transport":
                raise httpx.ConnectError("synthetic failure", request=request)
            return response({}, 503)

        async with CacheRouter(membership(), transport=httpx.MockTransport(handle)) as router:
            owner = router.owner("demo-004")
            with pytest.raises(NodeUnavailable) as caught:
                await router.get("demo-004")
            assert caught.value.reason == kind
            assert router.owner("demo-004") == owner == "node-b"
        assert len(calls) == 1

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["oversized", "gzip", "html", "nonfinite", "duplicate", "deep"])
def test_protocol_body_bounds_and_strict_json(kind):
    async def run():
        raw = json.dumps(cached()).encode()
        headers = {"content-type": "application/json"}
        if kind == "oversized":
            raw = b"x" * 32769
        elif kind == "gzip":
            headers["content-encoding"] = "gzip"
        elif kind == "html":
            headers["content-type"] = "text/html"
        elif kind == "nonfinite":
            raw = b'{"value":1e999}'
        elif kind == "duplicate":
            raw = b'{"value":"a","value":"b"}'
        else:
            raw = b"[" * 100 + b"0" + b"]" * 100
        stream = Chunks([raw])
        transport = httpx.MockTransport(
            lambda _request: httpx.Response(200, headers=headers, stream=stream)
        )
        async with CacheRouter(membership(), transport=transport) as router:
            with pytest.raises(ProtocolError):
                await router.get("demo-002")
        assert stream.closed

    asyncio.run(run())


def test_overall_deadline_interrupts_slow_drip_and_closes_stream():
    async def run():
        stream = Chunks([b" "] * 1000, delay=0.01)
        transport = httpx.MockTransport(
            lambda _request: httpx.Response(
                200, headers={"content-type": "application/json"}, stream=stream
            )
        )
        start = time.monotonic()
        async with CacheRouter(membership(), deadline_seconds=0.05, transport=transport) as router:
            with pytest.raises(NodeUnavailable) as caught:
                await router.get("demo-002")
            assert caught.value.reason == "deadline"
        assert time.monotonic() - start < 0.5
        assert stream.closed

    asyncio.run(run())


def test_external_cancellation_is_not_a_miss_and_closes_transport():
    async def run():
        stream = Chunks([b" "] * 1000, delay=0.01)
        transport = httpx.MockTransport(
            lambda _request: httpx.Response(
                200, headers={"content-type": "application/json"}, stream=stream
            )
        )
        async with CacheRouter(membership(), transport=transport) as router:
            task = asyncio.create_task(router.get("demo-002"))
            await asyncio.sleep(0.02)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert stream.closed

    asyncio.run(run())


@pytest.mark.parametrize("deadline", [True, 0, 5.1, float("nan"), float("inf"), 10**400])
def test_invalid_deadline(deadline):
    with pytest.raises(ValueError):
        CacheRouter(membership(), deadline_seconds=deadline)


def test_context_ownership_and_input_validation():
    async def run():
        router = CacheRouter(membership())
        with pytest.raises(RuntimeError):
            await router.get("demo-002")
        with pytest.raises(ValueError):
            await router.node_stats("unknown")
        async with router:
            with pytest.raises(RuntimeError):
                await router.__aenter__()
            with pytest.raises(ValueError):
                await router.put("a/b", "v")
        assert router._client is None

    asyncio.run(run())


def test_serialized_request_bound_is_checked_before_transport():
    async def run():
        def forbidden(_request):
            raise AssertionError("oversized encoded JSON reached transport")

        async with CacheRouter(membership(), transport=httpx.MockTransport(forbidden)) as router:
            with pytest.raises(ValueError, match="serialized request"):
                await router.put("demo-002", "\0" * 4096)

    asyncio.run(run())


def test_response_bound_accepts_escaped_valid_value():
    async def run():
        transport = httpx.MockTransport(lambda _request: response(cached(value="\0" * 4096)))
        async with CacheRouter(membership(), transport=transport) as router:
            assert (await router.get("demo-002")).value == "\0" * 4096

    asyncio.run(run())


@pytest.mark.parametrize(
    "method,status,code",
    [
        ("put", 404, "cache_miss"),
        ("delete", 404, "cache_miss"),
        ("get", 413, "value_too_large"),
        ("delete", 413, "value_too_large"),
    ],
)
def test_operation_error_pairing_must_match_node_contract(method, status, code):
    async def run():
        value = {
            "error": {
                "code": code,
                "message": "synthetic rejection",
                "node_id": "node-a",
                "generation_id": "a" * 32,
                "key": "demo-002",
            }
        }
        transport = httpx.MockTransport(lambda _request: response(value, status))
        async with CacheRouter(membership(), transport=transport) as router:
            with pytest.raises(ProtocolError):
                if method == "put":
                    await router.put("demo-002", "value")
                else:
                    await getattr(router, method)("demo-002")

    asyncio.run(run())


@pytest.mark.parametrize(
    "patch",
    [
        {"current_entries": 1},
        {"current_entries": 1, "current_bytes": 1},
        {"current_entries": 1, "current_bytes": 0, "puts": 1},
        {"current_bytes": 1},
        {"current_entries": 2, "current_bytes": 1, "puts": 2},
        {"hits": 1},
        {"current_entries": 65, "current_bytes": 65, "puts": 65},
        {"current_entries": 1, "current_bytes": 262145, "puts": 1},
    ],
)
def test_impossible_statistics_are_protocol_failures(patch):
    async def run():
        value = CacheStore("node-a").stats().model_dump()
        value.update(patch)
        transport = httpx.MockTransport(lambda _request: response(value))
        async with CacheRouter(membership(), transport=transport) as router:
            with pytest.raises(ProtocolError):
                await router.node_stats("node-a")

    asyncio.run(run())
