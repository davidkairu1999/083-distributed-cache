"""Loopback node API. Every value remains local to one process."""

import asyncio
import os

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .models import MAX_BODY_BYTES, CacheError, Key, PutRequest
from .routing import strict_json
from .store import CacheStore

UPLOAD_SECONDS = 3.0


async def _error(send, status, code, message):
    response = JSONResponse({"error": {"code": code, "message": message}}, status_code=status)
    await response({"type": "http"}, None, send)


class BodyLimitMiddleware:
    """Read at most one bounded request body under an overall upload deadline."""

    def __init__(self, app, *, upload_seconds=UPLOAD_SECONDS):
        self.app, self.upload_seconds = app, upload_seconds

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        body = bytearray()
        try:
            async with asyncio.timeout(self.upload_seconds):
                while True:
                    event = await receive()
                    if event["type"] == "http.disconnect":
                        return
                    chunk = event.get("body", b"")
                    if len(body) + len(chunk) > MAX_BODY_BYTES:
                        return await _error(
                            send, 413, "body_too_large", "Request body is too large."
                        )
                    body.extend(chunk)
                    if not event.get("more_body", False):
                        break
                    await asyncio.sleep(0)
        except TimeoutError:
            return await _error(send, 408, "upload_deadline", "Request body deadline expired.")
        if body:
            try:
                strict_json(bytes(body))
            except (ValueError, UnicodeError, RecursionError, OverflowError):
                return await _error(
                    send, 400, "invalid_json", "Request JSON is invalid or too deep."
                )

        delivered = False

        async def replay():
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


def create_app(node_id, *, max_entries=64, max_bytes=262144, store=None):
    cache = (
        store
        if store is not None
        else CacheStore(node_id, max_entries=max_entries, max_bytes=max_bytes)
    )
    if cache.node_id != node_id:
        raise ValueError("store and node IDs differ")
    app = FastAPI(title="Cachegrid node", docs_url=None, redoc_url=None, openapi_url=None)
    app.state.cache = cache
    app.add_middleware(BodyLimitMiddleware)

    @app.exception_handler(CacheError)
    async def cache_error(_request: Request, error: CacheError):
        payload = {
            "code": error.code,
            "message": str(error),
            "node_id": cache.node_id,
            "generation_id": cache.generation_id,
        }
        if error.key is not None:
            payload["key"] = error.key
        return JSONResponse({"error": payload}, status_code=error.status)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(_request, error):
        # Avoid reflecting arbitrary values, including NaN and user-provided text.
        return JSONResponse(
            {
                "error": {
                    "code": "invalid_request",
                    "message": "Invalid request.",
                    "field_error_count": len(error.errors()),
                }
            },
            status_code=422,
        )

    @app.get("/health")
    def health():
        return {
            "status": "ready",
            "node_id": cache.node_id,
            "generation_id": cache.generation_id,
            "pid": os.getpid(),
            "max_entries": cache.max_entries,
            "max_bytes": cache.max_bytes,
        }

    @app.get("/stats")
    def stats():
        return cache.stats()

    @app.put("/v1/items/{key}")
    def put(key: Key, request: PutRequest):
        value = cache.put(key, request.value, ttl_ms=request.ttl_ms)
        return JSONResponse(value.model_dump(), status_code=200 if value.replaced else 201)

    @app.get("/v1/items/{key}")
    def get(key: Key):
        return cache.get(key)

    @app.delete("/v1/items/{key}")
    def delete(key: Key):
        return cache.delete(key)

    return app
