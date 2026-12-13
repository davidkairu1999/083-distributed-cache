# Architecture

## Components and ownership

`cachegrid.store.CacheStore` owns one process's bounded cache. `cachegrid.api.create_app` exposes that store through FastAPI. Three independently launched node processes have separate dictionaries, locks, PIDs and random generation IDs. No process shares values with another.

`cachegrid.routing.Membership` validates the fixed three-node manifest and stores an immutable defensive copy. `cachegrid.client.CacheRouter` selects an owner, makes exactly one HTTP request and validates its response. The CLI supplies an explicit active subset. There is no central router server, membership coordinator or background replication service.

```mermaid
flowchart LR
    C[Typed client and immutable membership] --> R[SHA-256 rendezvous owner]
    R --> A[Node A: local TTL and LRU]
    R --> B[Node B: local TTL and LRU]
    R --> D[Node C: local TTL and LRU]
```

The arrows describe possible owner choices; a particular request uses only its selected node.

## Deterministic placement

For each active node, compute SHA-256 over `b"cachegrid-v1\0" + key_utf8 + b"\0" + node_id_ascii`. Interpret the digest as an unsigned big-endian integer. The largest score wins; a digest tie uses ascending node ID. Input node ordering, endpoints, process IDs and generation IDs never affect placement. Keys are case-sensitive.

Removing a node remaps only keys that it previously owned. Re-adding it restores the original placement. Neither operation migrates values. A value written to a replacement owner under reduced membership may remain there after rejoin, while the restored original owner reports a miss. The implementation deliberately exposes this limitation instead of reading stale copies from other nodes.

The manifest hash binds the canonical sorted ID/endpoint configuration. It does not claim cluster consensus. Clients with different active subsets can route the same key differently.

## Local cache operations

An `OrderedDict` tracks least to most recently used entries. A reentrant lock covers an entire operation, including expiration, capacity checks, mutations and statistics. A stats response is one coherent snapshot. Entries hold the value, accounted byte cost and monotonic expiration deadline.

Expiration is lazy: every successful get/put/delete or stats operation purges entries whose deadline is at or before the observed monotonic time. There is no background sweeper. An expired entry can occupy memory until the next operation, while the configured allocation bounds still hold.

Before any purge or mutation, an oversized pair is rejected and only `rejected_puts` increments. Otherwise a put purges expired entries, removes the previous version of that key if present, evicts oldest entries until both limits fit, and inserts the new value as most recently used. Replacement restarts its TTL. Successful reads refresh LRU position; stats do not. Missing deletes are successful no-ops and do not increment the successful-delete count.

The cost is `len(key.encode("ascii")) + len(value.encode("utf-8"))`. It excludes runtime overhead. Each operation inspects at most 256 resident entries. TTL results use ceiling milliseconds, so a live value always reports at least one remaining millisecond; at the exact deadline it is absent.

## HTTP contracts

| Route | Result |
| --- | --- |
| `GET /health` | Ready status, node/generation identity, PID and capacity limits |
| `GET /stats` | Identity, limits, resident entries/bytes and operation counters |
| `PUT /v1/items/{key}` | Strict `{value, ttl_ms}` body; 201 new or 200 replacement |
| `GET /v1/items/{key}` | Validated value and remaining TTL, or 404 `cache_miss` |
| `DELETE /v1/items/{key}` | 200 and a boolean indicating whether a live value was removed |

Counter fields are `gets`, `hits`, `misses`, `puts`, `overwrites`, `deletes`, `expirations`, `evictions` and `rejected_puts`. The client checks `gets == hits + misses`, resident limits and entry conservation: `current_entries == puts - overwrites - deletes - expirations - evictions`. Zero entries require zero accounted bytes, and a live entry costs at least its one-byte key. Invalid schemas return 422; malformed/duplicate/nonfinite/deep JSON returns 400; oversized wire bodies or pairs return 413; slow uploads return 408. Validation errors omit submitted values.

Pydantic models forbid extras and coercion, reject boolean numeric substitutes, and bound key/value/TTL fields. The router checks successful node/key identity, generation format, status/model consistency, error identity and strict JSON. A random generation ID distinguishes node instances; it is not authentication and is not a consistency version. The router accepts a restarted node's new generation rather than pinning the first observed generation.

## Deadlines and process boundaries

The client uses `asyncio.timeout` around the entire HTTP operation, including response streaming. HTTPX inactivity timeouts add another bound; the overall deadline prevents slow byte drips from extending the operation indefinitely. Bodies are read as raw chunks with a byte cap; encoded responses, redirects and environment proxies are disabled. Cancellation closes the active response and async client. Deadline timing has ordinary event-loop scheduling and cleanup overhead; it is not a hard real-time guarantee.

The node buffers at most 16 KiB, under one three-second upload deadline, and yields between partial frames so an empty-frame stream cannot starve deadline delivery. Strict JSON rejects duplicates, nonfinite values and more than 16 container levels. Replies are capped at 32 KiB on the router to allow JSON escaping of bounded values. Server concurrency is 16, one worker, HTTP/1.1 through h11, no WebSocket protocol, backlog 32, keepalive two seconds and graceful shutdown three seconds.

For owned subprocess demonstrations, the CLI accepts a prebound inherited socket. It validates a duplicate as an IPv4 loopback TCP socket with a nonzero port, then calls `listen`. It does not rely on the nonportable `SO_ACCEPTCONN` option. Closing validation duplicates never takes ownership of the caller's original descriptor.

Only the fixed loopback endpoints from a bounded regular manifest file are usable. Symlinks, redirected path components, hardlinks, oversized files and FIFOs are rejected before a blocking file read. No uploaded code, pickle, external URL, shell execution, arbitrary file retrieval or discovery mechanism is part of the API.

## Failure semantics and deliberate omissions

Transport failure and deadlines are not cache misses. The router neither retries nor changes membership automatically. A timed-out write may already have changed its node; there is no idempotency receipt or exactly-once write claim. Separate requests are not distributed transactions.

Node restart is a cold cache. Fixed routing does not make data durable. Capacity accounting bounds stored payload and entry count, not process RSS. The base MVP does not implement replicas, quorum reads/writes, consensus, persistent snapshots, access control, TLS, automatic repair or membership convergence.

The reserved independent challenge is **bounded replicated reads and writes with documented consistency and partial-failure behavior**. It remains unimplemented for the learner.
