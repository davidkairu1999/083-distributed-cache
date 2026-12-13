# Project 083 — Distributed Cache

Cachegrid runs three independent local HTTP cache nodes and routes typed client operations using SHA-256 rendezvous hashing. Each node owns an in-memory TTL/LRU cache. A failed owner produces an explicit error; changing membership requires a new client configuration.

The base implementation has **no replication, persistence, automatic failover, membership discovery or data migration**. Restarting a node loses its contents. The independent replication challenge remains unimplemented.

## Reproducible setup

Use Python 3.12 on macOS or Linux. Run commands from this repository. Dependencies are pinned with hashes; no model download, Docker service or external API is required.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/pytest
.venv/bin/ruff check .
.venv/bin/ruff format --check .
```

Run the actual multiprocess demonstration when the local runtime slot is free:

```sh
.venv/bin/python scripts/demo.py
```

The demonstration starts three owned node processes on prebound ephemeral loopback sockets, exercises the real HTTP router, retains observed results, and stops its processes and listeners. Its assertions cover distribution, TTL, LRU, byte pressure, fixed ownership during failure, explicit membership changes and cold rejoin. A failing demonstration preserves its partial receipt. See [verification](docs/verification.md) for the distinction between deterministic tests, direct execution and installed-wheel execution.

## Manual local use

Run each node in a separate terminal and stop it with Ctrl-C:

```sh
.venv/bin/cachegrid node --node-id node-a --port 18031
.venv/bin/cachegrid node --node-id node-b --port 18032
.venv/bin/cachegrid node --node-id node-c --port 18033
```

Create `nodes.json` in the project directory:

```json
{"schema_version":1,"nodes":[
  {"id":"node-a","url":"http://127.0.0.1:18031"},
  {"id":"node-b","url":"http://127.0.0.1:18032"},
  {"id":"node-c","url":"http://127.0.0.1:18033"}
]}
```

```sh
.venv/bin/cachegrid route --nodes nodes.json --key demo-004
.venv/bin/cachegrid put --nodes nodes.json --key demo-004 --value "fictional sample" --ttl-ms 30000
.venv/bin/cachegrid get --nodes nodes.json --key demo-004
.venv/bin/cachegrid stats --nodes nodes.json --node-id node-b
.venv/bin/cachegrid delete --nodes nodes.json --key demo-004
```

Client commands accept `--deadline 1.0` (0.05–5 seconds). `--active node-a,node-c` explicitly changes routing; it does not move old values or make removed-node data available. All three IDs and distinct loopback endpoints remain required in the manifest. `route` is pure and requires no running node. Successful commands return JSON; misses exit 3, other handled errors exit 2.

## Typed Python client

```python
import asyncio
from pathlib import Path
from cachegrid.client import CacheRouter
from cachegrid.models import CacheMiss, NodeUnavailable
from cachegrid.routing import Membership

async def example():
    membership = Membership.from_manifest(Path("nodes.json"))
    async with CacheRouter(membership, deadline_seconds=1.0) as router:
        await router.put("example", "synthetic value", ttl_ms=30000)
        result = await router.get("example")  # validated, frozen CachedValue
        print(result.model_dump())

asyncio.run(example())
```

`CacheMiss` means a validated response from the selected node reported absence or expiry. `NodeUnavailable` means a deadline, transport failure or HTTP 503. `ProtocolError` rejects invalid or mismatched responses. `NodeRejected` reports an oversized key/value pair for that node. A write timeout leaves the write outcome unknown; the client does not retry it.

## Bounds and scope

| Boundary | Limit |
| --- | --- |
| Node IDs | `node-a`, `node-b`, `node-c` |
| Key | 1–64 ASCII letters/digits/`._:-`; first character alphanumeric |
| Value | Strict UTF-8 string, at most 4,096 encoded bytes; empty is valid |
| TTL | Strict integer 50–60,000 ms; default 30,000 ms |
| Per-node entries | Default 64; configurable 1–256 |
| Per-node accounted bytes | Default 262,144; configurable 128–1,048,576 |
| HTTP request / reply | 16 KiB / 32 KiB; JSON at most 16 container levels |
| Request upload | Overall three-second deadline |
| Client operation | Overall 0.05–5-second deadline; default one second |

The memory budget counts encoded key plus value bytes, not Python objects, allocator overhead, network buffers or total RSS. The entry bound also constrains metadata. JSON escaping has its own wire-size bound: a raw value within 4,096 bytes can still exceed the 16 KiB request bound when heavily escaped. Such requests are rejected before client transport.

Nodes bind only IPv4 loopback. This is a trusted local educational deployment without authentication or TLS, not a production cache service or an OS sandbox. TTL uses each process's monotonic clock; clients do not compare clocks across machines.

Read the [architecture](docs/architecture.md), [learning guide](docs/learning-guide.md), [verification record](docs/verification.md), and [project report](docs/project-report.md). Personal review, walkthrough and independent implementation remain pending.

## Verification snapshot

The local release gate passed 148 tests with 96.41% statement and 87.33% branch coverage of the application package. Python audit: 53 distributions, zero known findings. All nine actual three-node scenarios passed both directly and from an isolated installed wheel; owned processes, listeners and temporary state were cleaned up. See [measured evidence](docs/verification.md). Publication and matching CI are recorded separately from personal learning.
