"""Observe three real cache nodes; preserve partial evidence and owned cleanup."""

import asyncio
import hashlib
import json
import os
import platform
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path

import httpx

from cachegrid.client import CacheRouter
from cachegrid.models import CacheMiss, NodeIdentity, NodeRejected, NodeUnavailable
from cachegrid.routing import ALGORITHM, Membership

NODES = ("node-a", "node-b", "node-c")
CANDIDATES = tuple(f"demo-{index:03}" for index in range(64))
INITIAL = {
    "node-a": ("demo-002", "demo-003", "demo-013"),
    "node-b": ("demo-004", "demo-005", "demo-006"),
    "node-c": ("demo-000", "demo-001", "demo-008"),
}
# Frozen standard-library design vectors precede the application implementation.
FROZEN = {
    **{key: node for node, keys in INITIAL.items() for key in keys},
    "demo-018": "node-a",
    "demo-019": "node-a",
    "demo-021": "node-a",
    "demo-029": "node-a",
    "demo-009": "node-c",
}
MAX_LOG_BYTES = 100000
MAX_TRANSCRIPT_BYTES = 16000


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def fingerprint(owners, active):
    return hashlib.sha256(
        encoded({"algorithm": ALGORITHM, "active_node_ids": sorted(active), "owners": owners})
    ).hexdigest()


def reference_owner(key, nodes=NODES):
    """Independent direct implementation of the frozen byte-level design rule."""
    winner = None
    best = -1
    for node in sorted(nodes):
        material = b"cachegrid-v1\0" + key.encode("utf-8") + b"\0" + node.encode("ascii")
        score = int.from_bytes(hashlib.sha256(material).digest(), "big")
        if score > best:
            winner, best = node, score
    return winner


def output_path(path, root, *, directory=False):
    path = Path(path)
    if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
        raise RuntimeError("redirected demonstration output")
    if path.exists():
        info = path.stat()
        if directory:
            if not stat.S_ISDIR(info.st_mode):
                raise RuntimeError("demonstration directory has wrong type")
        elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise RuntimeError("demonstration output must be a single-link regular file")
    return path


def miss_receipt(error):
    return {
        "code": error.code,
        "node_id": error.node_id,
        "generation_id": error.generation_id,
        "key": error.key,
    }


async def require_miss(router, key, node):
    try:
        await router.get(key)
    except CacheMiss as error:
        assert error.node_id == node and error.key == key
        return miss_receipt(error)
    raise AssertionError("expected an actual selected-node cache miss")


class Lab:
    """Keep exact handles; children inherit the demonstration's process group."""

    def __init__(self, work):
        self.work = work
        self.children = []
        self.logs = []
        self.ports = set()
        self.urls = {}
        self.nodes = {}
        self.generations = {}
        self.process_evidence = []
        self.routers = []

    async def start_node(self, node):
        generation = self.generations.get(node, 0) + 1
        self.generations[node] = generation
        name = f"{node}-{generation}"
        port = int(self.urls[node].rsplit(":", 1)[1]) if node in self.urls else 0
        with socket.socket() as endpoint:
            endpoint.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            endpoint.bind(("127.0.0.1", port))
            endpoint.listen(32)
            selected = endpoint.getsockname()[1]
            self.ports.add(selected)
            self.urls[node] = f"http://127.0.0.1:{selected}"
            log = output_path(self.work / f"{name}.jsonl", self.work).open("w")
            self.logs.append(log)
            child = subprocess.Popen(
                [
                    sys.executable,
                    "-I",
                    "-m",
                    "cachegrid",
                    "node",
                    "--node-id",
                    node,
                    "--fd",
                    str(endpoint.fileno()),
                    "--max-entries",
                    "4",
                    "--max-bytes",
                    "128",
                ],
                cwd=self.work,
                stdout=log,
                stderr=log,
                pass_fds=(endpoint.fileno(),),
            )
        self.children.append(child)
        self.nodes[node] = child
        observation = {"node_id": node, "pid": child.pid, "url": self.urls[node]}
        self.process_evidence.append(observation)
        async with httpx.AsyncClient(
            trust_env=False, follow_redirects=False, timeout=0.5
        ) as client:
            async with asyncio.timeout(12):
                while True:
                    if child.poll() is not None:
                        raise AssertionError(f"{node} exited before readiness")
                    try:
                        response = await client.get(self.urls[node] + "/health")
                        if response.status_code == 200:
                            assert len(response.content) <= 4096
                            health = response.json()
                            identity = NodeIdentity.model_validate(
                                {key: health[key] for key in ("node_id", "generation_id")}
                            )
                            assert identity.node_id == node
                            assert health["pid"] == child.pid and health["status"] == "ready"
                            assert health["max_entries"] == 4 and health["max_bytes"] == 128
                            observation["generation_id"] = identity.generation_id
                            return health
                    except httpx.HTTPError:
                        pass
                    await asyncio.sleep(0.025)

    def membership(self):
        value = {
            "schema_version": 1,
            "nodes": [{"id": node, "url": self.urls[node]} for node in NODES],
        }
        path = output_path(self.work / "nodes.json", self.work)
        path.write_bytes(encoded(value) + b"\n")
        return Membership.from_manifest(path), value, hashlib.sha256(path.read_bytes()).hexdigest()

    @staticmethod
    def stop(child):
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)
        assert child.poll() is not None

    def stop_node(self, node):
        child = self.nodes[node]
        self.stop(child)
        port = int(self.urls[node].rsplit(":", 1)[1])
        with socket.socket() as probe:
            probe.settimeout(0.2)
            assert probe.connect_ex(("127.0.0.1", port)) != 0
        return {"node_id": node, "pid": child.pid, "exit_code": child.returncode}

    def close(self):
        errors = []
        for child in reversed(self.children):
            try:
                self.stop(child)
            except Exception as error:
                errors.append(type(error).__name__)
        for log in self.logs:
            try:
                log.close()
            except OSError as error:
                errors.append(type(error).__name__)
        closed = True
        for port in self.ports:
            with socket.socket() as probe:
                probe.settimeout(0.2)
                closed &= probe.connect_ex(("127.0.0.1", port)) != 0
        return {
            "owned_processes_exited": all(child.poll() is not None for child in self.children),
            "owned_listeners_closed": closed,
            "owned_log_descriptors_closed": all(log.closed for log in self.logs),
            "typed_clients_closed": all(router._client is None for router in self.routers),
            "all_cleanup_attempts_succeeded": not errors,
        }


@asynccontextmanager
async def routing_client(lab, membership, active=None):
    router = CacheRouter(membership, active_node_ids=active, deadline_seconds=1.0)
    lab.routers.append(router)
    async with router:
        yield router


async def exercise(lab, result):
    checks = result["checks"]
    result["stage"] = "start_nodes"
    health = {}
    result["initial_health"] = health
    for node in NODES:
        health[node] = await lab.start_node(node)
    assert len({item["pid"] for item in health.values()}) == 3
    assert all(child.poll() is None for child in lab.nodes.values())
    assert len({item["generation_id"] for item in health.values()}) == 3
    membership, manifest, file_hash = lab.membership()
    result["membership"] = {
        "manifest": manifest,
        "normalized_manifest_sha256": membership.manifest_sha256,
        "manifest_file_sha256": file_hash,
    }
    checks["three_independent_owned_nodes"] = True
    expected = {key: reference_owner(key) for key in CANDIDATES}
    assert all(expected[key] == node for key, node in FROZEN.items())
    counts = {node: sum(owner == node for owner in expected.values()) for node in NODES}
    assert counts == {"node-a": 19, "node-b": 25, "node-c": 20}
    result["routing"] = {"reference_candidate_counts": counts}
    async with routing_client(lab, membership) as router:
        actual = {key: router.owner(key) for key in CANDIDATES}
        assert actual == expected
        result["routing"].update(
            initial_owners=actual, initial_fingerprint=fingerprint(actual, NODES)
        )
        result["stage"] = "distribution"
        written = {}
        read = {}
        result["distribution"] = {"writes": written, "reads": read}
        for node, keys in INITIAL.items():
            for key in keys:
                value = "val-" + key
                assert len(key.encode()) + len(value.encode()) == 20
                receipt = await router.put(key, value, ttl_ms=60000)
                written[key] = receipt.model_dump()
                assert receipt.node_id == node and not receipt.replaced
                assert receipt.evicted_count == 0
        for node, keys in INITIAL.items():
            for key in keys:
                receipt = await router.get(key)
                read[key] = receipt.model_dump()
                assert receipt.node_id == node and receipt.value == "val-" + key
        initial_stats = {}
        result["distribution"]["node_stats"] = initial_stats
        for node in NODES:
            stats = await router.node_stats(node)
            initial_stats[node] = stats.model_dump()
            assert stats.pid == health[node]["pid"]
            assert stats.current_entries == 3 and stats.current_bytes == 60
            assert stats.puts == 3 and stats.evictions == 0
        checks["actual_http_distribution_and_utf8_accounting"] = True

        result["stage"] = "routing_reconstruction"
        permuted = dict(manifest, nodes=list(reversed(manifest["nodes"])))
        rebuilt = Membership.from_dict(permuted)
        assert rebuilt.manifest_sha256 == membership.manifest_sha256
        async with routing_client(lab, rebuilt) as reconstructed:
            reconstructed_map = {key: reconstructed.owner(key) for key in CANDIDATES}
            assert reconstructed_map == actual
            for keys in INITIAL.values():
                for key in keys:
                    assert (await reconstructed.get(key)).value == "val-" + key
        result["routing"]["reconstructed_fingerprint"] = fingerprint(reconstructed_map, NODES)
        checks["independent_vectors_and_reconstructed_routing"] = True

        result["stage"] = "lru_eviction"
        assert (await router.get("demo-002")).value == "val-demo-002"
        fourth = await router.put("demo-018", "val-demo-018", ttl_ms=60000)
        fifth = await router.put("demo-019", "val-demo-019", ttl_ms=60000)
        result["lru"] = {"fourth": fourth.model_dump(), "fifth": fifth.model_dump()}
        assert fourth.evicted_count == 0 and fifth.evicted_count == 1
        result["lru"]["evicted_miss"] = await require_miss(router, "demo-003", "node-a")
        result["lru"]["refreshed_hit"] = (await router.get("demo-002")).model_dump()
        assert result["lru"]["refreshed_hit"]["value"] == "val-demo-002"
        lru_stats = await router.node_stats("node-a")
        result["lru"]["stats"] = lru_stats.model_dump()
        assert lru_stats.current_entries == 4 and lru_stats.current_bytes == 80
        assert lru_stats.evictions == 1
        checks["actual_lru_refresh_and_count_eviction"] = True

        result["stage"] = "byte_eviction_and_rejection"
        value = "é" * 40
        byte_write = await router.put("demo-021", value, ttl_ms=60000)
        stats = await router.node_stats("node-a")
        result["byte_pressure"] = {
            "write": byte_write.model_dump(),
            "stats": stats.model_dump(),
            "inserted_value_utf8_bytes": len(value.encode("utf-8")),
            "inserted_pair_bytes": len("demo-021") + len(value.encode("utf-8")),
        }
        assert byte_write.evicted_count == 2
        assert stats.current_entries == 3 and stats.current_bytes == 128
        assert stats.evictions == lru_stats.evictions + 2
        before = stats.model_dump()
        try:
            await router.put("demo-029", "x" * 121, ttl_ms=60000)
        except NodeRejected as error:
            assert error.code == "value_too_large" and error.node_id == "node-a"
            result["byte_pressure"]["rejection"] = {"code": error.code, "node_id": error.node_id}
        else:
            raise AssertionError("oversized pair was accepted")
        after = (await router.node_stats("node-a")).model_dump()
        expected_after = dict(before, rejected_puts=before["rejected_puts"] + 1)
        assert after == expected_after
        result["byte_pressure"]["after_rejection"] = after
        assert (await router.get("demo-021")).value == value
        for key in ("demo-019", "demo-002"):
            assert (await router.get(key)).value == "val-" + key
        for key in ("demo-013", "demo-018"):
            await require_miss(router, key, "node-a")
        checks["actual_byte_eviction_and_atomic_oversize_rejection"] = True

        result["stage"] = "real_ttl_expiration"
        before_ttl = await router.node_stats("node-c")
        ttl_start = time.monotonic()
        ttl_write = await router.put("demo-009", "expires", ttl_ms=500)
        ttl_hit = await router.get("demo-009")
        assert ttl_hit.value == "expires" and 0 < ttl_hit.ttl_remaining_ms <= 500
        result["ttl"] = {"write": ttl_write.model_dump(), "initial_hit": ttl_hit.model_dump()}
        polls = 0
        async with asyncio.timeout(3):
            while True:
                polls += 1
                try:
                    await router.get("demo-009")
                except CacheMiss as error:
                    assert error.node_id == "node-c"
                    result["ttl"]["expired_miss"] = miss_receipt(error)
                    break
                await asyncio.sleep(0.025)
        after_ttl = await router.node_stats("node-c")
        result["ttl"].update(
            observed_seconds=round(time.monotonic() - ttl_start, 6),
            polls=polls,
            stats=after_ttl.model_dump(),
        )
        assert ttl_write.evicted_count == 0
        assert after_ttl.expirations == before_ttl.expirations + 1
        assert after_ttl.current_entries == before_ttl.current_entries == 3
        assert after_ttl.current_bytes == before_ttl.current_bytes == 60
        assert after_ttl.evictions == before_ttl.evictions
        checks["actual_clock_ttl_expiration_reclaims_bytes"] = True

        result["stage"] = "owner_failure"
        failed_key = "demo-004"
        owner = router.owner(failed_key)
        assert owner == "node-b"
        result["failure"] = {"stopped": lab.stop_node("node-b")}
        failure_start = time.monotonic()
        try:
            await router.get(failed_key)
        except NodeUnavailable as error:
            assert error.node_id == "node-b" and error.reason in ("transport", "deadline")
            result["failure"]["unavailable"] = {
                "code": error.code,
                "node_id": error.node_id,
                "reason": error.reason,
                "observed_seconds": round(time.monotonic() - failure_start, 6),
            }
        else:
            raise AssertionError("failed owner did not produce explicit unavailability")
        assert router.owner(failed_key) == owner
        unaffected = await router.get("demo-000")
        assert unaffected.value == "val-demo-000" and unaffected.node_id == "node-c"
        result["failure"]["unaffected_hit"] = unaffected.model_dump()
        checks["actual_node_failure_without_hidden_fallback"] = True

        result["stage"] = "explicit_membership_removal"
        active = ("node-a", "node-c")
        async with routing_client(lab, membership, active) as reduced:
            remapped = {key: reduced.owner(key) for key in CANDIDATES}
            assert remapped == {key: reference_owner(key, active) for key in CANDIDATES}
            moved = [key for key in CANDIDATES if remapped[key] != actual[key]]
            assert moved == [key for key in CANDIDATES if actual[key] == "node-b"]
            assert len(moved) == 25 and reduced.owner(failed_key) == "node-a"
            result["routing"].update(
                reduced_changed_owners={key: remapped[key] for key in moved},
                reduced_fingerprint=fingerprint(remapped, active),
                moved_key_count=len(moved),
                unchanged_owner_count=len(CANDIDATES) - len(moved),
            )
            result["membership_change"] = {
                "initial_remapped_miss": await require_miss(reduced, failed_key, "node-a")
            }
            replacement = "replacement-after-removal"
            replacement_write = await reduced.put(failed_key, replacement, ttl_ms=60000)
            replacement_hit = await reduced.get(failed_key)
            assert replacement_hit.value == replacement and replacement_hit.node_id == "node-a"
            result["membership_change"].update(
                replacement_write=replacement_write.model_dump(),
                replacement_hit=replacement_hit.model_dump(),
            )
            checks["explicit_removal_only_remaps_removed_owner_keys"] = True

            result["stage"] = "cold_restart_and_rejoin"
            new_health = await lab.start_node("node-b")
            assert new_health["pid"] != health["node-b"]["pid"]
            assert new_health["generation_id"] != health["node-b"]["generation_id"]
            result["restart"] = {"health": new_health}
            async with routing_client(lab, membership) as restored:
                restored_map = {key: restored.owner(key) for key in CANDIDATES}
                assert restored_map == actual
                result["routing"]["rejoined_fingerprint"] = fingerprint(restored_map, NODES)
                empty = await restored.node_stats("node-b")
                assert empty.current_entries == empty.current_bytes == empty.puts == empty.gets == 0
                result["restart"]["cold_stats"] = empty.model_dump()
                result["restart"]["cold_miss"] = await require_miss(restored, failed_key, "node-b")
                assert (
                    result["restart"]["cold_miss"]["generation_id"] == new_health["generation_id"]
                )
                orphan = await reduced.get(failed_key)
                assert orphan.value == replacement and orphan.node_id == "node-a"
                result["restart"]["explicit_reduced_copy_still_exists"] = orphan.model_dump()
                result["final_stats"] = {
                    node: (await restored.node_stats(node)).model_dump() for node in NODES
                }
            checks["cold_restart_rejoin_has_no_replication_or_fallback"] = True
    result["stage"] = "scenarios_passed"
    assert len(checks) == 9 and all(checks.values())


def main():
    root = Path.cwd().resolve()
    scratch = output_path(root / ".scratch", root, directory=True)
    evidence = Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(root / "evidence")))
    evidence = output_path(evidence, root, directory=True)
    scratch.mkdir(parents=True, exist_ok=True)
    evidence.mkdir(parents=True, exist_ok=True)
    for name in ("runtime.json", "cache-evaluation.json"):
        output_path(evidence / name, root)
    output_path(evidence / "runtime-logs", root, directory=True)
    result = {
        "status": "FAIL",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "runtime_kind": "three independent subprocesses and actual loopback HTTP",
        "configuration": {
            "algorithm": ALGORITHM,
            "nodes": list(NODES),
            "max_entries_per_node": 4,
            "accounted_bytes_per_node": 128,
            "candidate_key_count": 64,
            "long_ttl_ms": 60000,
            "expiry_ttl_ms": 500,
            "client_deadline_seconds": 1.0,
        },
        "checks": {},
    }
    started = time.monotonic()
    temporary = None
    previous = {}

    def interrupted(signum, _frame):
        raise InterruptedError(f"owned cache demonstration interrupted by signal {signum}")

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.signal(sig, interrupted)
    try:
        with tempfile.TemporaryDirectory(prefix="cache-runtime-", dir=scratch) as directory:
            temporary = Path(directory)
            lab = Lab(temporary)
            try:
                asyncio.run(exercise(lab, result))
                result["status"] = "PASS"
            finally:
                # Repeated signals must not interrupt attempts to stop other owned children.
                for sig in previous:
                    signal.signal(sig, signal.SIG_IGN)
                result["cleanup"] = lab.close()
                result["processes"] = lab.process_evidence
                if not all(result["cleanup"].values()):
                    result["status"] = "FAIL"
                logs = output_path(evidence / "runtime-logs", root, directory=True)
                logs.mkdir(exist_ok=True)
                result["retained_child_logs"] = {}
                for log in sorted(temporary.glob("*.jsonl")):
                    size = log.stat().st_size
                    with log.open("rb") as stream:
                        retained = stream.read(MAX_LOG_BYTES)
                    output_path(logs / log.name, root).write_bytes(retained)
                    result["retained_child_logs"][log.name] = {
                        "sha256": hashlib.sha256(retained).hexdigest(),
                        "retained_bytes": len(retained),
                        "observed_bytes": size,
                        "truncated": size > len(retained),
                    }
    except BaseException as error:
        result["status"] = "FAIL"
        result["failure"] = result.get("failure", {}) | {
            "exception_type": type(error).__name__,
            "exception_message": str(error)[:300],
        }
        raise
    finally:
        result.setdefault("cleanup", {})["owned_temporary_state_removed"] = (
            temporary is None or not temporary.exists()
        )
        if not all(result["cleanup"].values()):
            result["status"] = "FAIL"
        result["observed_seconds"] = round(time.monotonic() - started, 6)
        raw = encoded(result) + b"\n"
        if len(raw) > MAX_TRANSCRIPT_BYTES:
            result["status"] = "FAIL"
            result["receipt_size_limit_exceeded"] = True
            raw = encoded(result) + b"\n"
        for name in ("runtime.json", "cache-evaluation.json"):
            output_path(evidence / name, root).write_bytes(raw)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        sys.stdout.write(raw.decode())
    if result["status"] != "PASS":
        raise RuntimeError("cache demonstration or cleanup failed")


if __name__ == "__main__":
    main()
