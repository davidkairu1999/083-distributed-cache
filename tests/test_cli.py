import json
import os
import socket

import pytest

from cachegrid.__main__ import checked_fd, main
from cachegrid.models import CacheMiss, NodeUnavailable


def test_fd_validation_keeps_original_owned_and_accepts_loopback_listener():
    with socket.socket() as original:
        original.bind(("127.0.0.1", 0))
        duplicate = checked_fd(original.fileno())
        assert duplicate.getsockname() == original.getsockname()
        assert duplicate.fileno() != original.fileno()
        duplicate.close()
        assert original.fileno() >= 0
        original.listen(1)


@pytest.mark.parametrize("kind", ["unbound", "wildcard", "udp", "pipe", "connected"])
def test_invalid_fd_rejected_without_taking_original_ownership(kind):
    if kind == "pipe":
        read, write = os.pipe()
        try:
            with pytest.raises((ValueError, OSError)):
                checked_fd(read)
            os.fstat(read)
        finally:
            os.close(read)
            os.close(write)
        return
    with socket.socket(type=socket.SOCK_DGRAM if kind == "udp" else socket.SOCK_STREAM) as source:
        if kind == "wildcard":
            source.bind(("0.0.0.0", 0))
        elif kind == "udp":
            source.bind(("127.0.0.1", 0))
        elif kind == "connected":
            with socket.socket() as server:
                server.bind(("127.0.0.1", 0))
                server.listen(1)
                source.connect(server.getsockname())
                connection, _ = server.accept()
                with connection, pytest.raises((ValueError, OSError)):
                    checked_fd(source.fileno())
            assert source.fileno() >= 0
            return
        with pytest.raises((ValueError, OSError)):
            checked_fd(source.fileno())
        assert source.fileno() >= 0


@pytest.mark.parametrize("descriptor", [True, -1, 0, 1, 2, "3"])
def test_invalid_descriptor_types(descriptor):
    with pytest.raises(ValueError):
        checked_fd(descriptor)


def test_node_runtime_settings_and_duplicate_cleanup(monkeypatch):
    captured = {}

    def run(_app, **kwargs):
        captured.update(kwargs)
        assert os.fstat(kwargs["fd"])

    monkeypatch.setattr("cachegrid.__main__.uvicorn.run", run)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        assert (
            main(
                [
                    "node",
                    "--node-id",
                    "node-a",
                    "--fd",
                    str(listener.fileno()),
                    "--max-entries",
                    "4",
                    "--max-bytes",
                    "128",
                ]
            )
            == 0
        )
        os.fstat(listener.fileno())
        with pytest.raises(OSError):
            os.fstat(captured["fd"])
    assert (captured["loop"], captured["http"], captured["ws"]) == ("asyncio", "h11", "none")
    assert captured["workers"] == 1 and captured["host"] == "127.0.0.1"
    assert captured["limit_concurrency"] == 16


def test_route_command_needs_no_network(tmp_path, capsys):
    path = tmp_path / "nodes.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "nodes": [
                    {"id": node, "url": f"http://127.0.0.1:{18031 + index}"}
                    for index, node in enumerate(("node-a", "node-b", "node-c"))
                ],
            }
        )
    )
    assert main(["route", "--nodes", str(path), "--key", "demo-004"]) == 0
    assert json.loads(capsys.readouterr().out)["node_id"] == "node-b"
    assert (
        main(["route", "--nodes", str(path), "--key", "demo-004", "--active", "node-a,node-c"]) == 0
    )
    assert json.loads(capsys.readouterr().out)["node_id"] == "node-a"


def test_cli_errors_are_explicit_and_do_not_print_cached_values(monkeypatch, capsys):
    async def missing(_args):
        raise CacheMiss(node_id="node-a", key="a", generation_id="a" * 32)

    monkeypatch.setattr("cachegrid.__main__.client_command", missing)
    assert main(["get", "--nodes", "unused.json", "--key", "a"]) == 3
    assert json.loads(capsys.readouterr().err)["error"]["code"] == "cache_miss"

    async def unavailable(_args):
        raise NodeUnavailable("node-a", "deadline")

    monkeypatch.setattr("cachegrid.__main__.client_command", unavailable)
    assert main(["get", "--nodes", "unused.json", "--key", "a"]) == 2
    assert json.loads(capsys.readouterr().err)["error"]["reason"] == "deadline"
    assert main(["node", "--node-id", "node-a", "--port", "0"]) == 2
    assert json.loads(capsys.readouterr().err)["error"]["code"] == "invalid_input"
