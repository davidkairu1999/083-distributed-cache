"""Loopback node process and explicit-membership client commands."""

import argparse
import asyncio
import json
import os
import socket
import sys
from pathlib import Path

import uvicorn

from .api import create_app
from .client import CacheRouter
from .models import NODE_IDS, CacheError
from .routing import ALGORITHM, Membership


def checked_fd(descriptor):
    """Validate a duplicate of the explicitly supplied, bound loopback stream socket."""
    if type(descriptor) is not int or descriptor < 3:
        raise ValueError("inherited descriptor must be an integer of at least 3")
    duplicate = os.dup(descriptor)
    try:
        listener = socket.socket(fileno=duplicate)
    except BaseException:
        os.close(duplicate)
        raise
    try:
        if (
            listener.family != socket.AF_INET
            or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM
        ):
            raise ValueError("descriptor must be an IPv4 stream socket")
        address = listener.getsockname()
        if address[0] != "127.0.0.1" or not 1 <= address[1] <= 65535:
            raise ValueError("descriptor must be bound to a loopback port")
        # SO_ACCEPTCONN is unsupported on some macOS/Python combinations.
        # listen also rejects a connected socket, and never changes the supplied FD's ownership.
        listener.listen(32)
        return listener
    except BaseException:
        listener.close()
        raise


def parser():
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    node = commands.add_parser("node", help="run one independent loopback cache node")
    node.add_argument("--node-id", required=True, choices=NODE_IDS)
    binding = node.add_mutually_exclusive_group()
    binding.add_argument("--port", type=int)
    binding.add_argument("--fd", type=int)
    node.add_argument("--max-entries", type=int, default=64)
    node.add_argument("--max-bytes", type=int, default=262144)
    for name in ("route", "put", "get", "delete", "stats"):
        command = commands.add_parser(name)
        command.add_argument("--nodes", required=True, type=Path)
        command.add_argument("--active", help="explicit comma-separated subset of the fixed IDs")
        command.add_argument("--deadline", type=float, default=1.0)
        if name == "stats":
            command.add_argument("--node-id", required=True, choices=NODE_IDS)
        else:
            command.add_argument("--key", required=True)
        if name == "put":
            command.add_argument("--value", required=True)
            command.add_argument("--ttl-ms", type=int, default=30000)
    return root


async def client_command(args):
    membership = Membership.from_manifest(args.nodes)
    active = args.active.split(",") if args.active is not None else None
    router = CacheRouter(membership, active_node_ids=active, deadline_seconds=args.deadline)
    if args.command == "route":
        return {
            "key": args.key,
            "node_id": router.owner(args.key),
            "algorithm": ALGORITHM,
            "active_node_ids": list(router.active_node_ids),
            "manifest_sha256": membership.manifest_sha256,
        }
    async with router:
        if args.command == "stats":
            result = await router.node_stats(args.node_id)
        elif args.command == "put":
            result = await router.put(args.key, args.value, ttl_ms=args.ttl_ms)
        else:
            result = await getattr(router, args.command)(args.key)
        return result.model_dump()


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        if args.command == "node":
            app = create_app(args.node_id, max_entries=args.max_entries, max_bytes=args.max_bytes)
            listener = None
            try:
                if args.fd is not None:
                    listener = checked_fd(args.fd)
                port = 18031 if args.port is None else args.port
                if not 1 <= port <= 65535:
                    raise ValueError("port must be between 1 and 65535")
                uvicorn.run(
                    app,
                    host="127.0.0.1",
                    port=port,
                    fd=listener.fileno() if listener is not None else None,
                    loop="asyncio",
                    http="h11",
                    ws="none",
                    workers=1,
                    backlog=32,
                    limit_concurrency=16,
                    timeout_keep_alive=2,
                    timeout_graceful_shutdown=3,
                    access_log=False,
                )
            finally:
                if listener is not None:
                    listener.close()
            return 0
        print(json.dumps(asyncio.run(client_command(args)), sort_keys=True, allow_nan=False))
        return 0
    except CacheError as error:
        result = {"code": error.code, "message": str(error), "node_id": error.node_id}
        if hasattr(error, "reason"):
            result["reason"] = error.reason
        print(json.dumps({"error": result}), file=sys.stderr)
        return 3 if error.code == "cache_miss" else 2
    except (ValueError, OSError, RecursionError) as error:
        print(
            json.dumps({"error": {"code": "invalid_input", "message": str(error)[:300]}}),
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
