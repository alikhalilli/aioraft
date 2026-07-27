"""Run one node of a key-value cluster.

    python -m aioraft --id a \
        --cluster a=127.0.0.1:7101,b=127.0.0.1:7102,c=127.0.0.1:7103 \
        --data /tmp/aioraft/a

Start three of these, then talk to any of them:

    >>> from aioraft import RaftClient
    >>> client = RaftClient({"a": ("127.0.0.1", 7101), ...})
    >>> await client.set("k", "v")
    >>> await client.get("k")
    'v'
"""

from __future__ import annotations

import argparse
import asyncio

from .kv import KVStateMachine
from .node import RaftNode


def parse_cluster(spec: str) -> dict[str, tuple[str, int]]:
    cluster: dict[str, tuple[str, int]] = {}
    for part in spec.split(","):
        node_id, addr = part.split("=", 1)
        host, port = addr.rsplit(":", 1)
        cluster[node_id.strip()] = (host.strip(), int(port))
    return cluster


async def main() -> None:
    parser = argparse.ArgumentParser(prog="aioraft")
    parser.add_argument("--id", required=True, help="this node's id")
    parser.add_argument(
        "--cluster", required=True, help="id=host:port pairs, comma-separated"
    )
    parser.add_argument("--data", required=True, help="directory for durable state")
    args = parser.parse_args()

    cluster = parse_cluster(args.cluster)
    kv = KVStateMachine()
    node = RaftNode(args.id, cluster, args.data, kv.apply)
    await node.start()
    print(f"aioraft node {args.id} up on {cluster[args.id]}")
    try:
        await asyncio.Event().wait()
    finally:
        await node.stop()


if __name__ == "__main__":
    asyncio.run(main())
