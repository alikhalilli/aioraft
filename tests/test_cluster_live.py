"""Three real nodes on localhost: elections over TCP, commands through
the log, and a leader failure survived. Slower than the core tests and
the only place a clock is real."""

import asyncio

import pytest

from aioraft import KVStateMachine, RaftClient, RaftNode

CLUSTER = {
    "a": ("127.0.0.1", 7301),
    "b": ("127.0.0.1", 7302),
    "c": ("127.0.0.1", 7303),
}


async def start_cluster(tmp_path):
    nodes = {}
    for node_id in CLUSTER:
        kv = KVStateMachine()
        node = RaftNode(node_id, CLUSTER, tmp_path / node_id, kv.apply)
        await node.start()
        nodes[node_id] = (node, kv)
    return nodes


async def wait_for_leader(nodes, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        leaders = [n for n, _ in nodes.values() if n.is_leader]
        if len(leaders) == 1:
            return leaders[0]
        await asyncio.sleep(0.05)
    raise TimeoutError("no single leader emerged")


@pytest.mark.asyncio
async def test_replicated_kv_and_leader_failover(tmp_path):
    nodes = await start_cluster(tmp_path)
    try:
        leader = await wait_for_leader(nodes)
        client = RaftClient(CLUSTER)

        await client.set("answer", 41)
        assert await client.get("answer") == 41

        # every node applied the same entries
        await asyncio.sleep(0.3)
        snapshots = [
            kv.snapshot() for n, kv in nodes.values() if n.core.commit_index >= 1
        ]
        assert len(snapshots) >= 2
        assert all(s.get("answer") == 41 for s in snapshots)

        # kill the leader; the cluster must re-elect and keep serving
        await leader.stop()
        del nodes[leader.node_id]
        await wait_for_leader(nodes)
        client2 = RaftClient(CLUSTER)
        await client2.set("after-failover", True)
        assert await client2.get("after-failover") is True
        assert await client2.get("answer") == 41
    finally:
        for n, _ in nodes.values():
            await n.stop()
