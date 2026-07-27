"""A cluster client that follows the leader.

Send to any node. A follower answers with a leader hint and the client
moves; if nobody is leader yet (an election in flight), it backs off
and retries. §8 of the paper calls this the client's half of
linearizable semantics.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from .messages import ClientReply, ClientRequest, decode, encode
from .transport import read_frame, write_frame


class RaftClient:
    def __init__(
        self,
        cluster: dict[str, tuple[str, int]],
        *,
        timeout: float = 5.0,
    ) -> None:
        self.cluster = dict(cluster)
        self.timeout = timeout
        self._preferred: str | None = None

    async def execute(self, command: dict) -> Any:
        """Run one command against the cluster and return the state
        machine's result."""
        deadline = asyncio.get_running_loop().time() + self.timeout
        nodes = list(self.cluster)
        attempt = 0
        while asyncio.get_running_loop().time() < deadline:
            node = self._preferred or nodes[attempt % len(nodes)]
            attempt += 1
            reply = await self._ask(node, command)
            if reply is None:
                self._preferred = None
                await asyncio.sleep(0.05)
                continue
            if reply.ok:
                self._preferred = node
                return reply.result
            self._preferred = (
                reply.leader_hint if reply.leader_hint in self.cluster else None
            )
            await asyncio.sleep(0.05)
        raise TimeoutError("no leader answered in time")

    async def _ask(self, node: str, command: dict) -> ClientReply | None:
        host, port = self.cluster[node]
        try:
            reader, writer = await asyncio.open_connection(host, port)
        except OSError:
            return None
        try:
            req = ClientRequest(request_id=uuid.uuid4().hex, command=command)
            write_frame(writer, encode("client", req))
            await writer.drain()
            wire = await asyncio.wait_for(read_frame(reader), timeout=1.0)
            if wire is None:
                return None
            _, msg = decode(wire)
            return msg if isinstance(msg, ClientReply) else None
        except (asyncio.TimeoutError, ConnectionError, OSError):
            return None
        finally:
            writer.close()

    # convenience verbs for the KV state machine
    async def set(self, key: str, value: Any) -> Any:
        return await self.execute({"op": "set", "key": key, "value": value})

    async def get(self, key: str) -> Any:
        reply = await self.execute({"op": "get", "key": key})
        return reply.get("value")

    async def delete(self, key: str) -> Any:
        return await self.execute({"op": "delete", "key": key})
