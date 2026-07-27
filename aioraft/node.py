"""The node: where the pure core meets clocks, disks and sockets.

The loop is always the same shape:

    event -> core -> persist if dirty -> send effects -> apply committed

Persisting before sending is not an optimization choice; replying to a
vote and then losing the vote on a crash breaks Election Safety.
"""

from __future__ import annotations

import asyncio
import random
import uuid
from pathlib import Path
from typing import Any, Callable

from . import messages
from .core import RaftCore
from .messages import ClientReply, ClientRequest
from .storage import Storage
from .transport import PeerTransport


class NotLeader(Exception):
    """Raised to a local caller when this node cannot commit commands;
    carries where to go instead."""

    def __init__(self, leader_hint: str | None) -> None:
        super().__init__(f"not the leader; try {leader_hint}")
        self.leader_hint = leader_hint


class RaftNode:
    def __init__(
        self,
        node_id: str,
        cluster: dict[str, tuple[str, int]],
        data_dir: str | Path,
        apply_fn: Callable[[Any], Any],
        *,
        election_timeout: tuple[float, float] = (0.15, 0.30),
        heartbeat_interval: float = 0.05,
    ) -> None:
        self.node_id = node_id
        self.cluster = cluster
        self.apply_fn = apply_fn
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval

        self.storage = Storage(data_dir)
        term, voted_for, log = self.storage.load()
        self.core = RaftCore(
            node_id,
            tuple(cluster),
            term=term,
            voted_for=voted_for,
            log=log,
        )
        self.transport = PeerTransport(node_id, cluster, self._on_wire)

        self._last_applied = 0
        self._pending: dict[int, tuple[int, asyncio.Future]] = {}
        self._election_deadline = 0.0
        self._tasks: list[asyncio.Task] = []
        self._stopped = asyncio.Event()

    # ── lifecycle ────────────────────────────────────────────────────

    async def start(self) -> None:
        await self.transport.start()
        self._reset_election_timer()
        self._tasks = [
            asyncio.create_task(self._election_loop()),
            asyncio.create_task(self._heartbeat_loop()),
        ]

    async def stop(self) -> None:
        self._stopped.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        for _, future in self._pending.values():
            if not future.done():
                future.cancel()
        self._pending.clear()
        await self.transport.stop()

    # ── the event funnel ─────────────────────────────────────────────

    def _run_effects(self, effects) -> None:
        if self.core.dirty:
            self.storage.save(
                self.core.current_term, self.core.voted_for, self.core.log
            )
            self.core.dirty = False
        if effects.reset_election_timer:
            self._reset_election_timer()
        for dest, msg in effects.send:
            wire = messages.encode(self.node_id, msg)
            asyncio.create_task(self.transport.send(dest, wire))
        self._apply_committed()

    def _apply_committed(self) -> None:
        while self._last_applied < self.core.commit_index:
            self._last_applied += 1
            entry = self.core.log.entry_at(self._last_applied)
            result = self.apply_fn(entry.command)
            pending = self._pending.pop(self._last_applied, None)
            if pending is not None:
                term, future = pending
                if not future.done():
                    if term == entry.term:
                        future.set_result(result)
                    else:
                        # Our entry was overwritten by another leader.
                        future.set_exception(NotLeader(self.core.leader_hint))

    async def _on_wire(self, wire: dict) -> dict | None:
        frm, msg = messages.decode(wire)
        if isinstance(msg, ClientRequest):
            return await self._on_client(msg)
        self._run_effects(self.core.receive(frm, msg))
        return None

    # ── clocks ───────────────────────────────────────────────────────

    def _reset_election_timer(self) -> None:
        low, high = self.election_timeout
        self._election_deadline = (
            asyncio.get_running_loop().time() + random.uniform(low, high)
        )

    async def _election_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stopped.is_set():
            delay = self._election_deadline - loop.time()
            if delay > 0:
                await asyncio.sleep(delay)
                continue
            self._reset_election_timer()
            self._run_effects(self.core.election_timeout())

    async def _heartbeat_loop(self) -> None:
        while not self._stopped.is_set():
            await asyncio.sleep(self.heartbeat_interval)
            self._run_effects(self.core.heartbeat_due())

    # ── commands ─────────────────────────────────────────────────────

    async def submit(self, command: Any) -> Any:
        """Commit a command through the log and return the state
        machine's result. Raises NotLeader from a follower."""
        index, effects = self.core.propose(command)
        if index is None:
            raise NotLeader(self.core.leader_hint)
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[index] = (self.core.current_term, future)
        self._run_effects(effects)
        return await future

    async def _on_client(self, req: ClientRequest) -> dict:
        """Answer a client on the connection it asked on."""
        try:
            result = await self.submit(req.command)
            reply = ClientReply(request_id=req.request_id, ok=True, result=result)
        except NotLeader as e:
            reply = ClientReply(
                request_id=req.request_id, ok=False, leader_hint=e.leader_hint
            )
        return messages.encode(self.node_id, reply)

    # ── introspection ────────────────────────────────────────────────

    @property
    def role(self) -> str:
        return self.core.role

    @property
    def is_leader(self) -> bool:
        return self.core.role == "leader"


def request_id() -> str:
    return uuid.uuid4().hex
