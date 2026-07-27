"""A deterministic cluster: cores wired by hand, messages delivered by
the test. No sockets, no clocks, no sleeps — every interleaving in
these tests is chosen, not raced."""

from __future__ import annotations

import pytest

from aioraft.core import Effects, RaftCore


class Net:
    def __init__(self, ids: tuple[str, ...]) -> None:
        self.ids = ids
        self.cores = {i: RaftCore(i, ids) for i in ids}
        self.queue: list[tuple[str, str, object]] = []
        self.dropped: set[str] = set()

    def collect(self, frm: str, effects: Effects) -> None:
        for dest, msg in effects.send:
            self.queue.append((frm, dest, msg))

    def deliver_all(self) -> None:
        """Deliver until quiet, skipping partitioned nodes."""
        while self.queue:
            frm, dest, msg = self.queue.pop(0)
            if frm in self.dropped or dest in self.dropped:
                continue
            effects = self.cores[dest].receive(frm, msg)
            self.collect(dest, effects)

    def timeout(self, node: str) -> None:
        self.collect(node, self.cores[node].election_timeout())

    def heartbeat(self, node: str) -> None:
        self.collect(node, self.cores[node].heartbeat_due())

    def elect(self, node: str) -> None:
        self.timeout(node)
        self.deliver_all()
        assert self.cores[node].role == "leader", f"{node} failed to win"

    def propose(self, node: str, command) -> int:
        index, effects = self.cores[node].propose(command)
        assert index is not None
        self.collect(node, effects)
        return index


@pytest.fixture
def net3() -> Net:
    return Net(("a", "b", "c"))


@pytest.fixture
def net5() -> Net:
    return Net(("a", "b", "c", "d", "e"))
