"""The state machine on top of the log: a key-value store.

Raft's contract with the state machine is total order: every server
applies the same commands in the same log order, so every server holds
the same map. The store itself can therefore be this simple.

Reads go through the log too. That costs a round of consensus per read
but buys linearizability with no extra machinery (leases and read
indexes are the optimizations the paper discusses in §8).
"""

from __future__ import annotations

from typing import Any


class KVStateMachine:
    def __init__(self) -> None:
        self._data: dict[str, Any] = {}

    def apply(self, command: dict) -> Any:
        op = command["op"]
        if op == "set":
            self._data[command["key"]] = command["value"]
            return {"ok": True}
        if op == "get":
            return {"ok": True, "value": self._data.get(command["key"])}
        if op == "delete":
            existed = command["key"] in self._data
            self._data.pop(command["key"], None)
            return {"ok": True, "existed": existed}
        return {"ok": False, "error": f"unknown op {op!r}"}

    def snapshot(self) -> dict[str, Any]:
        return dict(self._data)
