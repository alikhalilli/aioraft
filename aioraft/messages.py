"""The two RPCs of §5, their replies, and the client exchange.

Everything is a frozen dataclass with a symmetric dict form, so the wire
format is just JSON and the core can be driven in tests by constructing
messages directly.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from .log import Entry


@dataclass(frozen=True)
class RequestVote:
    """Invoked by candidates to gather votes (§5.2)."""

    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(frozen=True)
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass(frozen=True)
class AppendEntries:
    """Invoked by the leader to replicate entries; empty means
    heartbeat (§5.3)."""

    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[Entry] = field(default_factory=list)
    leader_commit: int = 0


@dataclass(frozen=True)
class AppendEntriesReply:
    term: int
    success: bool
    # On success, the index of the last entry this follower now holds
    # from the leader's message; saves the leader from re-deriving it.
    match_index: int = 0


@dataclass(frozen=True)
class ClientRequest:
    """A command from a client to the cluster."""

    request_id: str
    command: Any


@dataclass(frozen=True)
class ClientReply:
    request_id: str
    ok: bool
    result: Any = None
    leader_hint: str | None = None


_TYPES = {
    cls.__name__: cls
    for cls in (
        RequestVote,
        RequestVoteReply,
        AppendEntries,
        AppendEntriesReply,
        ClientRequest,
        ClientReply,
    )
}


def encode(sender: str, msg: Any) -> dict:
    d = asdict(msg)
    if isinstance(msg, AppendEntries):
        d["entries"] = [e.to_dict() for e in msg.entries]
    return {"from": sender, "type": type(msg).__name__, "body": d}


def decode(wire: dict) -> tuple[str, Any]:
    cls = _TYPES[wire["type"]]
    body = dict(wire["body"])
    if cls is AppendEntries:
        body["entries"] = [Entry.from_dict(e) for e in body["entries"]]
    return wire["from"], cls(**body)
