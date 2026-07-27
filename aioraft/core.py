"""The Raft state machine, with no I/O in it.

This module is Figure 2 of the paper and nothing else: terms, votes,
the log, and the rules for moving between follower, candidate and
leader. It never touches a socket, a clock or a disk. Time arrives as
two events (`election_timeout`, `heartbeat_due`), the network arrives
through `receive`, and everything the node wants done in the world
comes back out as an `Effects` value. That split is what makes the
algorithm testable: a whole cluster is just a handful of cores and a
loop that shuttles messages between them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .log import Entry, Log
from .messages import (
    AppendEntries,
    AppendEntriesReply,
    RequestVote,
    RequestVoteReply,
)

FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"


@dataclass
class Effects:
    """What the shell must do after an event: messages to put on the
    wire, and whether the election timer restarts. Persistence is not
    listed here; the shell checks `core.dirty` and must write the
    durable state down before sending anything (§5.6 note on
    persisted state)."""

    send: list[tuple[str, Any]] = field(default_factory=list)
    reset_election_timer: bool = False
    became_leader: bool = False


class RaftCore:
    """One server's view of the consensus, driven entirely by events."""

    def __init__(
        self,
        node_id: str,
        peers: tuple[str, ...],
        *,
        term: int = 0,
        voted_for: str | None = None,
        log: Log | None = None,
    ) -> None:
        self.node_id = node_id
        self.peers = tuple(p for p in peers if p != node_id)

        # Persistent state (§Figure 2). `dirty` is raised whenever any
        # of it changes; the shell lowers it after writing to disk.
        self.current_term = term
        self.voted_for = voted_for
        self.log = log if log is not None else Log()
        self.dirty = False

        # Volatile state.
        self.role = FOLLOWER
        self.commit_index = 0
        self.leader_hint: str | None = None

        # Candidate state.
        self._votes: set[str] = set()

        # Leader state, rebuilt at each election win.
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}

    # ── helpers ──────────────────────────────────────────────────────

    def _majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    def _step_down(self, term: int) -> None:
        """A higher term is definitive: whatever we were, we are a
        follower now (§5.1)."""
        self.current_term = term
        self.voted_for = None
        self.role = FOLLOWER
        self._votes.clear()
        self.dirty = True

    def _append_entries_for(self, peer: str) -> AppendEntries:
        prev = self.next_index[peer] - 1
        prev_term = self.log.term_at(prev)
        assert prev_term is not None, "next_index points past our own log"
        return AppendEntries(
            term=self.current_term,
            leader_id=self.node_id,
            prev_log_index=prev,
            prev_log_term=prev_term,
            entries=self.log.entries_from(prev + 1),
            leader_commit=self.commit_index,
        )

    def _broadcast_append(self) -> list[tuple[str, Any]]:
        return [(p, self._append_entries_for(p)) for p in self.peers]

    def _advance_commit(self) -> None:
        """Move commit_index to the highest N replicated on a majority
        with log[N].term == current_term. The term restriction is the
        §5.4.2 rule: a leader only ever commits by counting replicas of
        its own term, and earlier entries commit with it."""
        for n in range(self.log.last_index, self.commit_index, -1):
            if self.log.term_at(n) != self.current_term:
                break
            replicas = 1 + sum(1 for p in self.peers if self.match_index[p] >= n)
            if replicas >= self._majority():
                self.commit_index = n
                break

    # ── time ─────────────────────────────────────────────────────────

    def election_timeout(self) -> Effects:
        """No word from a leader for a full randomized timeout: start
        an election (§5.2)."""
        if self.role == LEADER:
            return Effects()
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self.dirty = True
        self._votes = {self.node_id}
        self.leader_hint = None
        if not self.peers:
            return self._win_election()
        ask = RequestVote(
            term=self.current_term,
            candidate_id=self.node_id,
            last_log_index=self.log.last_index,
            last_log_term=self.log.last_term,
        )
        return Effects(
            send=[(p, ask) for p in self.peers],
            reset_election_timer=True,
        )

    def heartbeat_due(self) -> Effects:
        """Leaders assert themselves on a fixed cadence (§5.2)."""
        if self.role != LEADER:
            return Effects()
        return Effects(send=self._broadcast_append())

    # ── the wire ─────────────────────────────────────────────────────

    def receive(self, frm: str, msg: Any) -> Effects:
        term = getattr(msg, "term", None)
        if term is not None and term > self.current_term:
            self._step_down(term)

        if isinstance(msg, RequestVote):
            return self._on_request_vote(frm, msg)
        if isinstance(msg, RequestVoteReply):
            return self._on_vote_reply(frm, msg)
        if isinstance(msg, AppendEntries):
            return self._on_append_entries(frm, msg)
        if isinstance(msg, AppendEntriesReply):
            return self._on_append_reply(frm, msg)
        return Effects()

    def _on_request_vote(self, frm: str, msg: RequestVote) -> Effects:
        grant = False
        if msg.term == self.current_term and self.voted_for in (None, msg.candidate_id):
            # The election restriction (§5.4.1): only vote for a
            # candidate whose log is at least as up-to-date as ours,
            # so no leader ever misses a committed entry.
            up_to_date = (msg.last_log_term, msg.last_log_index) >= (
                self.log.last_term,
                self.log.last_index,
            )
            if up_to_date:
                grant = True
                self.voted_for = msg.candidate_id
                self.dirty = True
        reply = RequestVoteReply(term=self.current_term, vote_granted=grant)
        return Effects(send=[(frm, reply)], reset_election_timer=grant)

    def _on_vote_reply(self, frm: str, msg: RequestVoteReply) -> Effects:
        if self.role != CANDIDATE or msg.term != self.current_term:
            return Effects()
        if not msg.vote_granted:
            return Effects()
        self._votes.add(frm)
        if len(self._votes) >= self._majority():
            return self._win_election()
        return Effects()

    def _win_election(self) -> Effects:
        self.role = LEADER
        self.leader_hint = self.node_id
        self.next_index = {p: self.log.last_index + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        if not self.peers:
            self._advance_commit()
        return Effects(send=self._broadcast_append(), became_leader=True)

    def _on_append_entries(self, frm: str, msg: AppendEntries) -> Effects:
        if msg.term < self.current_term:
            reply = AppendEntriesReply(term=self.current_term, success=False)
            return Effects(send=[(frm, reply)])

        # A live leader of our term: candidates yield (§5.2).
        self.role = FOLLOWER
        self.leader_hint = msg.leader_id

        if not self.log.matches(msg.prev_log_index, msg.prev_log_term):
            # Consistency check failed: the leader backs up (§5.3).
            reply = AppendEntriesReply(term=self.current_term, success=False)
            return Effects(send=[(frm, reply)], reset_election_timer=True)

        last_new = self.log.merge(msg.prev_log_index, msg.entries)
        if msg.entries:
            self.dirty = True
        if msg.leader_commit > self.commit_index:
            self.commit_index = min(msg.leader_commit, last_new)
        reply = AppendEntriesReply(
            term=self.current_term, success=True, match_index=last_new
        )
        return Effects(send=[(frm, reply)], reset_election_timer=True)

    def _on_append_reply(self, frm: str, msg: AppendEntriesReply) -> Effects:
        if self.role != LEADER or msg.term != self.current_term:
            return Effects()
        if msg.success:
            self.match_index[frm] = max(self.match_index[frm], msg.match_index)
            self.next_index[frm] = self.match_index[frm] + 1
            self._advance_commit()
            return Effects()
        # Log inconsistency: back next_index up one and try again from
        # further back (§5.3).
        self.next_index[frm] = max(1, self.next_index[frm] - 1)
        return Effects(send=[(frm, self._append_entries_for(frm))])

    # ── clients ──────────────────────────────────────────────────────

    def propose(self, command: Any) -> tuple[int | None, Effects]:
        """Leader path for a client command: append to our own log and
        replicate. Returns the entry's index, or None if we are not the
        leader (the caller redirects the client with `leader_hint`)."""
        if self.role != LEADER:
            return None, Effects()
        index = self.log.append(Entry(term=self.current_term, command=command))
        self.dirty = True
        if not self.peers:
            self._advance_commit()
        return index, Effects(send=self._broadcast_append())
