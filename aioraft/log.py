"""The replicated log.

Indexing is 1-based, as in the paper. Index 0 is the sentinel before the
first entry and has term 0. Every safety argument in Raft leans on the
Log Matching Property: if two logs contain an entry with the same index
and term, the logs are identical up to that index (§5.3).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Entry:
    """One slot in the log: the term it was written in and an opaque
    state-machine command."""

    term: int
    command: Any

    def to_dict(self) -> dict:
        return {"term": self.term, "command": self.command}

    @staticmethod
    def from_dict(d: dict) -> "Entry":
        return Entry(term=d["term"], command=d["command"])


class Log:
    """An in-memory log with the paper's index discipline."""

    def __init__(self, entries: list[Entry] | None = None) -> None:
        self._entries: list[Entry] = list(entries or [])

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def last_index(self) -> int:
        return len(self._entries)

    @property
    def last_term(self) -> int:
        return self._entries[-1].term if self._entries else 0

    def term_at(self, index: int) -> int | None:
        """Term of the entry at index, 0 for the sentinel, None if the
        log has no such entry."""
        if index == 0:
            return 0
        if 1 <= index <= len(self._entries):
            return self._entries[index - 1].term
        return None

    def entry_at(self, index: int) -> Entry:
        return self._entries[index - 1]

    def entries_from(self, index: int) -> list[Entry]:
        """Entries at index and after, for AppendEntries payloads."""
        return self._entries[index - 1 :]

    def append(self, entry: Entry) -> int:
        """Append one entry; returns its index."""
        self._entries.append(entry)
        return len(self._entries)

    def matches(self, prev_index: int, prev_term: int) -> bool:
        """The AppendEntries consistency check (§5.3): do we hold an
        entry at prev_index with prev_term?"""
        t = self.term_at(prev_index)
        return t is not None and t == prev_term

    def merge(self, prev_index: int, entries: list[Entry]) -> int:
        """Append entries after prev_index, truncating on the first
        conflict (same index, different term). Entries already present
        with the right term are left alone, which makes the operation
        idempotent for re-delivered messages. Returns the index of the
        last entry covered by this call."""
        index = prev_index
        for entry in entries:
            index += 1
            existing = self.term_at(index)
            if existing is None:
                self._entries.append(entry)
            elif existing != entry.term:
                del self._entries[index - 1 :]
                self._entries.append(entry)
        return index

    def all_entries(self) -> list[Entry]:
        return list(self._entries)
