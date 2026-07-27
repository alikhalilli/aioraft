"""Durable state: currentTerm, votedFor, and the log.

Raft's safety argument assumes these three survive a crash (§5.6 in
Figure 2's margins): a server that forgets its vote can vote twice in
one term, and a server that forgets log entries can un-commit them.
The rule the node observes is: persist before replying.

The format is deliberately plain: a JSON meta file written atomically
(temp file, fsync, rename) and a JSON-lines log file that is appended
to in the common case and rewritten only when the log truncates. Both
are fsynced on every change.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from .log import Entry, Log


class Storage:
    def __init__(self, directory: str | Path) -> None:
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.meta_path = self.dir / "meta.json"
        self.log_path = self.dir / "log.jsonl"
        # Terms of the entries already on disk, in order. Comparing
        # against this prefix is how append is told apart from
        # truncate-then-append: by the log's own discipline, an entry
        # can only change by changing its term.
        self._persisted_terms: list[int] = []

    # ── loading ──────────────────────────────────────────────────────

    def load(self) -> tuple[int, str | None, Log]:
        term, voted_for = 0, None
        if self.meta_path.exists():
            meta = json.loads(self.meta_path.read_text())
            term, voted_for = meta["term"], meta["voted_for"]
        entries: list[Entry] = []
        if self.log_path.exists():
            with self.log_path.open() as f:
                for line in f:
                    line = line.strip()
                    if line:
                        entries.append(Entry.from_dict(json.loads(line)))
        self._persisted_terms = [e.term for e in entries]
        return term, voted_for, Log(entries)

    # ── saving ───────────────────────────────────────────────────────

    def save(self, term: int, voted_for: str | None, log: Log) -> None:
        self._save_meta(term, voted_for)
        self._save_log(log)

    def _save_meta(self, term: int, voted_for: str | None) -> None:
        tmp = self.meta_path.with_suffix(".tmp")
        with tmp.open("w") as f:
            json.dump({"term": term, "voted_for": voted_for}, f)
            f.flush()
            os.fsync(f.fileno())
        tmp.rename(self.meta_path)
        self._sync_dir()

    def _save_log(self, log: Log) -> None:
        entries = log.all_entries()
        on_disk = len(self._persisted_terms)
        unchanged_prefix = len(entries) >= on_disk and all(
            entries[i].term == self._persisted_terms[i] for i in range(on_disk)
        )
        if unchanged_prefix:
            # Pure append: write only the tail.
            with self.log_path.open("a") as f:
                for e in entries[on_disk:]:
                    f.write(json.dumps(e.to_dict()) + "\n")
                f.flush()
                os.fsync(f.fileno())
        else:
            # Truncation happened: rewrite the file atomically.
            tmp = self.log_path.with_suffix(".tmp")
            with tmp.open("w") as f:
                for e in entries:
                    f.write(json.dumps(e.to_dict()) + "\n")
                f.flush()
                os.fsync(f.fileno())
            tmp.rename(self.log_path)
            self._sync_dir()
        self._persisted_terms = [e.term for e in entries]

    def _sync_dir(self) -> None:
        fd = os.open(self.dir, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
