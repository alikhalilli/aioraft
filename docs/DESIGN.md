# Design notes

The one decision everything else follows from: the algorithm is a pure
state machine and the world is a shell around it.

## The core is sans-io

`core.py` holds Figure 2 and nothing else. It cannot sleep, send, or
write; it receives events and returns an `Effects` value:

```
event                    -> core -> Effects
  election_timeout()                 messages to send
  heartbeat_due()                    reset_election_timer
  receive(from, msg)                 became_leader
  propose(command)
```

The shell (`node.py`) runs one funnel for every event:

```
event -> core -> persist if dirty -> send effects -> apply committed
```

Persist-before-send is a correctness rule, not a preference: a node
that replies to a `RequestVote` and forgets the vote in a crash can
vote twice in one term, which breaks Election Safety. `core.dirty` is
raised whenever term, vote or log change; the shell writes all three
down before anything reaches the wire.

The payoff is the test suite. A cluster in `tests/conftest.py` is a
dict of cores and a list of undelivered messages. Partitions are a set
of node ids to skip. Every scenario in §5 of the paper, including the
Figure 8 commit subtlety, runs deterministically in milliseconds,
because the tests choose the interleaving instead of racing timers.

## Mapping from the paper

| Paper | Code |
|-------|------|
| Figure 2, persistent state | `RaftCore.current_term / voted_for / log`, `Storage` |
| Figure 2, volatile state | `commit_index`, `next_index`, `match_index` |
| §5.1 higher term wins | `RaftCore._step_down` |
| §5.2 elections | `election_timeout`, `_on_request_vote`, `_on_vote_reply` |
| §5.3 consistency check | `Log.matches`, `_on_append_entries` |
| §5.3 conflict repair | `Log.merge`, `next_index` walk-back in `_on_append_reply` |
| §5.4.1 election restriction | up-to-date tuple compare in `_on_request_vote` |
| §5.4.2 commit rule | term guard in `_advance_commit` |
| §8 client interaction | `ClientRequest` handling in `node.py`, `RaftClient` |

## Choices worth defending

**The log is 1-based with a sentinel at 0.** The paper's indices appear
verbatim in the code; translating to 0-based at every boundary is where
off-by-one bugs breed.

**AppendEntries replies carry `match_index`.** The paper leaves it to
the leader to infer what a success means; carrying the index in the
reply removes a class of stale-reply bugs when replies arrive out of
order.

**`Log.merge` is idempotent.** Followers can receive the same entries
twice under retries; merge only truncates on an actual term conflict,
so re-delivery is harmless (§5.3's "the follower does not overwrite
entries it already has").

**Reads go through the log.** One round of consensus per read is the
cost; linearizability with zero extra machinery is the return. Leases
and read indexes (§8) are optimizations on top of a correct base, so
they belong to a later chapter, as do membership changes (§6) and
snapshots (§7).

**Storage tracks persisted terms, not just length.** Truncation can
replace a suffix without changing the log's length; comparing the
on-disk term sequence against the in-memory prefix is what tells
"append the tail" apart from "rewrite the file". By the log's own
discipline an entry can only change by changing its term, so terms are
enough.

## The failure model

Messages may be lost, duplicated and reordered; nodes may crash and
restart with their disk intact. Byzantine behaviour is out of scope,
as in the paper. The live test (`tests/test_cluster_live.py`) kills a
leader outright and requires the cluster to keep serving.
