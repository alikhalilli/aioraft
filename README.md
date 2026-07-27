# aioraft

The Raft consensus algorithm on asyncio, implemented from [the paper](https://raft.github.io/raft.pdf). No dependencies: the log, the two RPCs, the state machine rules and the networking are all plain Python, and the algorithm itself never touches a socket, a clock or a disk.

I started this at David Beazley's Rafting Trip course in January 2021 and got as far as the message transport and a first key-value server before the week ran out. The consensus waited five years for the time to do it properly; the 2021 files are the first commit, and `transport.py` still carries the framing idea from that week.

## What's inside

* The replicated log with the paper's 1-based index discipline, conflict truncation, and idempotent merge for re-delivered messages
* `RequestVote` and `AppendEntries` exactly as in Figure 2, including the election restriction (§5.4.1) and the current-term commit rule (§5.4.2)
* A core with no I/O in it: time arrives as events, the network arrives as messages, and everything the node wants done comes back out as a value
* Durable state done by the book: `currentTerm`, `votedFor` and the log are fsynced before any reply goes on the wire
* An asyncio shell: randomized election timer, heartbeat loop, length-prefixed JSON frames over TCP with lazy reconnection
* A key-value state machine and a client that follows leader hints across the cluster
* A deterministic test suite where a cluster is five cores and a message queue, so every interleaving is chosen rather than raced: elections, split votes, partitions, divergent logs, the Figure 8 scenario, and a live three-node failover test over real sockets

## Running a cluster

Three terminals:

```
python -m aioraft --id a --cluster a=127.0.0.1:7101,b=127.0.0.1:7102,c=127.0.0.1:7103 --data /tmp/aioraft/a
python -m aioraft --id b --cluster a=127.0.0.1:7101,b=127.0.0.1:7102,c=127.0.0.1:7103 --data /tmp/aioraft/b
python -m aioraft --id c --cluster a=127.0.0.1:7101,b=127.0.0.1:7102,c=127.0.0.1:7103 --data /tmp/aioraft/c
```

Then, from anywhere:

```python
import asyncio
from aioraft import RaftClient

async def main():
    client = RaftClient({
        "a": ("127.0.0.1", 7101),
        "b": ("127.0.0.1", 7102),
        "c": ("127.0.0.1", 7103),
    })
    await client.set("answer", 41)
    print(await client.get("answer"))

asyncio.run(main())
```

Kill the leader's terminal and run it again: the cluster elects a new leader and the data is still there.

## Layout

```
aioraft/log.py        the replicated log and its index discipline
aioraft/messages.py   the two RPCs of §5 and the client exchange
aioraft/core.py       the algorithm itself, free of I/O
aioraft/storage.py    what must survive a crash, and how it is written
aioraft/transport.py  length-prefixed JSON frames over TCP
aioraft/node.py       core + clocks + disk + network
aioraft/kv.py         the state machine: a key-value store
aioraft/client.py     a client that follows the leader
groundwork/           the 2021 course-week files, kept as they were
docs/DESIGN.md        the mapping from the paper to the code
```

## What's covered

| Paper | Scope | State |
|-------|-------|-------|
| §5.2 | Leader election, randomized timeouts, one vote per term | done |
| §5.3 | Log replication, consistency check, conflict repair | done |
| §5.4 | Safety: election restriction, current-term commits | done |
| §5.6 | Persisted state, written before replying | done |
| §8 | Client interaction, leader hints; reads go through the log | done |
| §6 | Cluster membership changes | not done |
| §7 | Log compaction / snapshots | not done |

Reads going through the log is the simple, linearizable choice; leases and read indexes are the §8 optimizations this implementation deliberately skips.

## Tests

```
python -m pytest
```

The core tests drive whole clusters deterministically and finish in under a second; `tests/test_cluster_live.py` runs three real nodes on localhost and kills the leader mid-flight.

## License

[MIT](LICENSE)
