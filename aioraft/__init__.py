"""aioraft: the Raft consensus algorithm on asyncio, from the paper.

The layering, bottom up:

    log.py        the replicated log and its index discipline
    messages.py   the two RPCs of §5 and the client exchange
    core.py       the algorithm itself, free of I/O
    storage.py    what must survive a crash, and how it is written
    transport.py  length-prefixed JSON frames over TCP
    node.py       core + clocks + disk + network
    kv.py         the state machine: a key-value store
    client.py     a client that follows the leader
"""

from .client import RaftClient
from .core import CANDIDATE, FOLLOWER, LEADER, RaftCore
from .kv import KVStateMachine
from .log import Entry, Log
from .node import NotLeader, RaftNode

__version__ = "0.1.0"

__all__ = [
    "RaftNode",
    "RaftClient",
    "RaftCore",
    "KVStateMachine",
    "NotLeader",
    "Entry",
    "Log",
    "FOLLOWER",
    "CANDIDATE",
    "LEADER",
    "__version__",
]
