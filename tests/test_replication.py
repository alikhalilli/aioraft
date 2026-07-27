"""Log replication (§5.3) and the commit rule (§5.4.2)."""

from aioraft.core import LEADER
from aioraft.log import Entry


def test_commit_needs_majority(net3):
    net3.elect("a")
    net3.propose("a", {"op": "set", "key": "x"})
    # nothing delivered yet: no majority, no commit
    assert net3.cores["a"].commit_index == 0
    net3.deliver_all()
    assert net3.cores["a"].commit_index == 1
    # followers learn the commit index on the next heartbeat
    net3.heartbeat("a")
    net3.deliver_all()
    assert net3.cores["b"].commit_index == 1
    assert net3.cores["c"].commit_index == 1


def test_commits_with_one_follower_down(net3):
    net3.elect("a")
    net3.dropped.add("c")
    net3.propose("a", "cmd")
    net3.deliver_all()
    # a and b are 2 of 3: a majority
    assert net3.cores["a"].commit_index == 1
    assert net3.cores["b"].log.last_index == 1
    assert net3.cores["c"].log.last_index == 0


def test_lagging_follower_catches_up(net3):
    net3.elect("a")
    net3.dropped.add("c")
    for i in range(3):
        net3.propose("a", f"cmd{i}")
    net3.deliver_all()
    assert net3.cores["c"].log.last_index == 0
    # c reconnects; heartbeats walk next_index back and re-send
    net3.dropped.clear()
    for _ in range(5):
        net3.heartbeat("a")
        net3.deliver_all()
    assert net3.cores["c"].log.last_index == 3
    assert net3.cores["c"].commit_index == 3


def test_divergent_follower_is_overwritten(net3):
    # c wrote entries under a leader whose term died with it
    net3.cores["c"].log.append(Entry(1, "ghost-1"))
    net3.cores["c"].log.append(Entry(1, "ghost-2"))
    net3.cores["a"].current_term = 1
    net3.cores["b"].current_term = 1
    net3.cores["c"].current_term = 1
    net3.elect("a")  # term 2, log empty: b grants, c must refuse
    net3.propose("a", "real")
    for _ in range(5):
        net3.heartbeat("a")
        net3.deliver_all()
    assert [e.command for e in net3.cores["c"].log.all_entries()] == ["real"]


def test_old_term_entries_commit_only_with_new_one(net5):
    """The Figure 8 scenario: a leader must never count replicas of an
    old-term entry toward commitment; the entry commits only when an
    entry of the current term reaches a majority above it."""
    net5.elect("a")  # term 1
    net5.dropped.update({"c", "d", "e"})
    net5.propose("a", "old")  # replicated only to b
    net5.deliver_all()
    assert net5.cores["a"].commit_index == 0

    # a is deposed; e wins term 2 without the entry... then a returns
    # and wins term 3 with it.
    net5.dropped.clear()
    net5.dropped.add("a")
    net5.timeout("e")
    net5.deliver_all()
    assert net5.cores["e"].role == LEADER
    net5.dropped.clear()
    net5.dropped.add("e")
    net5.heartbeat("a")  # a still acts as leader of term 1; the replies
    net5.deliver_all()  # carry term 2 and depose it
    assert net5.cores["a"].role != LEADER
    net5.timeout("a")  # term 3: everyone grants, a's log is the longest
    net5.deliver_all()
    assert net5.cores["a"].role == LEADER

    # heartbeats replicate the old entry everywhere reachable, but it
    # is a term-1 entry and term is now 3: still uncommitted.
    net5.heartbeat("a")
    net5.deliver_all()
    assert net5.cores["b"].log.last_index >= 1
    assert net5.cores["a"].commit_index == 0

    # a term-3 entry lands on a majority: both commit together.
    net5.propose("a", "new")
    net5.deliver_all()
    assert net5.cores["a"].commit_index == 2


def test_leader_completeness_after_reelection(net3):
    net3.elect("a")
    net3.propose("a", "durable")
    net3.deliver_all()
    assert net3.cores["a"].commit_index == 1
    # a dies; whoever wins must hold the committed entry (§5.4.1
    # guarantees the winner's log contains it)
    net3.dropped.add("a")
    net3.timeout("b")
    net3.deliver_all()
    assert net3.cores["b"].role == LEADER
    assert net3.cores["b"].log.entry_at(1).command == "durable"
