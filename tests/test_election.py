"""Leader election (§5.2) and the election restriction (§5.4.1)."""

from aioraft.core import CANDIDATE, FOLLOWER, LEADER
from aioraft.log import Entry
from aioraft.messages import RequestVote, RequestVoteReply


def test_first_election(net3):
    net3.elect("a")
    assert net3.cores["a"].role == LEADER
    assert net3.cores["b"].role == FOLLOWER
    assert net3.cores["c"].role == FOLLOWER
    assert all(c.current_term == 1 for c in net3.cores.values())
    # everyone knows who leads
    assert net3.cores["b"].leader_hint == "a"
    assert net3.cores["c"].leader_hint == "a"


def test_one_vote_per_term(net3):
    a, b, c = (net3.cores[i] for i in "abc")
    # a and b both time out before any message is delivered
    net3.timeout("a")
    net3.timeout("b")
    assert a.role == CANDIDATE and b.role == CANDIDATE
    net3.deliver_all()
    # c voted for exactly one of them; the winner is leader, the loser
    # stepped back to follower on the winner's heartbeat
    roles = sorted((a.role, b.role))
    assert roles == [FOLLOWER, LEADER]


def test_election_restriction_rejects_stale_log(net3):
    # b holds a committed entry that candidate a lacks (§5.4.1)
    net3.cores["b"].log.append(Entry(1, "committed-elsewhere"))
    net3.cores["b"].current_term = 1
    ask = RequestVote(term=2, candidate_id="a", last_log_index=0, last_log_term=0)
    effects = net3.cores["b"].receive("a", ask)
    ((dest, reply),) = effects.send
    assert dest == "a"
    assert isinstance(reply, RequestVoteReply)
    assert not reply.vote_granted


def test_higher_term_dethrones_leader(net3):
    net3.elect("a")
    # a is cut off; b wins the next term
    net3.dropped.add("a")
    net3.timeout("b")
    net3.deliver_all()
    assert net3.cores["b"].role == LEADER
    assert net3.cores["b"].current_term == 2
    # a comes back and hears the new term
    net3.dropped.clear()
    net3.heartbeat("b")
    net3.deliver_all()
    assert net3.cores["a"].role == FOLLOWER
    assert net3.cores["a"].current_term == 2


def test_majority_needed(net5):
    # only a and b reachable: 2 of 5 is not a majority
    for silent in ("c", "d", "e"):
        net5.dropped.add(silent)
    net5.timeout("a")
    net5.deliver_all()
    assert net5.cores["a"].role == CANDIDATE
    # the partition heals; the same election completes
    net5.dropped.clear()
    net5.timeout("a")
    net5.deliver_all()
    assert net5.cores["a"].role == LEADER
