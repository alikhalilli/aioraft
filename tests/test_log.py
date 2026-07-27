from aioraft.log import Entry, Log


def test_empty_log_sentinel():
    log = Log()
    assert log.last_index == 0
    assert log.last_term == 0
    assert log.term_at(0) == 0
    assert log.term_at(1) is None
    assert log.matches(0, 0)


def test_append_and_terms():
    log = Log()
    assert log.append(Entry(1, "x")) == 1
    assert log.append(Entry(1, "y")) == 2
    assert log.append(Entry(3, "z")) == 3
    assert log.last_index == 3
    assert log.last_term == 3
    assert log.term_at(2) == 1
    assert log.matches(2, 1)
    assert not log.matches(2, 3)
    assert not log.matches(9, 1)


def test_merge_appends_new_entries():
    log = Log([Entry(1, "a")])
    last = log.merge(1, [Entry(1, "b"), Entry(2, "c")])
    assert last == 3
    assert [e.command for e in log.all_entries()] == ["a", "b", "c"]


def test_merge_is_idempotent_for_redelivery():
    log = Log([Entry(1, "a"), Entry(1, "b")])
    log.merge(0, [Entry(1, "a"), Entry(1, "b")])
    assert log.last_index == 2


def test_merge_truncates_on_conflict():
    # Figure 7 in miniature: the follower holds entries a later leader
    # never committed; they vanish at the first term mismatch.
    log = Log([Entry(1, "a"), Entry(2, "stale"), Entry(2, "stale2")])
    last = log.merge(1, [Entry(3, "fresh")])
    assert last == 2
    assert [e.command for e in log.all_entries()] == ["a", "fresh"]
    assert log.last_term == 3
