from aioraft.log import Entry, Log
from aioraft.storage import Storage


def test_roundtrip(tmp_path):
    s = Storage(tmp_path)
    log = Log([Entry(1, {"op": "set"}), Entry(2, "x")])
    s.save(term=2, voted_for="b", log=log)

    s2 = Storage(tmp_path)
    term, voted_for, loaded = s2.load()
    assert term == 2
    assert voted_for == "b"
    assert loaded.all_entries() == log.all_entries()


def test_fresh_directory(tmp_path):
    term, voted_for, log = Storage(tmp_path / "new").load()
    assert term == 0
    assert voted_for is None
    assert log.last_index == 0


def test_append_then_truncate(tmp_path):
    s = Storage(tmp_path)
    log = Log()
    log.append(Entry(1, "a"))
    s.save(1, None, log)
    log.append(Entry(1, "b"))
    s.save(1, None, log)
    # conflict: the second entry is replaced by a term-2 entry
    log.merge(1, [Entry(2, "c")])
    s.save(2, None, log)

    _, _, loaded = Storage(tmp_path).load()
    assert [(e.term, e.command) for e in loaded.all_entries()] == [(1, "a"), (2, "c")]
