from aioraft.kv import KVStateMachine


def test_set_get_delete():
    kv = KVStateMachine()
    assert kv.apply({"op": "set", "key": "k", "value": 41}) == {"ok": True}
    assert kv.apply({"op": "get", "key": "k"}) == {"ok": True, "value": 41}
    assert kv.apply({"op": "delete", "key": "k"}) == {"ok": True, "existed": True}
    assert kv.apply({"op": "get", "key": "k"}) == {"ok": True, "value": None}
    assert kv.apply({"op": "delete", "key": "k"}) == {"ok": True, "existed": False}


def test_unknown_op():
    kv = KVStateMachine()
    assert kv.apply({"op": "increment", "key": "k"})["ok"] is False


def test_same_commands_same_state():
    commands = [
        {"op": "set", "key": "a", "value": 1},
        {"op": "set", "key": "b", "value": 2},
        {"op": "delete", "key": "a"},
        {"op": "set", "key": "b", "value": 3},
    ]
    one, two = KVStateMachine(), KVStateMachine()
    for c in commands:
        one.apply(c)
        two.apply(c)
    assert one.snapshot() == two.snapshot() == {"b": 3}
