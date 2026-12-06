"""Unit tests covering every KVEngine feature and persistence requirement."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from kvstore.engine import KVEngine, KVError


def test_data_file_created_and_basic_set_get(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    assert db_file.exists()

    assert engine.get("missing") is None
    engine.set("k1", "v1")
    assert engine.get("k1") == "v1"

    # Overwrite key (last write wins)
    engine.set("k1", "v2")
    assert engine.get("k1") == "v2"


def test_persistence_after_restart(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    e1 = KVEngine(str(db_file))
    e1.set("a", "1")
    e1.set("b", "2")
    e1.set("a", "updated")
    e1.delete("b")

    e2 = KVEngine(str(db_file))
    assert e2.get("a") == "updated"
    assert e2.get("b") is None


def test_delete_and_exists(tmp_path: Path) -> None:
    engine = KVEngine(str(tmp_path / "data.db"))
    assert engine.exists("x") == 0
    engine.set("x", "hello")
    assert engine.exists("x") == 1
    assert engine.delete("x") == 1
    assert engine.delete("x") == 0
    assert engine.exists("x") == 0


def test_mset_and_mget(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    engine.mset([("k1", "v1"), ("k2", "v2")])
    assert engine.mget(["k1", "missing", "k2"]) == ["v1", None, "v2"]

    reloaded = KVEngine(str(db_file))
    assert reloaded.mget(["k1", "k2"]) == ["v1", "v2"]


def test_ttl_and_expiration(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    assert engine.ttl("ghost") == -2

    engine.set("temp", "val")
    assert engine.ttl("temp") == -1
    assert engine.expire("temp", 0.3) == 1
    assert engine.ttl("temp") >= 1

    time.sleep(0.35)
    assert engine.get("temp") is None
    assert engine.exists("temp") == 0
    assert engine.ttl("temp") == -2

    # Ensure expiration persists across restart
    reloaded = KVEngine(str(db_file))
    assert reloaded.get("temp") is None


def test_range_query(tmp_path: Path) -> None:
    engine = KVEngine(str(tmp_path / "data.db"))
    for k in ["delta", "alpha", "charlie", "bravo", "echo"]:
        engine.set(k, k)
    assert engine.range_query("bravo", "delta") == ["bravo", "charlie", "delta"]


def test_transactions_commit_and_abort(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    engine.set("base", "initial")

    # Aborted transaction must not mutate memory or disk
    engine.begin()
    engine.set("base", "changed")
    engine.set("temp_tx", "123")
    assert engine.get("base") == "changed"
    engine.abort()
    assert engine.get("base") == "initial"
    assert engine.get("temp_tx") is None

    # Committed transaction must persist across restarts
    engine.begin()
    engine.set("base", "final")
    engine.set("committed", "yes")
    engine.commit()

    reloaded = KVEngine(str(db_file))
    assert reloaded.get("base") == "final"
    assert reloaded.get("committed") == "yes"


def test_hash_commands(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    assert engine.hset("user:1", "name", "Ada") == 1
    assert engine.hset("user:1", "role", "admin") == 1
    assert engine.hset("user:1", "role", "owner") == 0
    assert engine.hget("user:1", "name") == "Ada"
    assert engine.hget("user:1", "missing") is None
    assert engine.hgetall("user:1") == [("name", "Ada"), ("role", "owner")]

    reloaded = KVEngine(str(db_file))
    assert reloaded.hgetall("user:1") == [("name", "Ada"), ("role", "owner")]


def test_list_commands(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    assert engine.rpush("items", "b") == 1
    assert engine.lpush("items", "a") == 2
    assert engine.rpush("items", "c") == 3
    assert engine.lrange("items", 0, -1) == ["a", "b", "c"]
    assert engine.lrange("items", 1, 2) == ["b", "c"]

    reloaded = KVEngine(str(db_file))
    assert reloaded.lrange("items", 0, -1) == ["a", "b", "c"]


def test_incr_decr(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    assert engine.incr("hits") == 1
    assert engine.incr("hits") == 2
    assert engine.decr("hits") == 1

    engine.set("word", "not_a_num")
    with pytest.raises(KVError):
        engine.incr("word")

    reloaded = KVEngine(str(db_file))
    assert reloaded.get("hits") == "1"


def test_flushdb(tmp_path: Path) -> None:
    db_file = tmp_path / "data.db"
    engine = KVEngine(str(db_file))
    engine.set("k1", "v1")
    engine.hset("h1", "f", "v")
    engine.rpush("l1", "x")
    engine.flushdb()

    assert engine.get("k1") is None
    assert engine.hgetall("h1") == []
    assert engine.lrange("l1", 0, -1) == []

    reloaded = KVEngine(str(db_file))
    assert reloaded.get("k1") is None
