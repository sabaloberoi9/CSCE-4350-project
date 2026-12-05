"""Core Key-Value Store engine supporting all commands, TTL, and transactions."""

from __future__ import annotations

import math
import time
from typing import Any

from kvstore.index import HashTable
from kvstore.storage import AppendOnlyLog


class KVError(Exception):
    """Domain error raised for invalid operations (e.g., wrong type, bad TX)."""


class Entry:
    """Typed value wrapper with optional absolute expiration timestamp."""

    __slots__ = ("entry_type", "value", "expires_at")

    def __init__(
        self,
        entry_type: str,
        value: Any,
        expires_at: float | None = None,
    ) -> None:
        self.entry_type = entry_type
        self.value = value
        self.expires_at = expires_at

    def is_expired(self, now: float | None = None) -> bool:
        """Return True if this entry has an expiration time in the past."""
        if self.expires_at is None:
            return False
        current = time.time() if now is None else now
        return current >= self.expires_at

    def clone(self) -> Entry:
        """Deep-copy the entry for isolated transaction staging."""
        if self.entry_type == "list":
            copied_value: Any = list(self.value)
        elif self.entry_type == "hash":
            copied_hash = HashTable()
            for field, val in self.value.items():
                copied_hash.set(field, val)
            copied_value = copied_hash
        else:
            copied_value = self.value
        return Entry(self.entry_type, copied_value, self.expires_at)


class KVEngine:
    """In-memory indexed key-value engine backed by an append-only log."""

    def __init__(self, db_path: str = "data.db") -> None:
        self._store = HashTable()
        self._log = AppendOnlyLog(db_path)
        self._in_tx = False
        self._tx_store: HashTable | None = None
        self._tx_ops: list[list[Any]] = []
        self._replay()

    # ------------------------------------------------------------------
    # Internal helpers & persistence replay
    # ------------------------------------------------------------------

    def _active_store(self) -> HashTable:
        if self._in_tx and self._tx_store is not None:
            return self._tx_store
        return self._store

    def _clone_store(self, source: HashTable) -> HashTable:
        cloned = HashTable()
        for key, entry in source.items():
            if not entry.is_expired():
                cloned.set(key, entry.clone())
        return cloned

    def _get_live_entry(self, store: HashTable, key: str) -> Entry | None:
        entry: Entry | None = store.get(key)
        if entry is None:
            return None
        if entry.is_expired():
            store.delete(key)
            return None
        return entry

    def _persist(self, record: list[Any]) -> None:
        if self._in_tx:
            self._tx_ops.append(record)
        else:
            self._log.append(record)

    def _replay(self) -> None:
        for record in self._log.load_records():
            self._apply_record(self._store, record)

    def _apply_record(self, store: HashTable, record: list[Any]) -> None:
        op = record[0]
        if op == "SET":
            store.set(record[1], Entry("string", record[2]))
        elif op == "DEL":
            store.delete(record[1])
        elif op == "MSET":
            flat_pairs: list[str] = record[1]
            for i in range(0, len(flat_pairs), 2):
                store.set(flat_pairs[i], Entry("string", flat_pairs[i + 1]))
        elif op == "EXPIRE_AT":
            entry = store.get(record[1])
            if entry is not None:
                entry.expires_at = float(record[2])
        elif op == "HSET":
            hash_key, field, value = record[1], record[2], record[3]
            entry = self._get_live_entry(store, hash_key)
            if entry is None or entry.entry_type != "hash":
                hmap = HashTable()
                hmap.set(field, value)
                store.set(hash_key, Entry("hash", hmap))
            else:
                entry.value.set(field, value)
        elif op == "LPUSH":
            key, value = record[1], record[2]
            entry = self._get_live_entry(store, key)
            if entry is None or entry.entry_type != "list":
                store.set(key, Entry("list", [value]))
            else:
                entry.value.insert(0, value)
        elif op == "RPUSH":
            key, value = record[1], record[2]
            entry = self._get_live_entry(store, key)
            if entry is None or entry.entry_type != "list":
                store.set(key, Entry("list", [value]))
            else:
                entry.value.append(value)
        elif op == "SET_KEEP_TTL":
            key, value = record[1], record[2]
            existing = self._get_live_entry(store, key)
            ttl_val = existing.expires_at if existing is not None else None
            store.set(key, Entry("string", value, ttl_val))
        elif op == "FLUSHDB":
            store.clear()
        elif op == "TX":
            for sub_record in record[1]:
                self._apply_record(store, sub_record)

    # ------------------------------------------------------------------
    # Basic: SET / GET
    # ------------------------------------------------------------------

    def set(self, key: str, value: str) -> None:
        store = self._active_store()
        store.set(key, Entry("string", value))
        self._persist(["SET", key, value])

    def get(self, key: str) -> str | None:
        entry = self._get_live_entry(self._active_store(), key)
        if entry is None:
            return None
        if entry.entry_type != "string":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        return str(entry.value)

    # ------------------------------------------------------------------
    # Deletion & Existence: DEL / EXISTS
    # ------------------------------------------------------------------

    def delete(self, key: str) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, key)
        if entry is None:
            return 0
        store.delete(key)
        self._persist(["DEL", key])
        return 1

    def exists(self, key: str) -> int:
        entry = self._get_live_entry(self._active_store(), key)
        return 1 if entry is not None else 0

    # ------------------------------------------------------------------
    # Multi-ops: MSET / MGET
    # ------------------------------------------------------------------

    def mset(self, pairs: list[tuple[str, str]]) -> None:
        store = self._active_store()
        flat: list[str] = []
        for key, value in pairs:
            store.set(key, Entry("string", value))
            flat.append(key)
            flat.append(value)
        self._persist(["MSET", flat])

    def mget(self, keys: list[str]) -> list[str | None]:
        store = self._active_store()
        results: list[str | None] = []
        for key in keys:
            entry = self._get_live_entry(store, key)
            if entry is None or entry.entry_type != "string":
                results.append(None)
            else:
                results.append(str(entry.value))
        return results

    # ------------------------------------------------------------------
    # Expiration: EXPIRE / TTL
    # ------------------------------------------------------------------

    def expire(self, key: str, seconds: float) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, key)
        if entry is None:
            return 0
        if seconds <= 0:
            store.delete(key)
            self._persist(["DEL", key])
            return 1
        expires_at = time.time() + seconds
        entry.expires_at = expires_at
        self._persist(["EXPIRE_AT", key, expires_at])
        return 1

    def ttl(self, key: str) -> int:
        entry = self._get_live_entry(self._active_store(), key)
        if entry is None:
            return -2
        if entry.expires_at is None:
            return -1
        remaining = entry.expires_at - time.time()
        if remaining <= 0:
            self._active_store().delete(key)
            return -2
        return math.ceil(remaining)

    # ------------------------------------------------------------------
    # Range Queries: RANGE
    # ------------------------------------------------------------------

    def range_query(self, start: str, end: str) -> list[str]:
        store = self._active_store()
        matched: list[str] = []
        for key in store.keys():
            if self._get_live_entry(store, key) is not None:
                if start <= key <= end:
                    matched.append(key)
        matched.sort()
        return matched

    # ------------------------------------------------------------------
    # Transactions: BEGIN / COMMIT / ABORT
    # ------------------------------------------------------------------

    def begin(self) -> None:
        if self._in_tx:
            raise KVError("transaction already in progress")
        self._in_tx = True
        self._tx_store = self._clone_store(self._store)
        self._tx_ops = []

    def commit(self) -> None:
        if not self._in_tx or self._tx_store is None:
            raise KVError("no transaction in progress")
        if self._tx_ops:
            # Persist the entire transaction as a single atomic log line.
            self._log.append(["TX", self._tx_ops])
        self._store = self._tx_store
        self._tx_store = None
        self._tx_ops = []
        self._in_tx = False

    def abort(self) -> None:
        if not self._in_tx:
            raise KVError("no transaction in progress")
        self._tx_store = None
        self._tx_ops = []
        self._in_tx = False

    # ------------------------------------------------------------------
    # Hashes: HSET / HGET / HGETALL
    # ------------------------------------------------------------------

    def hset(self, hash_key: str, field: str, value: str) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, hash_key)
        if entry is None:
            hmap = HashTable()
            hmap.set(field, value)
            store.set(hash_key, Entry("hash", hmap))
            created = True
        elif entry.entry_type != "hash":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        else:
            created = entry.value.set(field, value)
        self._persist(["HSET", hash_key, field, value])
        return 1 if created else 0

    def hget(self, hash_key: str, field: str) -> str | None:
        entry = self._get_live_entry(self._active_store(), hash_key)
        if entry is None:
            return None
        if entry.entry_type != "hash":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        val = entry.value.get(field)
        return None if val is None else str(val)

    def hgetall(self, hash_key: str) -> list[tuple[str, str]]:
        entry = self._get_live_entry(self._active_store(), hash_key)
        if entry is None:
            return []
        if entry.entry_type != "hash":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        pairs = [(str(k), str(v)) for k, v in entry.value.items()]
        pairs.sort(key=lambda pair: pair[0])
        return pairs

    # ------------------------------------------------------------------
    # Lists: LPUSH / RPUSH / LRANGE
    # ------------------------------------------------------------------

    def lpush(self, key: str, value: str) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, key)
        if entry is None:
            items = [value]
            store.set(key, Entry("list", items))
        elif entry.entry_type != "list":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        else:
            entry.value.insert(0, value)
            items = entry.value
        self._persist(["LPUSH", key, value])
        return len(items)

    def rpush(self, key: str, value: str) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, key)
        if entry is None:
            items = [value]
            store.set(key, Entry("list", items))
        elif entry.entry_type != "list":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        else:
            entry.value.append(value)
            items = entry.value
        self._persist(["RPUSH", key, value])
        return len(items)

    def lrange(self, key: str, start: int, stop: int) -> list[str]:
        entry = self._get_live_entry(self._active_store(), key)
        if entry is None:
            return []
        if entry.entry_type != "list":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        items: list[str] = entry.value
        length = len(items)
        if length == 0:
            return []
        if start < 0:
            start = length + start
        if stop < 0:
            stop = length + stop
        start = max(0, start)
        stop = min(length - 1, stop)
        if start > stop or start >= length:
            return []
        return list(items[start : stop + 1])

    # ------------------------------------------------------------------
    # Counters: INCR / DECR
    # ------------------------------------------------------------------

    def _adjust_counter(self, key: str, delta: int) -> int:
        store = self._active_store()
        entry = self._get_live_entry(store, key)
        if entry is None:
            current = 0
            expires_at = None
        elif entry.entry_type != "string":
            raise KVError("WRONGTYPE operation against a key holding the wrong kind")
        else:
            try:
                current = int(entry.value)
            except ValueError as exc:
                raise KVError("value is not an integer") from exc
            expires_at = entry.expires_at

        new_val = current + delta
        store.set(key, Entry("string", str(new_val), expires_at))
        self._persist(["SET_KEEP_TTL", key, str(new_val)])
        return new_val

    def incr(self, key: str) -> int:
        return self._adjust_counter(key, 1)

    def decr(self, key: str) -> int:
        return self._adjust_counter(key, -1)

    # ------------------------------------------------------------------
    # Management: FLUSHDB
    # ------------------------------------------------------------------

    def flushdb(self) -> None:
        self._active_store().clear()
        self._persist(["FLUSHDB"])
