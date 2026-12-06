"""Custom in-memory separate-chaining hash table index (no built-in dict/map types)."""

from __future__ import annotations

from typing import Any


class _Node:
    """Singly-linked list node stored inside a hash table bucket."""

    __slots__ = ("key", "value", "next")

    def __init__(self, key: str, value: Any, next_node: _Node | None = None) -> None:
        self.key = key
        self.value = value
        self.next = next_node


class HashTable:
    """Custom separate-chaining hash table supporting O(1) average operations."""

    _INITIAL_CAPACITY = 16
    _LOAD_FACTOR = 0.75

    def __init__(self, capacity: int = _INITIAL_CAPACITY) -> None:
        # Ensure minimum bucket count of 4 and allocate empty bucket array.
        self._capacity = max(4, capacity)
        self._buckets: list[_Node | None] = [None] * self._capacity
        self._size = 0

    @staticmethod
    def _hash_key(key: str) -> int:
        """Compute a deterministic FNV-1a 32-bit hash for a string key."""
        h = 0x811C9DC5
        for byte in key.encode("utf-8"):
            # XOR the next UTF-8 byte and multiply by the 32-bit FNV prime.
            h ^= byte
            h = (h * 0x01000193) & 0xFFFFFFFF
        return h

    def _bucket_index(self, key: str, capacity: int | None = None) -> int:
        """Map a string key to a valid bucket slot via modulo reduction."""
        cap = self._capacity if capacity is None else capacity
        return self._hash_key(key) % cap

    def _resize(self) -> None:
        """Double bucket capacity and rehash all existing linked-list nodes."""
        new_capacity = self._capacity * 2
        new_buckets: list[_Node | None] = [None] * new_capacity
        for head in self._buckets:
            curr = head
            while curr is not None:
                # Detach node before inserting at the head of its new bucket chain.
                nxt = curr.next
                idx = self._bucket_index(curr.key, new_capacity)
                curr.next = new_buckets[idx]
                new_buckets[idx] = curr
                curr = nxt
        self._buckets = new_buckets
        self._capacity = new_capacity

    def set(self, key: str, value: Any) -> bool:
        """Insert or overwrite a key. Returns True if new, False if updated."""
        idx = self._bucket_index(key)
        curr = self._buckets[idx]
        # Walk the bucket chain to enforce last-write-wins on existing keys.
        while curr is not None:
            if curr.key == key:
                curr.value = value
                return False
            curr = curr.next

        # Prepend new node to bucket chain and trigger rehash if load factor exceeded.
        self._buckets[idx] = _Node(key, value, self._buckets[idx])
        self._size += 1
        if self._size / self._capacity > self._LOAD_FACTOR:
            self._resize()
        return True

    def get(self, key: str, default: Any = None) -> Any:
        """Retrieve the value stored for a key, or default if absent."""
        idx = self._bucket_index(key)
        curr = self._buckets[idx]
        while curr is not None:
            if curr.key == key:
                return curr.value
            curr = curr.next
        return default

    def contains(self, key: str) -> bool:
        """Return True if the key exists in the hash table."""
        idx = self._bucket_index(key)
        curr = self._buckets[idx]
        while curr is not None:
            if curr.key == key:
                return True
            curr = curr.next
        return False

    def delete(self, key: str) -> bool:
        """Remove a key if present. Returns True if removed, False otherwise."""
        idx = self._bucket_index(key)
        prev: _Node | None = None
        curr = self._buckets[idx]
        while curr is not None:
            if curr.key == key:
                # Unlink the matched node from either the bucket head or middle of chain.
                if prev is None:
                    self._buckets[idx] = curr.next
                else:
                    prev.next = curr.next
                self._size -= 1
                return True
            prev = curr
            curr = curr.next
        return False

    def keys(self) -> list[str]:
        """Return a list of all keys currently stored in the table."""
        result: list[str] = []
        for head in self._buckets:
            curr = head
            while curr is not None:
                result.append(curr.key)
                curr = curr.next
        return result

    def items(self) -> list[tuple[str, Any]]:
        """Return all (key, value) pairs currently stored in the table."""
        result: list[tuple[str, Any]] = []
        for head in self._buckets:
            curr = head
            while curr is not None:
                result.append((curr.key, curr.value))
                curr = curr.next
        return result

    def clear(self) -> None:
        """Reset the hash table back to its initial empty state."""
        self._capacity = self._INITIAL_CAPACITY
        self._buckets = [None] * self._capacity
        self._size = 0

    def __len__(self) -> int:
        """Return the number of active key-value entries in the table."""
        return self._size
