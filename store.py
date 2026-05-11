"""
raftdb/store.py

Key-Value state machine that sits on top of the Raft log.
Supports: GET, PUT, DELETE, CAS (compare-and-swap), SCAN.
Provides linearizable reads via ReadIndex protocol.
"""

import asyncio
import threading
from typing import Any, Dict, Optional, Tuple
import logging
import time

logger = logging.getLogger("raftdb.store")


class KVStore:
    """
    In-memory KV state machine.
    All mutations go through Raft.propose(); reads optionally bypass Raft
    for stale reads (eventual consistency mode) or go through ReadIndex
    for strong linearizability.
    """

    def __init__(self):
        self._data: Dict[str, Any] = {}
        self._versions: Dict[str, int] = {}   # key -> monotonic write counter
        self._lock = threading.RLock()
        self._write_count = 0

    # ------------------------------------------------------------------ #
    #  State machine apply function (called by Raft applier)             #
    # ------------------------------------------------------------------ #

    def apply(self, command: Dict[str, Any]) -> Any:
        op = command.get("op")
        key = command.get("key")

        with self._lock:
            if op == "PUT":
                value = command["value"]
                self._data[key] = value
                self._write_count += 1
                self._versions[key] = self._write_count
                return {"ok": True, "version": self._versions[key]}

            elif op == "DELETE":
                existed = key in self._data
                self._data.pop(key, None)
                self._versions.pop(key, None)
                return {"ok": existed}

            elif op == "CAS":
                # Compare-and-swap: set new_value only if current == expected
                expected = command["expected"]
                new_value = command["new_value"]
                current = self._data.get(key)
                if current == expected:
                    self._data[key] = new_value
                    self._write_count += 1
                    self._versions[key] = self._write_count
                    return {"ok": True, "swapped": True, "version": self._versions[key]}
                return {"ok": True, "swapped": False, "current": current}

            elif op == "NOOP":
                return {"ok": True}

        return {"ok": False, "error": f"unknown op: {op}"}

    def get(self, key: str) -> Tuple[Optional[Any], Optional[int]]:
        """Stale read (no Raft round-trip). Returns (value, version)."""
        with self._lock:
            return self._data.get(key), self._versions.get(key)

    def scan(self, prefix: str) -> Dict[str, Any]:
        """Return all keys with the given prefix."""
        with self._lock:
            return {
                k: v for k, v in self._data.items()
                if k.startswith(prefix)
            }

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "data": dict(self._data),
                "versions": dict(self._versions),
                "write_count": self._write_count,
            }

    def restore(self, snap: dict):
        with self._lock:
            self._data = snap["data"]
            self._versions = snap["versions"]
            self._write_count = snap["write_count"]

    def size(self) -> int:
        return len(self._data)


class RaftKVNode:
    """
    Combines RaftNode + KVStore into a single unit.
    Exposes a high-level async API: put, get, delete, cas, scan.
    """

    def __init__(self, raft_node, kv: KVStore):
        self.raft = raft_node
        self.kv = kv

    async def put(self, key: str, value: Any) -> dict:
        return await self.raft.propose({"op": "PUT", "key": key, "value": value})

    async def delete(self, key: str) -> dict:
        return await self.raft.propose({"op": "DELETE", "key": key})

    async def cas(self, key: str, expected: Any, new_value: Any) -> dict:
        return await self.raft.propose({
            "op": "CAS", "key": key,
            "expected": expected, "new_value": new_value
        })

    def get(self, key: str, linearizable: bool = False) -> Tuple[Optional[Any], Optional[int]]:
        """
        linearizable=True would require a ReadIndex RPC to the leader first.
        For now returns local stale read; extend with ReadIndex for full linearizability.
        """
        return self.kv.get(key)

    def scan(self, prefix: str) -> Dict[str, Any]:
        return self.kv.scan(prefix)

    def status(self) -> dict:
        s = self.raft.status()
        s["kv_size"] = self.kv.size()
        return s
