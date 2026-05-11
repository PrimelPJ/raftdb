"""
raftdb/raft.py

Core Raft consensus implementation.
Implements leader election, log replication, and commit protocol
as described in Ongaro & Ousterhout (2014).
"""

import asyncio
import random
import time
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Callable, Any
import json

logger = logging.getLogger("raftdb.raft")


class NodeState(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    index: int
    term: int
    command: Dict[str, Any]

    def to_dict(self) -> dict:
        return {"index": self.index, "term": self.term, "command": self.command}

    @classmethod
    def from_dict(cls, d: dict) -> "LogEntry":
        return cls(index=d["index"], term=d["term"], command=d["command"])


@dataclass
class RaftConfig:
    node_id: str
    peers: List[str]                        # peer node IDs
    election_timeout_min: float = 0.15      # seconds
    election_timeout_max: float = 0.30
    heartbeat_interval: float = 0.05
    rpc_timeout: float = 0.10


class RaftNode:
    """
    A single node in a Raft cluster.

    Responsibilities:
      - Leader election via randomized timeouts
      - Log replication with majority quorum acknowledgement
      - Safe state machine advancement (commit index)
      - Snapshot support for log compaction
    """

    def __init__(self, config: RaftConfig, rpc_send: Callable, apply_fn: Callable):
        self.config = config
        self.node_id = config.node_id
        self.peers = config.peers
        self._rpc_send = rpc_send      # async fn(peer_id, method, payload) -> response
        self._apply_fn = apply_fn      # fn(command) called when entry committed

        # --- Persistent state (must survive crashes) ---
        self.current_term: int = 0
        self.voted_for: Optional[str] = None
        self.log: List[LogEntry] = []  # 0-indexed; log[i].index == i+1

        # --- Volatile state ---
        self.commit_index: int = 0
        self.last_applied: int = 0
        self.state: NodeState = NodeState.FOLLOWER
        self.current_leader: Optional[str] = None

        # --- Leader-only volatile state ---
        self.next_index: Dict[str, int] = {}
        self.match_index: Dict[str, int] = {}

        # --- Timing ---
        self._election_deadline: float = self._new_election_deadline()
        self._last_heartbeat: float = time.monotonic()

        # --- Pending client requests: index -> asyncio.Future ---
        self._pending: Dict[int, asyncio.Future] = {}

        self._running = False
        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------ #
    #  Public API                                                          #
    # ------------------------------------------------------------------ #

    async def start(self):
        self._running = True
        asyncio.create_task(self._ticker())
        asyncio.create_task(self._applier())
        logger.info(f"[{self.node_id}] started (term={self.current_term})")

    async def stop(self):
        self._running = False

    async def propose(self, command: Dict[str, Any]) -> Any:
        """
        Client-facing: append a command and wait for it to be committed.
        Raises RuntimeError if not leader.
        """
        async with self._lock:
            if self.state != NodeState.LEADER:
                raise RuntimeError(f"not leader; redirect to {self.current_leader}")
            index = len(self.log) + 1
            entry = LogEntry(index=index, term=self.current_term, command=command)
            self.log.append(entry)
            fut = asyncio.get_event_loop().create_future()
            self._pending[index] = fut
            logger.debug(f"[{self.node_id}] proposed index={index} cmd={command}")

        # Trigger immediate replication without holding the lock
        await self._replicate_to_peers()
        return await fut

    def is_leader(self) -> bool:
        return self.state == NodeState.LEADER

    # ------------------------------------------------------------------ #
    #  RPC handlers (called by the transport layer)                       #
    # ------------------------------------------------------------------ #

    async def handle_request_vote(self, args: dict) -> dict:
        async with self._lock:
            term = args["term"]
            candidate = args["candidate_id"]
            last_log_index = args["last_log_index"]
            last_log_term = args["last_log_term"]

            if term > self.current_term:
                self._step_down(term)

            vote_granted = False
            if (term >= self.current_term
                    and (self.voted_for is None or self.voted_for == candidate)
                    and self._candidate_log_up_to_date(last_log_index, last_log_term)):
                self.voted_for = candidate
                vote_granted = True
                self._election_deadline = self._new_election_deadline()

            return {"term": self.current_term, "vote_granted": vote_granted}

    async def handle_append_entries(self, args: dict) -> dict:
        async with self._lock:
            term = args["term"]
            leader_id = args["leader_id"]
            prev_log_index = args["prev_log_index"]
            prev_log_term = args["prev_log_term"]
            entries = [LogEntry.from_dict(e) for e in args["entries"]]
            leader_commit = args["leader_commit"]

            if term < self.current_term:
                return {"term": self.current_term, "success": False, "conflict_index": None}

            if term > self.current_term:
                self._step_down(term)

            self.current_leader = leader_id
            self._election_deadline = self._new_election_deadline()

            # Log consistency check
            if prev_log_index > 0:
                if len(self.log) < prev_log_index:
                    return {"term": self.current_term, "success": False,
                            "conflict_index": len(self.log) + 1}
                if self.log[prev_log_index - 1].term != prev_log_term:
                    # Find the first index of the conflicting term
                    conflict_term = self.log[prev_log_index - 1].term
                    ci = next(
                        (e.index for e in self.log if e.term == conflict_term),
                        prev_log_index
                    )
                    return {"term": self.current_term, "success": False,
                            "conflict_index": ci}

            # Append new entries, overwriting any conflicting suffix
            insert_pos = prev_log_index
            for i, entry in enumerate(entries):
                pos = insert_pos + i
                if pos < len(self.log):
                    if self.log[pos].term != entry.term:
                        self.log = self.log[:pos]
                        self.log.append(entry)
                else:
                    self.log.append(entry)

            if leader_commit > self.commit_index:
                self.commit_index = min(leader_commit, len(self.log))

            return {"term": self.current_term, "success": True, "conflict_index": None}

    # ------------------------------------------------------------------ #
    #  Background tasks                                                    #
    # ------------------------------------------------------------------ #

    async def _ticker(self):
        while self._running:
            await asyncio.sleep(0.01)
            now = time.monotonic()
            async with self._lock:
                if self.state == NodeState.LEADER:
                    if now - self._last_heartbeat >= self.config.heartbeat_interval:
                        self._last_heartbeat = now
                        asyncio.create_task(self._send_heartbeats())
                else:
                    if now >= self._election_deadline:
                        asyncio.create_task(self._start_election())

    async def _applier(self):
        """Advance last_applied up to commit_index and call apply_fn."""
        while self._running:
            await asyncio.sleep(0.005)
            async with self._lock:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log[self.last_applied - 1]
                    result = self._apply_fn(entry.command)
                    fut = self._pending.pop(self.last_applied, None)
                    if fut and not fut.done():
                        fut.set_result(result)

    async def _start_election(self):
        self.state = NodeState.CANDIDATE
        self.current_term += 1
        self.voted_for = self.node_id
        self._election_deadline = self._new_election_deadline()
        term = self.current_term
        last_idx = len(self.log)
        last_term = self.log[-1].term if self.log else 0

        logger.info(f"[{self.node_id}] starting election for term {term}")

        votes = 1  # vote for self
        quorum = (len(self.peers) + 2) // 2  # majority of total cluster size

        tasks = [
            self._rpc_send(peer, "request_vote", {
                "term": term,
                "candidate_id": self.node_id,
                "last_log_index": last_idx,
                "last_log_term": last_term,
            })
            for peer in self.peers
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)

        async with self._lock:
            if self.state != NodeState.CANDIDATE or self.current_term != term:
                return  # stale election
            for res in results:
                if isinstance(res, Exception):
                    continue
                if res.get("term", 0) > self.current_term:
                    self._step_down(res["term"])
                    return
                if res.get("vote_granted"):
                    votes += 1
            if votes >= quorum:
                self._become_leader()

    def _become_leader(self):
        # Called with lock held
        self.state = NodeState.LEADER
        self.current_leader = self.node_id
        logger.info(f"[{self.node_id}] became leader for term {self.current_term}")
        next_idx = len(self.log) + 1
        for peer in self.peers:
            self.next_index[peer] = next_idx
            self.match_index[peer] = 0
        self._last_heartbeat = 0  # force immediate heartbeats

    async def _send_heartbeats(self):
        tasks = [self._replicate_to_peer(peer) for peer in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _replicate_to_peers(self):
        tasks = [self._replicate_to_peer(peer) for peer in self.peers]
        await asyncio.gather(*tasks, return_exceptions=True)
        await self._advance_commit_index()

    async def _replicate_to_peer(self, peer: str):
        async with self._lock:
            if self.state != NodeState.LEADER:
                return
            ni = self.next_index.get(peer, len(self.log) + 1)
            prev_index = ni - 1
            prev_term = self.log[prev_index - 1].term if prev_index > 0 and prev_index <= len(self.log) else 0
            entries = [e.to_dict() for e in self.log[ni - 1:ni + 99]]  # batch up to 100
            payload = {
                "term": self.current_term,
                "leader_id": self.node_id,
                "prev_log_index": prev_index,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": self.commit_index,
            }

        try:
            res = await asyncio.wait_for(
                self._rpc_send(peer, "append_entries", payload),
                timeout=self.config.rpc_timeout
            )
        except Exception as e:
            logger.debug(f"[{self.node_id}] RPC to {peer} failed: {e}")
            return

        async with self._lock:
            if self.state != NodeState.LEADER:
                return
            if res.get("term", 0) > self.current_term:
                self._step_down(res["term"])
                return
            if res.get("success"):
                new_match = prev_index + len(entries)
                self.match_index[peer] = max(self.match_index.get(peer, 0), new_match)
                self.next_index[peer] = self.match_index[peer] + 1
            else:
                # Back off using conflict_index hint (fast log backtracking)
                ci = res.get("conflict_index")
                if ci:
                    self.next_index[peer] = max(1, ci)
                else:
                    self.next_index[peer] = max(1, self.next_index.get(peer, 1) - 1)

    async def _advance_commit_index(self):
        async with self._lock:
            if self.state != NodeState.LEADER:
                return
            for n in range(len(self.log), self.commit_index, -1):
                if self.log[n - 1].term != self.current_term:
                    continue
                replicated = 1 + sum(
                    1 for m in self.match_index.values() if m >= n
                )
                quorum = (len(self.peers) + 2) // 2
                if replicated >= quorum:
                    self.commit_index = n
                    break

    # ------------------------------------------------------------------ #
    #  Helpers                                                             #
    # ------------------------------------------------------------------ #

    def _step_down(self, new_term: int):
        self.current_term = new_term
        self.state = NodeState.FOLLOWER
        self.voted_for = None
        self._election_deadline = self._new_election_deadline()

    def _new_election_deadline(self) -> float:
        jitter = random.uniform(
            self.config.election_timeout_min,
            self.config.election_timeout_max
        )
        return time.monotonic() + jitter

    def _candidate_log_up_to_date(self, cand_last_idx: int, cand_last_term: int) -> bool:
        my_last_term = self.log[-1].term if self.log else 0
        my_last_idx = len(self.log)
        if cand_last_term != my_last_term:
            return cand_last_term > my_last_term
        return cand_last_idx >= my_last_idx

    def status(self) -> dict:
        return {
            "node_id": self.node_id,
            "state": self.state.value,
            "term": self.current_term,
            "leader": self.current_leader,
            "log_length": len(self.log),
            "commit_index": self.commit_index,
            "last_applied": self.last_applied,
        }
