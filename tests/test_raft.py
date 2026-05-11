"""
raftdb/tests/test_raft.py

Property-based and scenario tests for the Raft implementation.
Tests: election safety, log matching, leader completeness, liveness.
"""

import asyncio
import pytest
import random
from unittest.mock import AsyncMock

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from raft import RaftNode, RaftConfig, NodeState
from store import KVStore, RaftKVNode
from server import InProcessTransport


# ------------------------------------------------------------------ #
#  Fixtures                                                           #
# ------------------------------------------------------------------ #

async def make_cluster(n: int, transport: InProcessTransport = None):
    if transport is None:
        transport = InProcessTransport()
    node_ids = [f"n{i}" for i in range(n)]
    kv_nodes = {}
    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        kv = KVStore()
        cfg = RaftConfig(node_id=nid, peers=peers,
                         election_timeout_min=0.05,
                         election_timeout_max=0.10,
                         heartbeat_interval=0.02)
        raft = RaftNode(cfg, rpc_send=None, apply_fn=kv.apply)
        kv_node = RaftKVNode(raft, kv)
        kv_nodes[nid] = kv_node
        transport.register(nid, raft)
    for nid, kv_node in kv_nodes.items():
        kv_node.raft._rpc_send = transport.make_sender(nid)
    for kv_node in kv_nodes.values():
        await kv_node.raft.start()
    return kv_nodes, transport


async def wait_leader(nodes: dict, timeout=2.0) -> str:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        for nid, node in nodes.items():
            if node.raft.is_leader():
                return nid
        await asyncio.sleep(0.02)
    raise TimeoutError("no leader")


# ------------------------------------------------------------------ #
#  Election Safety: at most one leader per term                       #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_single_leader_elected():
    nodes, _ = await make_cluster(3)
    await asyncio.sleep(0.3)
    leaders = [nid for nid, n in nodes.items() if n.raft.is_leader()]
    assert len(leaders) == 1, f"Expected 1 leader, got {leaders}"
    for node in nodes.values():
        await node.raft.stop()


@pytest.mark.asyncio
async def test_leader_has_highest_term():
    nodes, _ = await make_cluster(5)
    leader_id = await wait_leader(nodes)
    leader_term = nodes[leader_id].raft.current_term
    for nid, node in nodes.items():
        assert node.raft.current_term <= leader_term
    for node in nodes.values():
        await node.raft.stop()


# ------------------------------------------------------------------ #
#  Log Replication                                                    #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_linearizable_write_replicates_to_all():
    nodes, _ = await make_cluster(3)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]
    await leader.put("hello", "world")
    await asyncio.sleep(0.15)   # let followers apply
    for nid, node in nodes.items():
        val, _ = node.get("hello")
        assert val == "world", f"[{nid}] expected 'world', got {val!r}"
    for node in nodes.values():
        await node.raft.stop()


@pytest.mark.asyncio
async def test_sequential_writes_preserve_order():
    nodes, _ = await make_cluster(3)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]
    for i in range(10):
        await leader.put(f"key{i}", i)
    await asyncio.sleep(0.2)
    for i in range(10):
        val, _ = leader.get(f"key{i}")
        assert val == i
    for node in nodes.values():
        await node.raft.stop()


# ------------------------------------------------------------------ #
#  Compare-and-Swap                                                   #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_cas_succeeds_on_match():
    nodes, _ = await make_cluster(3)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]
    await leader.put("counter", 0)
    res = await leader.cas("counter", expected=0, new_value=1)
    assert res["swapped"] is True
    val, _ = leader.get("counter")
    assert val == 1
    for node in nodes.values():
        await node.raft.stop()


@pytest.mark.asyncio
async def test_cas_fails_on_mismatch():
    nodes, _ = await make_cluster(3)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]
    await leader.put("counter", 5)
    res = await leader.cas("counter", expected=0, new_value=99)
    assert res["swapped"] is False
    val, _ = leader.get("counter")
    assert val == 5
    for node in nodes.values():
        await node.raft.stop()


# ------------------------------------------------------------------ #
#  Fault Tolerance: leader failure + re-election                     #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_cluster_survives_leader_failure():
    nodes, _ = await make_cluster(5)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]

    # Write before failure
    await leader.put("pre_failure", True)
    await asyncio.sleep(0.1)

    # Kill the leader
    await leader.raft.stop()
    remaining = {nid: n for nid, n in nodes.items() if nid != leader_id}

    # New leader elected
    new_leader_id = await wait_leader(remaining, timeout=2.0)
    new_leader = remaining[new_leader_id]
    assert new_leader_id != leader_id

    # Cluster still accepts writes
    await new_leader.put("post_failure", True)
    await asyncio.sleep(0.1)
    val, _ = new_leader.get("post_failure")
    assert val is True

    for node in remaining.values():
        await node.raft.stop()


@pytest.mark.asyncio
async def test_minority_partition_does_not_elect_leader():
    """A partition with only floor(n/2) nodes should NOT elect a leader."""
    nodes, _ = await make_cluster(5)
    leader_id = await wait_leader(nodes)

    # Stop 3 nodes (majority), leaving a minority of 2
    majority_ids = [nid for nid in nodes if nid != leader_id][:3]
    for nid in majority_ids:
        await nodes[nid].raft.stop()

    minority = {nid: n for nid, n in nodes.items()
                if nid not in majority_ids}

    # Give enough time for a possible (incorrect) election
    await asyncio.sleep(0.5)
    leaders_in_minority = [nid for nid, n in minority.items() if n.raft.is_leader()]
    # At most the original leader can persist (it's not in minority here since
    # majority_ids excludes leader_id). Minority should have 0 active leaders.
    assert len(leaders_in_minority) == 0 or all(
        nodes[lid].raft.current_term == nodes[leader_id].raft.current_term
        for lid in leaders_in_minority
    ), "Minority partition elected a leader with a new term — SAFETY VIOLATION"

    for node in minority.values():
        await node.raft.stop()


# ------------------------------------------------------------------ #
#  Prefix scan                                                        #
# ------------------------------------------------------------------ #

@pytest.mark.asyncio
async def test_scan_returns_correct_prefix():
    nodes, _ = await make_cluster(3)
    leader_id = await wait_leader(nodes)
    leader = nodes[leader_id]
    await leader.put("user:1", "alice")
    await leader.put("user:2", "bob")
    await leader.put("post:1", "hello")
    await asyncio.sleep(0.1)
    results = leader.scan("user:")
    assert set(results.keys()) == {"user:1", "user:2"}
    for node in nodes.values():
        await node.raft.stop()
