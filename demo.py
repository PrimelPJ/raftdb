"""
raftdb/demo.py

Spins up a 5-node Raft cluster in a single process using the
InProcessTransport, then runs a sequence of KV operations showing:
  - Leader election
  - Linearizable writes
  - Follower reads
  - Leader failure + re-election
  - Compare-and-swap (CAS)
"""

import asyncio
import logging
import random

from raft import RaftNode, RaftConfig
from store import KVStore, RaftKVNode
from server import InProcessTransport

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
)
logger = logging.getLogger("raftdb.demo")

CLUSTER_SIZE = 5


async def build_cluster():
    transport = InProcessTransport()
    node_ids = [f"node{i}" for i in range(CLUSTER_SIZE)]
    kv_nodes: dict[str, RaftKVNode] = {}

    for nid in node_ids:
        peers = [p for p in node_ids if p != nid]
        kv = KVStore()
        cfg = RaftConfig(node_id=nid, peers=peers)
        raft = RaftNode(cfg, rpc_send=None, apply_fn=kv.apply)
        kv_node = RaftKVNode(raft, kv)
        kv_nodes[nid] = kv_node
        transport.register(nid, raft)

    # Wire up senders now that all nodes are registered
    for nid, kv_node in kv_nodes.items():
        kv_node.raft._rpc_send = transport.make_sender(nid)

    # Start all nodes
    for kv_node in kv_nodes.values():
        await kv_node.raft.start()

    return kv_nodes


async def wait_for_leader(nodes: dict, timeout: float = 3.0) -> str:
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        for nid, node in nodes.items():
            if node.raft.is_leader():
                return nid
        await asyncio.sleep(0.05)
    raise TimeoutError("no leader elected within timeout")


async def main():
    print("\n" + "=" * 60)
    print("  raftdb — 5-node Raft cluster demo")
    print("=" * 60 + "\n")

    nodes = await build_cluster()
    print(f"Cluster of {CLUSTER_SIZE} nodes started. Waiting for election...\n")

    leader_id = await wait_for_leader(nodes)
    leader = nodes[leader_id]
    print(f"  Leader elected: {leader_id} (term={leader.raft.current_term})\n")

    # ------------------------------------------------------------------ #
    #  Basic PUT / GET                                                    #
    # ------------------------------------------------------------------ #
    print("--- Linearizable PUT ---")
    for i in range(5):
        key = f"user:{i}"
        value = {"name": f"Alice{i}", "score": i * 100}
        result = await leader.put(key, value)
        print(f"  PUT {key} -> version={result['version']}")

    await asyncio.sleep(0.1)   # let followers catch up

    print("\n--- Stale GET from followers ---")
    for nid, node in nodes.items():
        val, ver = node.get("user:2")
        print(f"  [{nid}] GET user:2 -> {val} (v{ver})")

    # ------------------------------------------------------------------ #
    #  Prefix SCAN                                                        #
    # ------------------------------------------------------------------ #
    print("\n--- Prefix SCAN 'user:' ---")
    results = leader.scan("user:")
    print(f"  Found {len(results)} keys: {list(results.keys())}")

    # ------------------------------------------------------------------ #
    #  Compare-and-Swap (CAS)                                            #
    # ------------------------------------------------------------------ #
    print("\n--- CAS ---")
    val, _ = leader.get("user:0")
    res = await leader.cas("user:0", expected=val, new_value={"name": "Updated", "score": 9999})
    print(f"  CAS user:0 -> swapped={res['swapped']}")

    # ------------------------------------------------------------------ #
    #  Simulate leader failure + re-election                             #
    # ------------------------------------------------------------------ #
    print(f"\n--- Killing leader {leader_id} ---")
    await leader.raft.stop()
    remaining = {nid: n for nid, n in nodes.items() if nid != leader_id}

    new_leader_id = await wait_for_leader(remaining)
    new_leader = remaining[new_leader_id]
    print(f"  New leader elected: {new_leader_id} (term={new_leader.raft.current_term})\n")

    print("--- Writes continue without interruption ---")
    for i in range(3):
        result = await new_leader.put(f"post_failure:{i}", {"ok": True})
        print(f"  PUT post_failure:{i} -> version={result['version']}")

    # ------------------------------------------------------------------ #
    #  Final cluster status                                               #
    # ------------------------------------------------------------------ #
    print("\n--- Cluster status ---")
    for nid, node in remaining.items():
        s = node.status()
        print(f"  [{nid}] state={s['state']:10s} term={s['term']} "
              f"log={s['log_length']} commit={s['commit_index']}")

    print("\n  raftdb demo complete.\n")


if __name__ == "__main__":
    asyncio.run(main())
