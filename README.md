# raftdb

A distributed key-value store built from scratch on the Raft consensus algorithm.

```
                     ┌─────────────────────────────────────────────┐
                     │               Client Requests               │
                     └─────────────┬─────────────────┬────────────┘
                                   │                 │
                              PUT / CAS           GET / SCAN
                                   │                 │
                     ┌─────────────▼─────────────────▼────────────┐
                     │             HTTP API Layer                  │
                     │    GET /v1/keys/:k   PUT /v1/keys/:k       │
                     │    POST /v1/keys/:k/cas   GET /v1/scan     │
                     └─────────────────────┬──────────────────────┘
                                           │
              ┌────────────────────────────▼──────────────────────────────┐
              │                      Raft Layer                           │
              │                                                           │
              │  ┌──────────┐    ┌──────────┐    ┌──────────┐           │
              │  │ node0    │    │ node1    │    │ node2    │           │
              │  │ LEADER   │◄──►│ FOLLOWER │◄──►│ FOLLOWER │           │
              │  │ term=4   │    │ term=4   │    │ term=4   │           │
              │  └────┬─────┘    └────┬─────┘    └────┬─────┘           │
              │       │               │               │                   │
              │  propose()    AppendEntries RPC   AppendEntries RPC      │
              │  log append   ─────────────────►  ─────────────────►    │
              │  await quorum  ◄─── ack ──────    ◄─── ack ──────       │
              │  commit_index++                                          │
              └────────────────────────────┬──────────────────────────────┘
                                           │
                     ┌─────────────────────▼──────────────────────┐
                     │              KV State Machine               │
                     │                                             │
                     │  apply(PUT)  apply(DELETE)  apply(CAS)     │
                     │                                             │
                     │  { "user:1": {...}, "user:2": {...} }       │
                     └─────────────────────────────────────────────┘
```

## What it implements

- **Raft leader election** with randomized timeouts and term tracking
- **Log replication** with majority quorum acknowledgement before commit
- **Fast log backtracking** via conflict index hints (O(1) convergence vs O(n) naive)
- **Compare-and-swap (CAS)** for lock-free concurrent updates
- **Prefix scan** across the keyspace
- **Leader re-election** on failure — cluster remains available as long as a majority is up
- **Linearizable writes** via Raft; stale reads with ReadIndex extension point

## Why this is hard

The Raft paper is deceptively clean. Getting the implementation right requires handling:

- Stale RPCs from old terms arriving out of order
- Leaders that get partitioned and come back with a stale commit index
- Log divergence between nodes that each saw different failures
- The "only commit entries from the current term" rule (Section 5.4.2)
- Livelock during elections (solved with randomized timeouts)

Every edge case in this codebase maps to a specific failure scenario described in the Ongaro & Ousterhout paper.

## Quick start

```bash
pip install -r requirements.txt

# Run the 5-node in-process demo
python demo.py

# Run tests
pytest tests/ --asyncio-mode=auto -v
```

## Demo output (abridged)

```
Leader elected: node2 (term=1)

--- Linearizable PUT ---
  PUT user:0 -> version=1
  PUT user:1 -> version=2
  PUT user:2 -> version=3

--- Stale GET from followers ---
  [node0] GET user:2 -> {'name': 'Alice2', 'score': 200} (v3)
  [node1] GET user:2 -> {'name': 'Alice2', 'score': 200} (v3)

--- Killing leader node2 ---
  New leader elected: node0 (term=2)

--- Writes continue without interruption ---
  PUT post_failure:0 -> version=6
  PUT post_failure:1 -> version=7
```

## Architecture

| Component | File | Responsibility |
|-----------|------|---------------|
| `RaftNode` | `raft.py` | Consensus: election, log replication, commit |
| `KVStore` | `store.py` | State machine: GET/PUT/DELETE/CAS/SCAN |
| `RaftKVNode` | `store.py` | Combines Raft + KV into a single API surface |
| `RaftHTTPServer` | `server.py` | REST API over the KV node |
| `InProcessTransport` | `server.py` | In-memory RPC transport for testing |

## API

```
PUT    /v1/keys/{key}       { "value": any }
GET    /v1/keys/{key}       -> { key, value, version }
DELETE /v1/keys/{key}
POST   /v1/keys/{key}/cas   { "expected": any, "new_value": any }
GET    /v1/scan?prefix=foo
GET    /v1/status
```

## Properties

| Property | Guarantee |
|----------|-----------|
| Safety | At most one leader per term (election safety) |
| Durability | Committed entries survive any minority of failures |
| Availability | Cluster available as long as `⌈n/2⌉` nodes are up |
| Write consistency | Linearizable (all writes go through the leader) |
| Read consistency | Stale by default; full linearizability via ReadIndex |

## References

- Ongaro & Ousterhout, [_In Search of an Understandable Consensus Algorithm_](https://raft.github.io/raft.pdf), USENIX ATC 2014
- [The Raft visualization](https://raft.github.io)
