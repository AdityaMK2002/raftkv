# Architecture

This document explains how raftkv is put together and *why* it is built that way. It is organised bottom-up.

```
┌──────────────────────────── client ─────────────────────────────┐
│ kv.Clerk / shardkv.Clerk  →  rpcclient (leader hunting, retries) │
└───────────────┬──────────────────────────────────┬──────────────┘
                │ Command RPC                      │ Query/Join/... RPC
        ┌───────▼────────┐  pull/delete shards  ┌──▼─────────────┐
        │ shardkv group  │◄────────────────────►│ shardkv group  │      ┌──────────────┐
        │  (Raft group)  │                      │  (Raft group)  │─────►│ shardctrler  │
        └───────┬────────┘                      └────────────────┘      │ (Raft group) │
                ▼                                                       └──────────────┘
        rsm.RSM  ── Submit(cmd) → waits for commit → state machine Apply(cmd)
                ▼
        raft.Raft ── persistence via storage.Storage, RPC via transport.Client
```

## 1. Transport (`internal/transport`)

A tiny generic RPC layer. Handlers are registered on a `Mux` with `Register[Args, Reply](mux, method, fn)`; callers use a `Client` (`Call(method, args, reply) error`). Payloads are JSON.

Two implementations:

- **`Network`** — an in-process simulated network used by every cluster test. It can drop, delay and reorder messages, disconnect a server, partition into groups, heal, and remove/re-add a server (a "crash"). Messages are JSON-copied so nodes never share memory, and replies belonging to a dead incarnation of a server are discarded. Failures are therefore realistic: a request can be applied while its reply is lost.
- **HTTP** — `POST /rpc/{method}`. The *same* Raft/KV code runs over it in `internal/node` and in the end-to-end tests.

Because the network is injected, Raft has no idea whether it is under test or in production.

## 2. Storage (`internal/storage`)

`Storage` persists two blobs: Raft state (term, vote, log) and the latest snapshot. `Memory` is used by tests (with `Clone` to simulate a crash that preserves disk contents). `File` writes `tmp → fsync → atomic rename`, with a CRC32C header so torn or corrupt files are detected (`ErrCorrupt`) rather than silently read. The snapshot is written *before* the state that refers to it, so a crash between the two leaves a consistent (older) state.

Raft treats a storage error as fatal (fail-stop): continuing after failing to persist a vote or log entry would violate Raft's safety assumptions.

## 3. Raft (`internal/raft`)

Files: `types.go` (RPC types, config), `raft.go` (state, persistence), `election.go`, `replication.go`, `snapshot.go`, `apply.go`.

### Election
- Randomized timeouts in a configurable range; heartbeat interval well below the minimum.
- **Pre-vote**: before incrementing its term, a candidate asks peers whether they *would* vote for it. Peers that heard from a leader recently refuse (leader stickiness). A node isolated by a partition therefore cannot inflate its term and depose a healthy leader when it rejoins. `Config.DisablePreVote` exists so a test can show the disruption actually occurs without it.
- Vote granting requires the candidate's log be at least as up to date (last term, then last index); `votedFor` and `currentTerm` are persisted *before* replying.
- A new leader immediately appends a **no-op** entry in its own term. Raft may only commit entries from the current term by counting replicas (Figure 8 of the paper); the no-op lets earlier-term entries commit safely and makes the leader's commit index current.

### Replication
- One replicator goroutine per peer with **at most one in-flight RPC** — no pile-up of stale AppendEntries behind a slow follower.
- On rejection the follower returns a conflict term and index so the leader skips back a whole term at a time instead of one entry per round trip.
- Followers truncate only on a real conflict (never on every append — reordered/duplicate RPCs must not delete committed entries).
- The commit index advances only for entries from the leader's current term with a majority `matchIndex`.
- `MaxEntriesPerAppend` bounds message size.

### Applying
An **applier goroutine** delivers committed entries (or a pending snapshot) to the service on a channel, in order, outside the Raft lock so a slow state machine never blocks consensus.

### Snapshots
The service calls `Raft.Snapshot(index, data)` once its state covers that index; Raft discards the log prefix. A follower that is behind the discarded prefix is sent the whole snapshot via `InstallSnapshot` (one RPC; chunking is future work). The index/term of the log base are tracked so every log access goes through offset helpers.

## 4. Replicated state machine (`internal/rsm`)

`rsm.RSM` owns a Raft instance and turns "agree on a log" into "run a deterministic state machine":

- `Submit(cmd)` proposes a command and blocks until it is applied, returning the state machine's result. It registers a waiter keyed by **(index, term)**. If the entry at that index is later applied with a different term (the leader was deposed and the slot overwritten), the waiter is failed with `ErrWrongLeader` — never a false success. A timeout returns `ErrTimeout`.
- The apply loop skips indexes already applied (restart/snapshot overlap) and triggers a snapshot when the persisted Raft state exceeds `MaxRaftState`. The snapshot is an envelope `{LastApplied, State}` so a restore knows exactly which commands it already contains.
- **Sessions** (`sessions.go`): each client has a `ClientID` and a strictly increasing `Seq`, with one outstanding request at a time. The table remembers the last `Seq` and its result. A duplicate is answered from the cache without re-executing; an older one is ignored. This gives **exactly-once** execution even though the network is at-least-once (clerks retry on timeout and on leader change). The table is part of the replicated state, so it survives failover and snapshots.

## 5. Single-group KV (`internal/kv`)

`Store` is the deterministic state machine (`Put`, `Append`, `Delete`, `Get`). `Server` wires it to an `rsm.RSM`; `Clerk` finds the leader, retries, and attaches `(ClientID, Seq)`.

Reads go through the log too. That is the simplest way to be linearizable: a read is ordered after every earlier write and cannot be served by a stale (deposed) leader, because a deposed leader cannot commit. The cost is latency/throughput; `ReadIndex` or leases are the standard optimisation (listed as future work).

## 6. Sharding

### Shard controller (`internal/shardctrler`)
A Raft-replicated service holding a sequence of numbered **configurations**: `Shards [16]gid` and `Groups gid → servers`. Operations: `Join`, `Leave`, `Move`, `Query(n)`. `Rebalance` is a pure, deterministic function (important — every replica must compute the same result): it spreads shards evenly across groups while **moving as few shards as possible**, with ties broken in a stable order. Property tests check evenness, minimal movement, determinism and that unassigned shards get adopted.

### Keys to shards
`Key2Shard(key) = fnv1a(key) % 16`.

### Replica groups (`internal/shardkv`)
Each group is an `rsm.RSM` whose state machine tracks, per shard, data **and** a state:

| State | Meaning |
|-------|---------|
| `Invalid` | not owned, no data |
| `Serving` | owned and serving requests |
| `Pulling` | newly assigned; data must be fetched from the previous owner |
| `BePulled` | no longer owned; old data held until the new owner confirms receipt |
| `GCing` | data received; waiting to tell the old owner it may delete (still serves) |

A leader goroutine polls the controller for configuration `current+1` (never skipping), and only when **every shard is stable** (no Pulling/BePulled/GCing) does it propose the next configuration through Raft. Each step is itself a replicated command, so all replicas in the group agree and a leader crash mid-migration just means the next leader continues:

1. **Config op** — apply the new configuration; shards gained become `Pulling`, shards lost become `BePulled`.
2. **PullShards** — the new owner asks the old group (an RPC the old group answers only once it has reached that configuration, from a stable `BePulled` shard).
3. **InsertShards** — the received data **and the client sessions for those keys** are applied via the log.
4. **DeleteShards** — the new owner tells the old group to delete; the old group does so through its log.
5. **ConfirmGC** — the new owner flips `GCing → Serving`.

Design points worth knowing:
- Sessions travel with the shard. Otherwise a client retry that straddles a migration could be executed twice (mutation M6 in the testing section demonstrates the test catching exactly this).
- **Ownership is re-checked at apply time**, not just when the request arrived: a command committed after the shard moved away must be rejected (`ErrWrongGroup`) rather than applied to stale data.
- `GCing` shards still serve — the data is already fully present, so there is no availability gap while cleanup completes.
- Operations are idempotent and guarded by configuration number, so duplicated or late RPCs are harmless.

## 7. Node wiring (`internal/node`)

`node.Run(ctx, Config)` builds the right stack for a role (`kv`, `shardctrler`, `shardkv`), picks file storage when `DataDir` is set, and serves one `http.Server` with:

- `/rpc/{method}` — Raft and service RPCs,
- `GET /healthz`, `GET /v1/status` — liveness and Raft status (role, term, indexes),
- for `kv` role, `/v1/keys/{key}` — the REST façade (a follower answers `307` to the leader).

## 8. Testing strategy

| Layer | How it is tested |
|-------|------------------|
| Pure logic (`Rebalance`, `Store`, `Sessions`, linearizability checker) | table-driven + property tests |
| Raft handlers | direct unit tests of `RequestVote`/`AppendEntries` edge cases, a scripted fake follower to reproduce Figure 8 deterministically, vote-persistence |
| Raft cluster | simulated network: election, re-election, partitions, drops/delays/reordering, crash-restart, snapshots, pre-vote (+ a control without it), RPC efficiency |
| rsm | stranded leader fails its callers and its command is discarded; restore from snapshot applies each command exactly once |
| kv / shardkv | concurrent clerks under chaos, **linearizability check of recorded histories**, migration with live traffic, GC verification |
| end to end | real processes' code over real HTTP: failover and full-cluster restart from disk |

### Linearizability checking
`internal/linearize` implements the Wing–Gong algorithm with memoization (per key). Chaos tests record each operation's invocation/response times and results, including operations that never returned (pending ops may or may not have taken effect), and assert a valid sequential ordering exists.

### Validating the tests (mutation testing)
Passing tests prove little unless they can fail. Seven deliberate bugs were injected by hand, one at a time, and the suite was required to catch each:

| # | Mutation | Caught by |
|---|----------|-----------|
| M1 | no client dedup | exactly-once / linearizability tests |
| M2 | vote ignores log freshness | election-safety tests |
| M3 | vote not persisted | vote-persistence unit test |
| M4 | leader commits old-term entries by counting | Figure 8 unit test |
| M5 | follower truncates its log on every append | reordering / replication tests |
| M6 | sessions not migrated with shards | migration exactly-once test |
| M7 | old owner never garbage-collects | GC test |

Two of these initially slipped through; the vote-persistence and old-term-commit unit tests were added in response.

### Not verified here
The race detector needs cgo; it runs in CI (`go test -race ./...`) and with `make race`. The Dockerfile and compose file were written but not built in the authoring environment.

## 9. Design decisions and trade-offs

- **Everything through the log** (including reads) — simplicity and obvious linearizability over read performance.
- **Whole-state persistence** — one blob, atomic rename; trivially correct, O(state) per write. A WAL would fix this.
- **One in-flight RPC per peer** — bounded memory and no reordering amplification, at some cost to pipelining.
- **Generic JSON RPC** — slower than protobuf/gRPC but dependency-free and easy to inspect with curl.
- **Fixed membership** — avoids the subtlety of joint consensus; the shard layer provides scale-out by adding *groups* instead.
- **Fail-stop on storage errors** — a node that cannot persist must not keep acting as a voter.
