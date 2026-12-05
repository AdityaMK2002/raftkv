# raftkv

A distributed, fault-tolerant, **linearizable key-value store** written from scratch in Go (standard library only, no dependencies). It implements the Raft consensus algorithm — leader election, log replication, persistence, snapshots — and builds a sharded, rebalancing key-value service on top.

```
 clients ──► shardkv groups (each a Raft cluster) ◄── shard controller (Raft cluster)
                │  16 shards, live migration when groups join/leave
                ▼
          replicated state machine (rsm) ── exactly-once sessions
                ▼
              Raft (pre-vote, snapshots, durable storage)
                ▼
         transport: simulated network (tests)  |  HTTP/JSON (real nodes)
```

## Highlights

- **Raft** — randomized election timeouts, pre-vote with leader stickiness (a partitioned node cannot disrupt a healthy cluster), a no-op entry on election, fast log backtracking via conflict term/index, commit only of current-term entries, snapshots with `InstallSnapshot`, crash-safe persistence.
- **Linearizable** — every operation, reads included, goes through the log. Verified by a built-in Wing–Gong linearizability checker run against histories recorded under partitions, drops, delays and crashes.
- **Exactly-once** — per-client session tables make retried writes (including `append`) idempotent.
- **Sharding** — 16 shards, a Raft-replicated shard controller with deterministic minimal-movement rebalancing (`Join`/`Leave`/`Move`/`Query`), and a pull-based migration protocol with garbage collection. Sessions migrate with their shard, so exactly-once survives reconfiguration.
- **Durable storage** — checksummed (CRC32C) files written via temp file + fsync + atomic rename; nodes recover after `kill -9`.
- **Deterministic fault injection** — a simulated network (drop, delay, reorder, partition, heal, crash/restart) drives the cluster tests; the same code also runs over real HTTP.
- **Tested the tests** — hand-written mutations of the implementation (e.g. skipping dedup, ignoring log freshness in votes, committing old-term entries) are each caught by at least one test; see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#testing-strategy).

## Layout

```
cmd/
  raftkv-server/   one node (roles: kv, shardctrler, shardkv)
  raftkv-cli/      command-line client
  raftkv-demo/     in-process demo: failover, partition, snapshots, shard migration
internal/
  raft/            the consensus module
  rsm/             replicated state machine: Submit, apply loop, snapshots, sessions
  kv/              single-group linearizable KV service + clerk
  shardctrler/     shard configuration service + rebalancing
  shardkv/         sharded KV groups with shard migration
  rpcclient/       generic leader-seeking RPC client
  transport/       RPC mux, simulated network, HTTP transport
  storage/         durable state: in-memory and file-backed
  linearize/       linearizability checker
  sim/             test clusters (kv, sharded) shared by tests and the demo
  node/            wires a node together: RPC + REST + health/status
docs/ARCHITECTURE.md
scripts/           local cluster helpers
```

## Quick start

Requires Go 1.22+.

```sh
go build -o bin/ ./cmd/...     # or: make build
go run ./cmd/raftkv-demo all   # watch failover, partitions and shard migration
```

### Run a real 3-node cluster

```sh
./scripts/local-cluster.sh          # or scripts\local-cluster.ps1 on Windows
```

or by hand, one terminal each:

```sh
P=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
./bin/raftkv-server --id 0 --peers $P --data-dir data/n0
./bin/raftkv-server --id 1 --peers $P --data-dir data/n1
./bin/raftkv-server --id 2 --peers $P --data-dir data/n2
```

Talk to it with curl (`-L` follows the redirect to the leader):

```sh
curl -L -X PUT   --data 'world' http://127.0.0.1:7000/v1/keys/hello
curl -L                         http://127.0.0.1:7001/v1/keys/hello    # world
curl -L -X PATCH --data '!'     http://127.0.0.1:7002/v1/keys/hello    # append
curl -L -X DELETE               http://127.0.0.1:7000/v1/keys/hello
curl http://127.0.0.1:7000/v1/status                                   # role, term, log info
```

or with the CLI (exactly-once semantics, leader discovery and retries built in):

```sh
export RAFTKV_SERVERS=$P
./bin/raftkv-cli kv put hello world
./bin/raftkv-cli kv get hello
./bin/raftkv-cli status
```

Now kill the leader (`status` shows which node it is) and keep reading and writing: a new leader is elected within a fraction of a second. Restart it and it catches up. Stop *all* nodes and start them again: the data is still there.

### Run a sharded cluster

```sh
C=127.0.0.1:7100,127.0.0.1:7101,127.0.0.1:7102      # shard controller
A=127.0.0.1:7200,127.0.0.1:7201,127.0.0.1:7202      # replica group 1
B=127.0.0.1:7300,127.0.0.1:7301,127.0.0.1:7302      # replica group 2

for i in 0 1 2; do
  ./bin/raftkv-server --role shardctrler --id $i --peers $C &
  ./bin/raftkv-server --role shardkv --gid 1 --id $i --peers $A --ctrler $C &
  ./bin/raftkv-server --role shardkv --gid 2 --id $i --peers $B --ctrler $C &
done

export RAFTKV_CTRLER=$C
./bin/raftkv-cli ctl join 1=$A            # group 1 owns all 16 shards
./bin/raftkv-cli skv put color blue
./bin/raftkv-cli ctl join 2=$B            # half the shards migrate to group 2, live
./bin/raftkv-cli skv get color            # still blue
./bin/raftkv-cli ctl query
```

### Docker

```sh
docker compose up --build        # 3-node KV cluster on localhost:7000-7002
```

## Testing

```sh
make test         # full suite, ~3 minutes
make test-short   # skips the slowest chaos tests
make race         # full suite under the race detector (needs a C toolchain)
make cover
go run ./cmd/raftkv-demo all
```

Highlights of what is covered (≈145 tests): leader election and re-election, split votes, log replication under drops/delays/reordering, persistence across crashes, the Raft paper's Figure 8 scenario, snapshots and `InstallSnapshot` catch-up, pre-vote (with a control run proving the behaviour changes without it), RPC-count efficiency, exactly-once under retries, linearizability under chaos, shard rebalancing properties, live shard migration with concurrent clients, and end-to-end tests over real HTTP including full-cluster restart from disk.

## Limitations and future work

This is a teaching/portfolio implementation. Known gaps, deliberately left out of scope:

- Raft state is rewritten in full on every persist (no write-ahead log); fine for tests, not for throughput.
- `InstallSnapshot` sends the snapshot in a single RPC (no chunking).
- Reads go through the log (simple and linearizable, but slower than `ReadIndex` / leader leases).
- Cluster membership is fixed at start (no joint-consensus reconfiguration).
- Client session tables grow without bound (no expiry).
- The REST endpoints carry no client session, so a retried `PATCH` can apply twice; use the CLI/clerk for exactly-once.
- A group removed from the shard configuration must stay up until its shards finish handing off; removing *all* groups discards data.
- The shard controller's `Query` goes through its log and clients poll it (~100 ms) rather than receiving pushes.
- No authentication or TLS.

Ideas: WAL + batched persistence, ReadIndex/lease reads, chunked snapshots, membership changes, session expiry, Prometheus metrics, a Jepsen-style external test harness.

## Make it yours

The module path is a placeholder. Rename it before publishing:

```sh
# PowerShell
Get-ChildItem -Recurse -Include *.go,go.mod | ForEach-Object {
  (Get-Content $_ -Raw) -replace 'github.com/your-username/raftkv','github.com/YOU/raftkv' | Set-Content $_ -NoNewline
}
# bash
grep -rl 'your-username/raftkv' . | xargs sed -i 's#your-username/raftkv#YOU/raftkv#g'
```

Also put your name in `LICENSE`.

## References

- Ongaro & Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (the Raft paper)
- Ongaro, *Consensus: Bridging Theory and Practice* (PhD thesis) — pre-vote, snapshots, membership
- Wing & Gong, *Testing and Verifying Concurrent Objects* — the linearizability checking algorithm

## License

MIT
