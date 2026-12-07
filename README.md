# Helios

A distributed, transactional key-value store in Go. Five nodes replicate every write with Raft, each
node stores data in a log-structured merge tree written from scratch (memtable, write-ahead log with
group-commit fsync, SSTables with bloom filters, compaction and MVCC), and clients talk to the
cluster over gRPC with leader redirects and exactly-once retries. Linearizability is checked with
[Porcupine](https://github.com/anishathalye/porcupine) while nodes are killed and partitioned.

| Area | Built here | Library |
| --- | --- | --- |
| Storage engine | LSM tree, WAL, group commit, SSTables, bloom filters, compaction, MVCC GC, manifest | – |
| Replication | state machine, request deduplication, snapshots, linearizable read path | Raft consensus: [`hashicorp/raft`](https://github.com/hashicorp/raft), log store: [`hashicorp/raft-wal`](https://github.com/hashicorp/raft-wal) |
| API | gRPC service, multi-key transactions, leader redirects, Go client SDK, CLI | gRPC, protobuf |
| Verification | randomized model tests, in-process chaos cluster, Docker chaos and failover tools | Porcupine |
| Operations | Prometheus metrics, pprof, Docker Compose cluster | Prometheus client |

## Run it

```sh
cd deploy
docker compose up -d --wait
docker compose run --rm bench heliosctl status
docker compose run --rm bench heliosctl put greeting hello
docker compose run --rm bench heliosctl cas greeting hello world
docker compose run --rm bench heliosctl get greeting
```

Prometheus is on http://localhost:9090 (try `helios_raft_leader` or
`histogram_quantile(0.99, sum by (le, method) (rate(helios_request_duration_seconds_bucket[1m])))`).
If your network intercepts TLS, put its CA certificate in `deploy/certs/` before building.

```sh
go test -race ./...                       # unit, model, cluster and Porcupine tests
go run ./cmd/heliosbench engine           # storage engine vs bbolt
docker compose -f deploy/docker-compose.yml run --rm bench heliosbench failover -out /results/failover.json
docker compose -f deploy/docker-compose.yml run --rm bench heliosbench load -clients 10000 -rate 0.2 -out /results/load-10k.json
```

## How it works

```
 client SDK ──gRPC──► any node ──(not leader: redirect with leader address)──► leader
                                                                                 │
             Put / Delete / Txn ─► Raft log (raft-wal, fsync) ─► majority ─► commit
                                                                                 │
             every node applies committed entries in order ─► FSM ─► LSM engine
             Get / Range (linearizable) ─► leader confirms leadership with a quorum ─► LSM read
```

**Storage engine** (`internal/lsm`). Writes go to a write-ahead log and then a lock-free skiplist
memtable. One goroutine owns the log: writers queue their batches, and each round it writes every
queued batch, issues a single fsync and wakes them all, so concurrent writers share fsyncs. A full
memtable becomes immutable, a background goroutine flushes it to an SSTable (sorted entries, a sparse
index every 16 entries and a bloom filter), and when four tables pile up they are merged into the
bottom level. Every key carries a version, so a read at version V sees exactly the writes at or
below V; compaction drops versions that are older than a configurable watermark and no longer
visible. A manifest, replaced atomically with fsync and rename, records which files are live; on
start the engine replays the WAL segments the manifest lists and stops at the first torn record.

**Replication** (`internal/fsm`, `internal/server`). Writes become Raft log entries. When an entry
commits, every node applies it with the entry's index as the MVCC version, so revisions are global
and monotonic. The applied index, the data and the deduplication table go into the same atomic
batch, so after a crash a node skips exactly the entries it already applied. The engine's own log is
not fsynced on this path because the Raft log is the durable record; the state machine syncs it
before every snapshot so that Raft never truncates entries the engine might have lost.

**Reads** are linearizable by default: a node answers only if it is the leader, has applied
everything from previous terms (a barrier when it wins an election) and a quorum confirms it is
still the leader at read time. A partitioned old leader therefore cannot serve stale data. Reads can
opt into `serializable` (local, possibly stale) or read at an older revision.

**Transactions** are etcd-style: compare values, modification revisions or absence, then run the
success or failure branch, all in one log entry. **Exactly-once retries**: every write carries a
client ID and sequence number; the state machine remembers the last sequence and result per client,
returns the cached result for a duplicate and rejects anything older. The SDK serializes writes per
client, follows leader redirects and retries with full-jitter exponential backoff.

## Results

All numbers below are copied from the JSON files in [`bench/results/`](bench/results). Everything
ran on one laptop: an Apple M1 Pro (8 cores, 16 GB). The cluster runs inside Docker Desktop's Linux VM
(8 vCPUs, 7.8 GB), where all five nodes and the load generator share the same CPUs and the same
virtual disk.

### Storage engine vs a B-tree

`heliosbench engine`: concurrent writers do durable single-key puts (acknowledged only after fsync)
of random 16-byte keys and 100-byte values into an empty store, 10 s per run, 3 runs, median shown.
The B-tree baseline is [bbolt](https://github.com/etcd-io/bbolt), the B+tree used by etcd, both as
one transaction per write and with its `Batch` API, which also coalesces concurrent writers.

Linux (Docker VM, [`engine-linux.json`](bench/results/engine-linux.json)):

| Writers | Helios LSM | bbolt `Batch` | bbolt per-transaction | Helios vs best bbolt |
| --- | --- | --- | --- | --- |
| 16 | 15,066 writes/s | 955 | 3,159 | 4.8× |
| 64 | **51,841 writes/s** | 3,645 | 3,297 | **14.2×** |
| 256 | 123,254 writes/s | 11,531 | 3,272 | 10.7× |

macOS (native, [`engine-macos.json`](bench/results/engine-macos.json)):

| Writers | Helios LSM | bbolt `Batch` | bbolt per-transaction | Helios vs best bbolt |
| --- | --- | --- | --- | --- |
| 16 | 1,809 writes/s | 722 | 111 | 2.5× |
| 64 | 7,049 writes/s | 2,572 | 110 | 2.7× |
| 256 | 29,517 writes/s | 8,991 | 110 | 3.3× |

Read these two tables together. On macOS, Go's `fsync` is `F_FULLFSYNC`, a real flush to the SSD
that takes several milliseconds, so throughput is roughly writers ÷ fsync time and the honest
advantage over bbolt is about 3×. Inside Docker Desktop's VM an fsync is far cheaper and may not
reach the physical disk, which is why the Linux numbers are 7–17× higher; they show the engine's CPU
path, not a durability guarantee on this laptop. bbolt's `Batch` is slower than one transaction per
write at 16 writers because it waits up to 10 ms for a batch to fill.

### Leader failover

`heliosbench failover` ([`failover.json`](bench/results/failover.json)): 20 rounds of SIGKILLing
the current leader of a 5-node cluster while one client writes continuously, then restarting it and
waiting for it to catch up. Raft heartbeat, election and leader-lease timeouts are 200 ms.

| Metric | p50 | max |
| --- | --- | --- |
| Kill → a surviving node reports a new leader | 233 ms | 391 ms |
| Kill → first acknowledged write | 277 ms | **405 ms** |

20,863 writes were acknowledged across the 20 kills; after every killed node restarted, all of them
were read back: **0 lost**.

### Load

`heliosbench load`: each client has its own gRPC connection and issues one operation at a fixed
rate (half writes, half linearizable reads) over 100,000 keys. The whole history is checked with
Porcupine.

| Run | Clients (connections) | Throughput | Failed | Write p50 / p99 | Read p50 / p99 | Porcupine |
| --- | --- | --- | --- | --- | --- | --- |
| [`load-1k.json`](bench/results/load-1k.json), 2 min | 1,000 × 5 ops/s | 4,978 ops/s | 0 | 6.6 / 148 ms | 7.3 / 262 ms | linearizable, 597,340 ops |
| [`load-10k.json`](bench/results/load-10k.json), 2 min | **10,000** × 0.2 ops/s | 1,917 ops/s | **0** | 4.1 / 260 ms | 2.1 / 427 ms | linearizable, 230,023 ops |

All 10,000 clients connect in 2.3 s. Medians are a few milliseconds but p99 is in the hundreds of
milliseconds, while the chaos run below at a lower rate has a p99 of 31–43 ms, so the tail grows with
load. A profile of the leader at these rates showed it was not CPU-bound; the most likely cause is
the shared virtual disk described under Limits. Three changes made 10,000 connections work at all.
gRPC's DNS
resolver became `passthrough`, because Docker's embedded DNS drops lookups under thousands of
concurrent dials. Per-connection buffers were shrunk and flow-control windows fixed, because gRPC-Go
allocates 64 KB per connection by default and pings every new connection to estimate bandwidth. And
the Raft log store moved from `raft-boltdb` to `raft-wal`.

### Chaos

`heliosbench load -chaos` ([`load-1k-chaos.json`](bench/results/load-1k-chaos.json)): 1,000
clients at 2 ops/s each for 3 minutes. Every 20 s the tool SIGKILLs the leader, disconnects the
leader from the Docker network, or SIGKILLs a follower, holds that for 5 s and restores it. Six
events ran (two of each). An operation counts as disrupted if it started between 1 s before an event
and 5 s after it ended.

| Window | Operations | p50 | p99 | max |
| --- | --- | --- | --- | --- |
| Steady, writes | 110,730 | 3.3 ms | 30.7 ms | 166 ms |
| Steady, reads | 110,541 | 1.5 ms | 43.1 ms | 271 ms |
| Disrupted, all operations | 135,500 | 2.7 ms | 1,013 ms | 2,255 ms |

**0 of 356,771 operations failed** (each had 5 s to succeed, retries included), and Porcupine found
the whole history linearizable.

Where it breaks: the same chaos with **10,000** clients
([`load-10k-chaos.json`](bench/results/load-10k-chaos.json)) collapses after the first leader kill.
All 10,000 connections to the dead leader break at once, the load generator reconnects them while
sharing the VM's 8 vCPUs and memory with the five nodes, heartbeats on the surviving leader slip
past the 200 ms lease, and leadership keeps moving for minutes. 160,208 operations timed out and some
measured latencies exceed 100 s, which only happens when the load generator itself is starved. The
history was still linearizable: the cluster lost availability, not correctness. Separating the load
generator from the nodes, or giving the cluster more than one shared VM, is the next step.

### Linearizability checks

`go test ./test` runs a 5-node in-process cluster for 20 s while ten clients read and write five
hot keys. Meanwhile a chaos loop keeps killing the leader, cutting the leader and one follower off
from the rest, or isolating a random node, with a new event 300 ms after the previous one ends. Half
of the reads go straight to a random node instead of through the SDK, so a node that answers without
being the confirmed leader is caught. Porcupine checks the history after
the run. To make sure the check can fail, the read path's leadership check was removed temporarily:
Porcupine reported the history as non-linearizable in both runs.

## Limits

- One Raft group holds all data; there is no sharding, so throughput is bounded by one leader.
- Compaction merges all level-0 tables with the whole bottom level into one file. That is simple and
  fine at these sizes but its cost grows with the data set; a leveled layout would bound it.
- Session entries for deduplication are never expired.
- Cluster membership is static (the five nodes in the Compose file).
- Latency tails here come largely from five nodes sharing one virtual disk: with `hashicorp/raft`
  the leader writes each log batch from its main loop, so a commit waits for the leader's fsync and
  then a follower's, and reads queue behind the same loop.

## Layout

```
internal/lsm      storage engine and its randomized model tests
internal/fsm      replicated state machine, transactions, deduplication, snapshots
internal/server   node wiring: Raft, gRPC service, read path, metrics
internal/history  Porcupine history recorder and key-value model
client            Go SDK
cmd/helios        node binary
cmd/heliosctl     CLI
cmd/heliosbench   engine, failover and load benchmarks
test              in-process cluster tests, including the Porcupine chaos test
deploy            Dockerfile, Compose cluster, Prometheus config
proto             gRPC API
```

## License

MIT
