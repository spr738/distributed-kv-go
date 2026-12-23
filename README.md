# Distributed Key-Value Database

A Go key-value service with a static consistent-hashing ring, replicated records, quorum reads and writes, and a persistent WAL per node. The service uses only the Go standard library.

## Start three nodes

```bash
docker compose up --build
```

Nodes are available on ports 8091, 8092 and 8093. Each has its own persistent volume. From another terminal, send a JSON PUT to `http://localhost:8091/v1/keys/example` with body `{"value":"hello"}`. GET the same key through port 8092. DELETE writes a tombstone.

For a single local node without Docker

```bash
go run . -data data/node.wal
```

## Design

- Each peer gets 128 virtual positions on a SHA-256 consistent-hashing ring.
- The next distinct peers own each key. The default replication factor is three, capped to the configured peer count.
- A coordinator reads a majority, assigns a logical version and writes to the replicas. A majority must acknowledge the write.
- Version ties use a unique writer identifier. Reads return the newest observed version and repair reachable stale replicas.
- Every node periodically pulls peer snapshots and keeps records for its assigned ranges. A restarted node replays its checksummed WAL and catches up from peers.
- Deletions are persisted as tombstones. An incomplete WAL tail is truncated during recovery.

## Try a node failure

With the Compose cluster running, write a key, stop one node with `docker compose stop n3`, and write again through n1 or n2. Start n3 with `docker compose start n3`. Periodic synchronization will bring it up to date. Stopping two nodes prevents quorum operations.

## Tests and benchmarks

```bash
go test -v ./...
go test -run '^$' -bench BenchmarkQuorum -benchtime=20x -benchmem
```

Tests start three local HTTP nodes and cover ring placement, quorum loss, recovery and tombstones. Benchmarks measure end-to-end quorum operations across three local HTTP servers with synchronous WAL writes.

## Scope

The topology is static. This prototype uses last-write-wins conflict resolution and does not provide linearizable transactions. Concurrent writes can supersede one another. A failed write may have reached a subset of replicas. Full snapshots and unbounded WALs are intended for small demonstrations. The HTTP service is intended for a local development environment.
