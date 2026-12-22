# Triegraph

A distributed graph database in Go that handles transactions, analytics and GNN serving in one system (HTAP). It runs three workloads on a single copy of the graph:

1. **openCypher queries and writes**, served over the Bolt protocol, so the official Neo4j drivers work unchanged.
2. **Graph analytics**, such as PageRank, personalized PageRank, connected components and BFS, run in place over fresh data.
3. **GNN serving**: fast neighbour sampling and feature reads for PyTorch / PyG trainers, through a zero-copy Python sidecar.

The name comes from the per-partition sorted trie indexes, modelled on *The Ring* (Arroyuelo et al., SIGMOD 2021). The same index serves both worst-case-optimal Cypher joins and GNN neighbour sampling.

> **Status: under active development, not yet production-ready.** The core engine, distribution, transactions, analytics and GNN serving are built and tested. Each milestone has a recorded gate under [`docs/`](docs/), and every change runs a chaos suite that checks no committed write is lost. Backup/PITR, the security work (mTLS, RBAC, audit log) and dynamic GNN features are still to come.

## Features

- **openCypher over Bolt 4.0–4.4:**
  - `MATCH`, `OPTIONAL MATCH`, `MERGE`, `CREATE`, `SET`, `REMOVE`, `DELETE`, `DETACH DELETE`, aggregation, `ORDER BY`, `LIMIT`, `EXPLAIN`;
  - explicit and auto-commit transactions.
- **Worst-case-optimal joins.** Cyclic patterns, such as triangles, are planned as leapfrog trie joins (`LTJBind` in `EXPLAIN`). A cost model orders the variables, rarest first.
- **Snapshot isolation across partitions.** A Percolator-style two-phase commit uses timestamps from the placement driver; the first committer wins. Conflicts come back as transient errors that the drivers retry.
- **Multi-Raft replication.** Each partition is its own Raft group (etcd raft) over Badger.
- **Placement driver (PD).** PD is a Raft-replicated directory and timestamp oracle. It splits, merges and moves partitions as they grow and shrink.
- **Self-healing:**
  - a dead or replaced node's replicas are rebuilt on other nodes, including on new nodes that know only PD's address;
  - replicas are rebalanced by data size.

  See [Repair and rebalance](docs/repair-and-rebalance.md).
- **Partition copies of any size.** A lagging or new replica receives a streamed, resumable, checksummed copy rather than a replay of the log. See [Snapshots](docs/snapshots.md).
- **Analytics replicas.** Learner replicas serve analytics without slowing the voters that serve transactions.
- **Analytics procedures** are called from Cypher: `triegraph.pagerank.global`, `triegraph.wcc` and `triegraph.bfs`, plus FORA personalized PageRank.
- **GNN serving.** Neighbour sampling and feature reads are served over gRPC. A Python sidecar (`sidecar/`) builds PyG mini-batches from shared-memory arenas, with a cache that stays consistent as the graph changes.
- **Off-heap graph data.** Hot data lives in pointer-free arenas, which keeps garbage-collection pauses low (27× lower median GC cycle in the [baseline](docs/m0-gc-baseline.md)).

## Quick start

You need **Go 1.26+**.

### A single node

```bash
go build -o triegraphd ./cmd/triegraphd
./triegraphd --data ./data --bolt 127.0.0.1:7687
```

Leave out `--data` to run in memory. Then connect any Bolt client, for example `cypher-shell -a bolt://127.0.0.1:7687` (Bolt does not check credentials yet, so any username and password work), and run:

```cypher
CREATE (a:Person {name: 'Ada'})-[:KNOWS]->(b:Person {name: 'Alan'});

MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name;

CALL triegraph.pagerank.global({}) YIELD vid, score RETURN vid, score;
CALL triegraph.wcc({}) YIELD vid, component RETURN vid, component;
```

Procedures take an options map: pass `{}` for the defaults.

Or from Go, with the official driver:

```go
d, _ := neo4j.NewDriverWithContext("bolt://127.0.0.1:7687", neo4j.NoAuth())
res, _ := neo4j.ExecuteQuery(ctx, d,
	"MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name",
	nil, neo4j.EagerResultTransformer)
```

### A local cluster: one PD and three storage nodes

`pd.json`:

```json
{"node_id": 1, "addr": "127.0.0.1:2379", "peers": {"1": "127.0.0.1:2379"}, "raft_dir": "./pd1"}
```

`node1.json` (`node2.json` and `node3.json` are the same, except for `node_id`, `addr` and the directories):

```json
{
  "node_id": 1,
  "addr": "127.0.0.1:20161",
  "peers": {"1": "127.0.0.1:20161", "2": "127.0.0.1:20162", "3": "127.0.0.1:20163"},
  "partitions": {"1": {"voters": [1, 2, 3]}},
  "raft_dir": "./n1/raft",
  "data_dir": "./n1/data",
  "managed_store": true
}
```

```bash
./triegraphd --role=pd --pd-config pd.json --http 127.0.0.1:8090 &
for i in 1 2 3; do
  ./triegraphd --role=storage --cluster-config node$i.json --pd 127.0.0.1:2379 \
    --bolt 127.0.0.1:768$i --http 127.0.0.1:809$i &
done
```

Every storage node serves Bolt for the whole cluster: a row written through `:7681` can be read through `:7683`.

In production, run three or five PD replicas (list them all in `--pd`). The [repair and rebalance guide](docs/repair-and-rebalance.md) covers:
- adding and replacing nodes;
- what happens when a node dies;
- every PD and store setting.

Each node serves `/metrics`, `/livez` and (with `--pprof`) `/debug/pprof/` on its `--http` address. That address binds to loopback by default, because it has no authentication. Bolt and the cluster ports have none yet either: keep them on a trusted network.

## Documentation

| Doc | What it covers |
|---|---|
| [Repair and rebalance](docs/repair-and-rebalance.md) | Adding, replacing and retiring nodes; automatic repair; rebalancing; settings; upgrade notes |
| [Snapshots](docs/snapshots.md) | How a replica that is behind, or new, gets a full copy of a partition |
| [Snapshot-consistent reads](docs/snapshot-reads.md) | How Cypher reads see one consistent snapshot |
| [Snapshot gate](docs/snapshot-gate.md) | Measured copy speed and memory at 1 GiB and 4 GiB |
| [M1-6 SNB baseline](docs/m1-6-snb-baseline.md) | Interactive query latency baseline |
| [M3 exit gate](docs/m3-exit-gate.md) | Analytics engine gate |
| [M4 exit gate](docs/m4-exit-gate.md), [M4-6c](docs/m4-6c-gate.md), [sidecar zero-copy](docs/m4-sidecar-zero-copy.md) | GNN sampling throughput, zero-copy proof, PyG batches |
| [M5-1 gate](docs/m5-1-gate.md) | Cypher writes and real Bolt transactions |
| [GC baseline](docs/m0-gc-baseline.md) | Off-heap arenas versus the Go heap |
| [ADR 0001](docs/adr/0001-kv-backend-abstraction.md) | The storage-engine boundary (Badger today) |

## Building and testing

```bash
make build        # go build ./...
make test         # unit and cluster tests
make race         # the same under the race detector
make lint         # golangci-lint (v2.13.1)
make ci           # everything CI runs: fmt-check, vet, lint, test, race, sidecar tests, Badger patch test, codegen drift
make chaos        # the nemesis suite: kills, pauses, partitions and node replacement under a bank workload (~8 min)
```

`make ci` takes about 50 minutes on a GitHub runner, most of it the cluster tests under `-race`. The Python sidecar's tests need [`uv`](https://docs.astral.sh/uv/), and are skipped without it.

## Repository layout

```text
cmd/
├── triegraphd/      # the server: --role=pd | storage
└── bench/           # triegraph-bench: LDBC SNB, OGB load, sampling, stampede
internal/
├── cypher/ plan/ exec/ index/   # parser, planner, operators, trie indexes and LTJ
├── bolt/ server/                # Bolt protocol, query engine
├── kv/ raftdb/ raftx/ snapfile/ # storage, Raft log, Raft groups, partition copies
├── cluster/ pd/ rpc/ txn/       # a node, placement driver, transport, 2PC
├── analytics/ procs/ pie/       # FORA PPR, Cypher procedures, the PIE runtime for PageRank, WCC and BFS
└── sampling/ features/ arena/   # GNN sampling, features, off-heap arenas
sidecar/             # Python trainer attachment (PyG)
test/                # acceptance, cluster and chaos suites
third_party/badger/  # Badger v4.9.6 with a local fix (see its PATCHES.md)
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Please report security issues privately, as described in [SECURITY.md](SECURITY.md).

## License

[Apache 2.0](LICENSE)
