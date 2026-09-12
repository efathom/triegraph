# ADR 0001 — KV Backend Abstraction (Badger now, Pebble-swap feasible)

- **Status:** Accepted (M0-5, plan §3.3)
- **Date:** 2026-08-17
- **Relates to:** spec §4.2 (partition-local KV encoding), spec §4.5
  (compaction/rebuild), spec §7.1 (multi-Raft), spec §15 risk **R7**
  (storage-engine swap), plan §2.1 (deps), plan §4.1/§4.2 (verified `internal/kv`)

## Context

Every graph row in a partition is a byte string under the `internal/kv` key
codec (big-endian, partition-prefixed, tags 0x01/0x02 adjacency, 0x04 props,
0x05 labels, 0x06 stats, 0x07 replica dir — spec §4.2). The LTJ cursor
contract requires **lexicographic byte order == tuple order**, so the
storage engine is a *sorted* key-value store, not a hash table.

Three concerns shape the choice:

1. **SI reads at a timestamp.** Queries and analytics read at `ts` (spec
   §7.3). The engine must support reading the tree "as of" a commit
   timestamp.
2. **Durability split.** Raft provides the write-ahead durability (plan
   §5.6 M2-1); the KV is a *replicated log follower* store. The engine's own
   sync-on-commit is not needed (TiKV's raftdb/kvdb split — `internal/kv/store.go`
   runs `WithSyncWrites(false)`).
3. **Swap risk (spec R7).** Badger's LSM table-reuse / vlog behavior under
   heavy graph writes is an open risk; the fix must be an engine swap, not a
   rewrite.

## Decision

The frozen contract is the **exported method set of the concrete types
`internal/kv.Store` and `internal/kv.Txn`** (plus the pure key codec). A swap target
must implement this surface; interface-ification happens only at swap time
(no consumers depend on the concrete types today beyond this method set).

```go
// internal/kv — the frozen contract (implemented today as concrete types).
// Swap target = a type with this method set.
//   *Store:
Update(fn func(*Txn) error) error        // read-write txn (single-partition commit path)
ViewAt(ts uint64, fn func(*Txn) error) error // snapshot read at ts; 0 = latest
Close() error
RunValueLogGC() error                    // janitor (spec §4.5)
StreamTo(w io.Writer, since uint64) error // backup (spec §14.3)
MaxVersion() uint64
Janitor(stop <-chan struct{})
//   *Txn:
Get(key []byte) ([]byte, error)
Set(key, val []byte) error
Delete(key []byte) error
SetEdge(pid uint32, src uint64, etype uint16, dst, seq uint64, props []byte) error
VertexExists(pid uint32, vid uint64) (bool, error)          // M1-4 MERGE
NextVertexID(pid uint32) (uint64, error)                    // M1-4 MERGE (monotonic counter)
CreateVertex(pid uint32, vid uint64, labels []uint16) error // M1-4 MERGE (stub + label index)
FirstLabelVertex(pid uint32, labels []uint16) (uint64, bool, error) // M1-4 MERGE match
LabelVertices(pid uint32, label uint16) ([]uint64, error)   // ScanAll{ByLabel} primitive
```

Plus the pure key codec (`AdjOutKey`, `AdjInKey`, `AdjOutPrefix`,
`AdjOutSeekKey`, `ParseAdjKey`, `VertexStubKey`, `VertexPropKey`,
`LabelIndexKey`, `ReplicaDirKey`, `EncodeOrderableUint64/2`) — encoding is
backend-independent by construction.

**Non-goals:** no engine-specific tuning knobs leak into the interface; no
backup/restore coupling; no sync/durability flags (Raft owns durability).

## Why Badger (v4) for v1

- **MVCC at commit timestamp** → `NewTransactionAt(ts, false)` is exactly the
  SI read path (`ViewAt`); no extra version layer to build.
- Sorted LSM with prefix-compressed keys suits the prefix-seek cursor
  contract (`AdjOutPrefix` + seek).
- Embedded (single binary, no cgo) — complies with plan rule 3 (cgo stays
  out of the core).
- `ValueThreshold` 1 KiB (spec §4.2 default) keeps small props in-tree and
  large values in the vlog.
- FlatBuffers/badger are already-resolved deps (`go.mod`).

## Alternatives considered

| Option | Verdict |
|---|---|
| **Pebble** (CockroachDB) | Strong LSM compaction control and a natural Raft-follower store; rejected for v1 only because Badger is already integrated and Pebble adds a second engine to maintain now. **This is the designated R7 swap target** — the frozen interface makes it a drop-in. |
| bbolt | B+tree, no MVCC — versioning would have to live in the key space. Rejected. |
| RocksDB via cgo | Violates plan rule 3 (no cgo in core) and spec §5.3. Rejected. |
| In-house | Not justified for v1; the interface already isolates us. Rejected. |

## Consequences

**Positive:**
- LTJ + SI + analytics can build against one stable surface (M1–M3).
- Raftdb (M2-1) is a separate Badger instance under the raft.Storage contract,
  so the kvdb swap never touches consensus.
- Backup/PITR (M5) maps to `StreamTo` regardless of engine.

**Negative / watch:**
- Badger v4's table reuse can stall under high write churn (spec R7) — the
  mitigation is measured (NFR-8 write latency) and the escape hatch is the
  Pebble swap.
- Two engines to test if we ever migrate (mitigated: surface is small and
  already property-tested: key roundtrip, ordering, Badger cursor e2e, LTJ
  over Badger).

## Verification

`cd core && go test ./kv/...` — key roundtrip ×10k, lexicographic-ordering
property, orderable encodings, Badger cursor e2e, LTJ over Badger.

## Amendment (2026-09-12)

The frozen surface above no longer matches the disk: `Store`/`Txn` now
export ~60 methods (`UpdateAuto`, `UpdateAt`, `Simulate`/`SimulateReads`,
`ApplyOps`/`ApplyOpsAt`/`ApplyVersionedOps`, `DropPrefix`, `CheckReads`,
`NewReadTxn`, `SetDiscardBelow`/`DiscardBelow`, `ExtractRange`,
`DeleteRange`, `PartitionSize`, `ScanVersions`, the `SetEdgeOut`/`SetEdgeIn`
split, cursor constructors, counter/ext-id/scan helpers, `Janitor`'s new
`LastGCError`). The growth is all in three families — managed-mode entry
points, replication apply paths, and observability — not in engine-specific
tuning knobs, so the swap-risk reasoning still holds.

Two options, still open: (a) amend the frozen set to the current exports
(minus `Janitor`, which is lifecycle, not storage); (b) narrow the exports
back toward the frozen set. Until one is chosen, a Pebble swap must
implement the current disk surface, not the table above.