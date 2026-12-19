# Task 6 chaos failure: a replica holds one row more than its peers

## The failure

`TestNemesisCypherBankLosesNothing` at 7967abc (task6-chaos2.log) failed with
"partition 6: DIVERGENCE at applied index 3344 — node 1 has 491 rows, node 2
has 492". Seeded replays (seed 1797306832487919000) failed the same way two
more times, on partition 1:

- t6-run3: node 5 had one row more. The row was a vertex property row,
  `00000001 03 ..4b 0003`, at one version with no tombstone. Every other
  node had no version of it.
- t7-run2, with data directories kept: node 2 had one row more. The row was
  a transaction lock, `00000001 0d 00000001 03 ..79 0003`, at one version,
  v...35548416 (17:22:54.864).
  - Nodes 3 to 6 held the same lock and a tombstone 5 ms newer
    (v...36859137): the transaction's resolve.
  - Node 1 had already compacted both away.
  - Node 2 held the lock alone, in an L6 table.

Node 2 had installed copy 1-2696-3 at 17:23:35, in 11 batches. Three other
copies (p6, p2 and p4) were installed alongside it in the same second, and
each one dropped its own prefix.

## Root cause

When an older version of a key was written in a later commit than the
key's newer tombstone, it came back after compaction. Once the tombstone
was below the discard point, compaction could carry it to the bottom level
and drop it there, alone (`hasOverlap` only looks below). The older version
was still above it, in L0 or a memtable, and so it became the key's value
again.

Two writers wrote newest first:

- **A streamed copy.** The scan gives each key's versions newest first, and
  the install writes each batch as its own commit. Other installs'
  `DropPrefix` calls run between those commits, and each one flushes and
  compacts the tree from the bottom up. When a key's versions straddled a
  batch boundary, its tombstone reached the bottom before the versions
  below it had been written. Keys with long histories (lock keys) straddle
  boundaries often.
- **`kv.Store.ApplyVersionedOps`.** Its WriteBatch commits in pieces, and
  background compaction can run between the pieces. This one is on main
  too, where it is used by split and merge moves and the old one-shot
  install. The branch's batched installs, which chaos now sends in every
  run, made the bug reachable.

## Reproduction (failing first)

- `internal/cluster`, `TestADeletedRowStaysDeletedWhenItsVersionsLandInSeveralWrites`:
  - every version is a batch of its own;
  - the install hook drops another partition between batches;
  - the discard point is past every version.
  - Before the fix, two deleted rows were visible again.
- `internal/kv`, `TestAVersionedWriteInPiecesLeavesDeletedKeysDeleted`:
  - one large versioned write, with each key's tombstone listed first.
  - Before the fix, 6 deleted keys were visible again.

## Fix (18eeef1)

- `ApplyVersionedOps` writes in ascending version order (a stable sort).
- `writeCopy` emits each key's versions oldest first, so batches go from
  oldest to newest across boundaries too.

## Harness

- 1c9436e: `CHAOS_KEEP_DATA=1` keeps each node's data directory along with
  its log.
- 217a955: a divergence report lists keys whose current value differs
  before keys that differ only in history. Without this, the first 20 keys
  listed were per-node GC noise.

## Replays after the fix

All 5 runs of `TestNemesisCypherBankLosesNothing` at 217a955 passed, with
CHAOS_ARTIFACTS and CHAOS_KEEP_DATA set (/tmp/chaos-art/t8-run1..5):

- runs 1-3 used seed 1797306832487919000;
- run 4 was unseeded (seed 1797385294917544000);
- run 5 was unseeded (seed 1797385161868800000).

Before the fix, the same seed failed 2 times in 5 runs (t6-run3 and
t7-run2).
