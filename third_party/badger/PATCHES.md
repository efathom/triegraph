# Local patches to Badger

This is github.com/dgraph-io/badger/v4 v4.9.6, unchanged except for the
patches below. triegraph uses it through a `replace` in go.mod. The docs,
images, contrib, integration and `badger` CLI directories were left out.

## 1. L0->L0 compaction keeps tombstones (levels.go, `subcompact`)

**Bug.** An L0->L0 compaction merges only some L0 tables. It leaves out
tables of twice the memtable size or more, tables made in the last 10
seconds, and tables already being compacted. To decide whether it may drop a
tombstone, it checks for older versions in L1 and below only. An older
version of the key in a left-out L0 table is missed, the tombstone is
dropped, and the deleted key can be read again.

Big L0 tables come from earlier L0->L0 compactions, whose output is one
table with no size limit, so the case arises whenever L0 backs up.

**Fix.** In an L0->L0 compaction, treat the key range as overlapping, so
tombstones are kept. Versions below a tombstone are still dropped. The
L0->Lbase compaction that follows takes the oldest L0 tables first and can
drop the tombstones there.

**Test.** `TestL0ToL0KeepsATombstoneOverASkippedOlderTable`
(l0l0_tombstone_test.go). It fails on unpatched v4.9.6: the deleted key is
read again after the compaction.

Reported upstream: dgraph-io/badger#2379 (fix PR dgraph-io/badger#2380).

## Updating Badger

Copy the new release over this directory (same exclusions), re-apply each
patch above, and run `make badger-patch-test`. Drop a patch, and this
directory if none remain, once upstream fixes the bug.
