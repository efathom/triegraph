# Task 5 chaos failure: TestNemesisCypherBankLosesNothing (seed 1797213310702416000)

Status: ROOT CAUSE FOUND (loop 2, run 5). It is not in the copy path, it predates this branch, and it is out of scope. Not fixed.

## Evidence from the failing run (task5-chaos.log)
- Node 6's partition 1 stopped at applied 11848, against 28419 on nodes 1-5.
- Node 6 never applied the split at 79.5 s, which created partition 9; it has no partition 9.
- Node 6 still hosts partitions 2, 3 and 6. They are merged away elsewhere, and their merges into 1 were never applied on node 6.
- Node 6 was killed at 49.5 s and restarted at 51.0 s. It was healed long before StopAll, and still had not caught up.
- The daemon logs were deleted with t.TempDir, so they cannot be checked.

## Harness feature (committed)
- `keepLogsOnFailure` is wired into Start, StartDaemons, StartWithWorkload and StartPDFor.
- When the test fails and `CHAOS_ARTIFACTS` is set, it copies each daemon's log to `$CHAOS_ARTIFACTS/<test>/{node,pd}-<id>.log` and prints the path.
- `CHAOS_KEEP_LOGS=always` keeps the logs from a passing run too.
- The first version was wired into Start and StartPD only. This test uses StartDaemons, so the 5 replays in loop 1 would have kept no storage-node logs had they failed. Fixed before loop 2.

## Replays
- Loop 1: 5 of 5 passed, without storage-node logs.
- 2 more runs with logs always kept: both passed.
- In a passing run, no node logs any copy activity: no build, no transfer, no install, no STOPPED. Node 6 restarts and catches up from the log.
- Loop 2 is running now: up to 10 runs, keeping storage-node logs on failure (`/tmp/chaos-art/loop2.out`, artifacts in `/tmp/chaos-art/loop2-run<N>/`).

## Leading hypothesis (not verified)
- In `applyMerge`, the acceptor's apply loop waits up to `mergeDonorWait` (30 s) for its local copy of the donor to reach the seal. On timeout it returns a plain error, not a rejection.
- raftx treats an apply error that is not a rejection as fatal: the group logs "STOPPED and will not recover".
- A partition 1 STOPPED at the merge entry after 11848 fits everything observed. Node 6 would never apply the later merges, which is why it keeps 2, 3 and 6. It would never apply the 79.5 s split, which is why it has no partition 9.
- That would happen if node 6's local donor was slow to catch up after the restart at 51 s. If it needed a copy, Task 5's copy path is involved. If it was slow on the log alone, the cause is the existing donor-wait rule, which this branch did not change (merge.go is unchanged against main).
- This is unconfirmed. The next failing run's node-6.log will show whether "STOPPED ... apply index ... local copy of the donor did not reach its seal" appears, and whether a copy was built or refused for node 6.

## Reproduced: loop 2, run 5
Logs: `/tmp/chaos-art/loop2-run5/TestNemesisCypherBankLosesNothing/`. Signature: node 6's p1 stuck at 12381 against 26360 elsewhere, and node 6 still holding p2, p3 and p6.

### Chain in node-6.log (restart at 22:15:05)
1. At startup, node 6 retires the merged-away partitions 5, 7 and 8 (`retireDonor` → `n.raft.DropGroup`, which is a Badger `DropPrefix` on raftdb).
2. In the same second: `raftx: partition 2 STOPPED and will not recover: raftx: partition 2: persist applied index 15841: Writes are blocked, possibly due to DropAll or Close`.
   - Badger's DropPrefix blocks writes store-wide on raftdb.
   - Partition 2's `st.SetApplied` (group.go:1021) got `badger.ErrBlockedWrites`.
   - raftx treats that as fatal.
3. 22:15:06: `partition 6 STOPPED ... merge 2 into 6: the local copy of the donor did not reach its seal at 16295 within 30s (at 15803)`. Its donor, p2, was already stopped.
4. 22:15:15: `partition 3 STOPPED ... merge 6 into 3: ... did not reach its seal`. Its donor, p6, was stopped.
5. 22:15:18: `partition 1 STOPPED ... apply index 12382: merge 3 into 1: ... did not reach its seal`. Its donor, p3, was stopped. p1 rests at 12381.
- The merge seal-wait stop is a consequence of the first stop, not the cause.

### Same fault elsewhere
- node-2.log, 22:15:02: `partition 1 STOPPED ... persist applied index 7706: Writes are blocked`. This is during node 2's own retirement of partition 8 (22:15:02).
- Node 2 was killed and restarted later, which reopened the group. That is why only node 6 shows up in the final check.

### Copy path: not involved
- No node logs a copy build, a refusal (`ErrCopyNotYet` or disk), a transfer, an install, a "below the log" or "covered by no snapshot" error, or a group that started STOPPED with the gap error.
- Every STOPPED line is either "Writes are blocked" or the merge seal-wait chain that follows from it.

### Why this is out of scope
- `raftdb.DropGroup` dates from 2026-08-26 (d21fac8). raftx stopping on a failed `SetApplied` dates from 2026-08-25 (170281c). This branch changes neither, nor `retireDonor`.
- The data store already solved this exact class: `kv.retryWhileBlocked` / `MaxBlockedWriteWait` in kv/batch.go. Its comment describes "partition 2 STOPPED ... because an unrelated partition was being merged".
- raftdb never got the same retry: none of its writes (SetApplied, Append, hard state, GC) wait out ErrBlockedWrites.
- One branch effect is possible but unverified. Raft logs are now kept longer (1024 entries, plus the hold for lagging followers) instead of being compacted at each periodic snapshot. A larger raftdb could make DropGroup's write block last longer and the race more likely. It does not create the race.

### Suggested fix (for whoever owns it)
- In raftdb, retry `badger.ErrBlockedWrites` the way kv does, bounded by the same `MaxBlockedWriteWait`.
- Apply it to every write path, or at least to SetApplied, Append and the hard-state and conf-state writes.
- Test at the raftdb layer: run DropGroup on one group while another group's SetApplied and Append run in a loop; assert neither returns ErrBlockedWrites.
