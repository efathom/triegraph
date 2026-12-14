# Task 5 chaos failure: TestNemesisCypherBankLosesNothing (seed 1797213310702416000)

Status: NOT REPRODUCED, and no root cause yet. No fix has been made.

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
