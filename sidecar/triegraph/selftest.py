"""The zero-copy proof, run by the Go integration test against a real
node (design 2026-09-14 §8). Three assertions:

1. correctness: every vertex's feature row equals the vector the node
   holds, which the Go test wrote -- a truth the Python side did not make;
2. no copy: every non-copied FeatureView's data pointer lies inside the
   mapped group file;
3. no accumulation: after a warm-up, resident memory does not grow with
   the number of rounds beyond a few rounds' worth of edge bytes.

Exit status is the verdict; the numbers go to stdout for the Go test to
echo and the baseline doc to record.
"""
import argparse
import sys

import numpy as np
import psutil
import torch

from .client import Client


def expected_row(vid, dims):
    """The vector the Go test writes for vid: [vid, vid/2, vid/4, ...]."""
    return [float(vid) / (2 ** d) for d in range(dims)]


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--addr", required=True)
    p.add_argument("--features-dir", required=True)
    p.add_argument("--seeds", type=int, default=64)
    p.add_argument("--rounds", type=int, default=200)
    p.add_argument("--group", default="emb")
    p.add_argument("--dims", type=int, default=4)
    p.add_argument("--fanout", default="4,2")
    p.add_argument("--etype", type=int, default=3, help="edge type id to sample")
    p.add_argument("--no-check-rows", action="store_true",
                   help="skip assertion 1 (the store's rows are not v/2^d); keep 2 and 3")
    a = p.parse_args(argv)
    fanout = [int(k) for k in a.fanout.split(",")]
    c = Client(a.addr, features_dir=a.features_dir)
    seeds = list(range(1, a.seeds + 1))

    views_checked = 0
    edge_bytes = 0

    def one_round(check):
        nonlocal views_checked, edge_bytes
        for hop in c.sample(seeds, fanout, groups=[a.group], etypes=[a.etype], seed=1):
            edge_bytes += hop.src.numel() * (8 + 8 + 8 + 2 + 1)
            fv = hop.features[a.group]
            if check:
                if fv.copied:
                    raise SystemExit(f"hop {hop.hop}: features were copied, not viewed")
                g = c._group(next(iter(fv.partitions)), a.group, next(iter(fv.partitions.values())))
                if g is None or not g.contains(fv.tensor.data_ptr()):
                    raise SystemExit(f"hop {hop.hop}: tensor at {fv.tensor.data_ptr():#x} is outside the mapping")
                views_checked += 1
                if a.no_check_rows:
                    continue
                rows = fv.tensor.numpy()
                for i, vid in enumerate(fv.vids.tolist()):
                    if not np.allclose(rows[i], expected_row(vid, a.dims)):
                        raise SystemExit(f"vid {vid}: row {rows[i].tolist()} != {expected_row(vid, a.dims)}")

    proc = psutil.Process()
    for _ in range(20):
        one_round(check=True)
    edge_bytes = 0
    before = proc.memory_info().rss
    for _ in range(a.rounds):
        one_round(check=False)
    after = proc.memory_info().rss
    per_round = edge_bytes / max(a.rounds, 1)
    growth = after - before
    print(f"rounds={a.rounds} rss_growth_bytes={growth} edge_bytes_per_round={per_round:.0f} views_checked={views_checked}")
    if growth > 4 * per_round + (2 << 20):
        # 2 MiB of slack for the allocator's and torch's own arenas;
        # measured noise is a few pages.
        print(f"resident memory grew by {growth} bytes over {a.rounds} rounds", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
