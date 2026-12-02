"""The M4-6c correctness gate (design 2026-11-30), run against
`triegraph-bench train-host` serving ogbn-products.

    python -m triegraph.gate6c --addr HOST:PORT --labels RAW/node-label.csv.gz \\
        --check batches,transparency,accuracy
    python -m triegraph.gate6c --addr HOST:PORT --labels ... --emit-hot hot.txt
    python -m triegraph.gate6c --addr HOST:PORT --labels ... --check coherence \\
        --churn-log churn.log

Each check prints `check <name>: PASS|FAIL <detail>`; exit 0 only if all
pass. Correctness only: nothing here measures or claims speed.

- batches: the PyG batch equals the raw hops (edge set) and a fresh
  Client.features read (every row; a vertex with no row is zero).
- transparency: training through the cache equals training without it,
  step for step (bit-identical on CPU; within --atol elsewhere).
- coherence: with the host churning rows of the cache's hot set (from
  --emit-hot), every churned row the trainer is served equals the latest
  logged write at or before the position it was served at -- the sample's
  snapshot for a miss, the cache's watermark for a hit -- or the loaded row
  when there is none. A subscription from before the host's rings forces a
  resync on the way. The host must churn with a fresh seed (its default).
- accuracy: GraphSAGE trained on a fixed-seed 80/10/10 split reaches
  --min-accuracy on the validation set.
"""
import argparse
import gzip
import hashlib
import random
import sys
import time
from bisect import bisect_right

import numpy as np
import torch

from . import Client
from .cache import CacheFollower, FeatureCache, count_pass
from .pyg import Batches, build_batch

GROUP = "emb"


def row_hash(t):
    """sha256 of a row as little-endian float32: what train-host logs."""
    return hashlib.sha256(t.detach().cpu().numpy().astype("<f4").tobytes()).hexdigest()


def read_labels(path):
    """vid -> class from OGB's node-label.csv.gz (line i is ogb id i; vid = id + 1)."""
    out = {}
    with gzip.open(path, "rt") as f:
        for i, line in enumerate(f):
            line = line.strip()
            if line and line != "nan":
                out[i + 1] = int(float(line))
    return out


def read_churn_log(path):
    out = []
    with open(path) as f:
        for line in f:
            p = line.split()
            if len(p) == 3:
                out.append((int(p[0]), int(p[1]), p[2]))
    return out


def stale_rows(served, log):
    """served: (vid, position, hash) rows a trainer was given; log: (vid, ts,
    hash) writes. Returns (vid, position, hash, expected) for every row that
    is not the latest write at or before its position -- expected None when
    the row is a write from after its position. A vid with no write at or
    before the position must be the loaded row (any hash but its writes')."""
    by_vid = {}
    for vid, ts, h in sorted(log, key=lambda w: (w[0], w[1])):
        by_vid.setdefault(vid, ([], []))
        by_vid[vid][0].append(ts)
        by_vid[vid][1].append(h)
    bad = []
    for vid, pos, h in served:
        tss, hs = by_vid.get(vid, ([], []))
        i = bisect_right(tss, pos)
        if i > 0:
            if h != hs[i - 1]:
                bad.append((vid, pos, h, hs[i - 1]))
        elif h in hs:
            bad.append((vid, pos, h, None))
    return bad


def refresh_until_done(client, pid, *, budget=900.0, pause=2.0):
    """Refresh pid's snapshot, retrying while the server is still building:
    a build outlives the 30 s RPC cap, so a large partition's first
    refresh times out at least once before it lands. Returns snapshot_ts."""
    from .errors import Unavailable
    end = time.time() + budget
    while True:
        try:
            return client.refresh(pid).snapshot_ts
        except Unavailable:
            if time.time() > end:
                raise
            time.sleep(pause)


def _fetch(client, group=GROUP):
    def f(vids):
        v, r, _ = client.features(group, vids)
        return v, r
    return f


def check_batches(client, seeds, fanout, *, group=GROUP, dims, batches, batch_size, rng_seed):
    for i in range(batches):
        part = seeds[i * batch_size:(i + 1) * batch_size]
        hops = client.sample_all(part, fanout, groups=[group], seed=rng_seed + i)
        b = build_batch(hops, part, group=group, dims=dims, fetch=_fetch(client, group))
        nid = b.n_id.tolist()
        want = {(int(d), int(s)) for hp in hops for s, d in zip(hp.src.tolist(), hp.dst.tolist())}
        got = {(nid[a], nid[c]) for a, c in b.edge_index.t().tolist()}
        if want != got or len(b.edge_index[0]) != sum(len(hp.dst) for hp in hops):
            return False, f"batch {i}: edge set differs ({len(want ^ got)} edges)"
        v, r, _ = client.features(group, b.n_id)
        fresh = {int(x): r[j] for j, x in enumerate(v.tolist())}
        bad = [x for j, x in enumerate(nid)
               if not torch.equal(b.x[j], fresh[x] if x in fresh else torch.zeros(dims))]
        if bad:
            return False, f"batch {i}: rows differ for vids {bad[:10]}"
    return True, f"{batches} batches, edges and rows equal"


def train(client, seeds, fanout, *, dims, classes, labels, batch_size, rng_seed, steps, device,
          cache=None, epochs=1, lr=0.01, hidden=256):
    from torch_geometric.nn import GraphSAGE
    torch.manual_seed(0)
    model = GraphSAGE(dims, hidden, num_layers=len(fanout), out_channels=classes).to(device)
    opt = torch.optim.Adam(model.parameters(), lr=lr)
    losses, hits, n = [], 0, 0
    for epoch in range(epochs):
        for b in Batches(client, seeds, fanout, batch_size=batch_size, group=GROUP, dims=dims,
                         rng_seed=rng_seed + epoch * 1_000_003, labels=labels, cache=cache):
            if steps and n == steps:
                return model, losses, hits
            model.train()
            opt.zero_grad()
            out = model(b.x.to(device), b.edge_index.to(device), num_sampled_nodes_per_hop=b.num_sampled_nodes,
                        num_sampled_edges_per_hop=b.num_sampled_edges)[: b.batch_size]
            loss = torch.nn.functional.cross_entropy(out, b.y.to(device))
            loss.backward()
            opt.step()
            losses.append(loss.item())
            hits += b.cache_hits
            n += 1
    return model, losses, hits


def admitted_cache(client, seeds, fanout, *, dims, capacity, batch_size, rng_seed, device):
    snap = refresh_until_done(client, 1)
    counts = count_pass(client, seeds, fanout, batch_size=batch_size, rng_seed=rng_seed)
    cache = FeatureCache(capacity, dims, group=GROUP, device=device)
    cache.admit(counts, _fetch(client), at=snap)
    return cache


def check_transparency(client, seeds, fanout, *, dims, classes, labels, batch_size, rng_seed, steps,
                       device, capacity, atol):
    kw = dict(dims=dims, classes=classes, labels=labels, batch_size=batch_size, rng_seed=rng_seed,
              steps=steps, device=device)
    m1, l1, _ = train(client, seeds, fanout, **kw)
    cache = admitted_cache(client, seeds, fanout, dims=dims, capacity=capacity, batch_size=batch_size,
                           rng_seed=rng_seed, device=device)
    m2, l2, hits = train(client, seeds, fanout, cache=cache, **kw)
    if hits == 0:
        return False, "the cached run served no hits"
    p1, p2 = list(m1.parameters()), list(m2.parameters())
    if atol == 0:
        same = l1 == l2 and all(torch.equal(a, b) for a, b in zip(p1, p2))
    else:
        same = (np.allclose(l1, l2, atol=atol, rtol=0) and
                all(torch.allclose(a, b, atol=atol, rtol=0) for a, b in zip(p1, p2)))
    st = cache.stats()
    hit_rate = st["hits"] / max(1, st["hits"] + st["misses"])
    return same, f"{steps} steps, max |dloss| {max(abs(a - b) for a, b in zip(l1, l2)):.3g}, hit rate {hit_rate:.3f}"


def coherence_verdict(*, stale, resyncs, hits, emptied, evictions):
    """Pass only with no stale row, a resync that emptied the cache, cache
    hits among the rows checked, and live writes evicting cached rows
    during the run -- without hits only fresh reads were checked; without
    evictions no write reached the cache, and its coherence was not tested."""
    return not stale and resyncs > 0 and emptied and hits > 0 and evictions > 0


def check_coherence(client, seeds, fanout, *, dims, hot, churn_log, batch_size, rng_seed, steps, device,
                    capacity, refresh_every, settle=30.0):
    """Two phases. 1: admit, follow from ts 1 -- before the host's rings
    begin -- so the follower's first read is a resync, which empties the
    cache (one partition: its range is everything). 2: re-admit with the follower STOPPED and follow
    again from the new admission's snapshot -- a cache re-admitted while
    following would skip the changes between that snapshot and the
    follower's position -- then train, checking every churned-set row
    served, cache hits included, against the churn log."""
    cache = admitted_cache(client, seeds, fanout, dims=dims, capacity=capacity, batch_size=batch_size,
                           rng_seed=rng_seed, device=device)
    # From ts 1: older than the host's rings, which were born at its start
    # with their history marked lost, so the first read is a resync.
    follower = CacheFollower(client, cache, since_ts=1).start()
    end = time.time() + settle
    while cache.stats()["resyncs"] == 0 and time.time() < end:
        time.sleep(0.2)
    if not follower.stop():
        return False, "phase 1: the follower did not stop; re-admitting now would race it"
    st1 = cache.stats()
    resyncs, emptied, evicted_in_phase1 = st1["resyncs"], st1["size"] == 0, st1["evictions"]

    # Counted BEFORE the snapshot: the follower must start close behind it,
    # or the host's churn laps the ring again and phase 2 resyncs too.
    counts = count_pass(client, seeds, fanout, batch_size=batch_size, rng_seed=rng_seed)
    snap = refresh_until_done(client, 1)
    cache.admit(counts, _fetch(client), at=snap)
    follower = CacheFollower(client, cache, since_ts=snap).start()
    served, hits = [], 0
    hot = set(hot)
    try:
        for i, b in enumerate(Batches(client, seeds, fanout, batch_size=batch_size, group=GROUP, dims=dims,
                                      rng_seed=rng_seed, cache=cache)):
            if i == steps:
                break
            nid = b.n_id.tolist()
            mask = b.cache_mask.tolist()
            for j, v in enumerate(nid):
                if v in hot:
                    pos = b.cache_watermark if mask[j] else b.snapshot_ts
                    hits += mask[j]
                    served.append((v, pos, row_hash(b.x[j])))
            if refresh_every and (i + 1) % refresh_every == 0:
                refresh_until_done(client, 1)
        time.sleep(1.0)  # let the host log the writes the last batches could have seen
    finally:
        follower.stop()
    bad = stale_rows(served, read_churn_log(churn_log))
    st = cache.stats()
    detail = (f"{len(served)} churned-set rows checked ({hits} cache hits) over {steps} batches, "
              f"{len(bad)} stale; phase-1 resyncs {resyncs} (cache emptied: {emptied}), "
              f"phase-2 evictions by live writes {st['evictions'] - evicted_in_phase1}, "
              f"follower error {follower.error!r}")
    if bad:
        detail += f"; first: {bad[0]}"
    return coherence_verdict(stale=bad, resyncs=resyncs, hits=hits, emptied=emptied,
                             evictions=st["evictions"] - evicted_in_phase1), detail


def split(labels, seed=0):
    vids = sorted(labels)
    random.Random(seed).shuffle(vids)
    n = len(vids)
    return vids[: n * 8 // 10], vids[n * 8 // 10: n * 9 // 10]


@torch.no_grad()
def evaluate(model, client, seeds, fanout, *, dims, labels, batch_size, device):
    model.eval()
    right = total = 0
    for b in Batches(client, seeds, fanout, batch_size=batch_size, group=GROUP, dims=dims,
                     rng_seed=7_000_000, labels=labels):
        out = model(b.x.to(device), b.edge_index.to(device), num_sampled_nodes_per_hop=b.num_sampled_nodes,
                    num_sampled_edges_per_hop=b.num_sampled_edges)[: b.batch_size]
        right += int((out.argmax(1).cpu() == b.y).sum())
        total += b.batch_size
    return right / max(1, total)


def main(argv=None):
    ap = argparse.ArgumentParser(prog="python -m triegraph.gate6c")
    ap.add_argument("--addr", required=True)
    ap.add_argument("--labels", required=True)
    ap.add_argument("--check", default="batches,transparency,accuracy")
    ap.add_argument("--emit-hot", help="write the cache's admitted vids (one per line) and exit")
    ap.add_argument("--hot", help="the --emit-hot file the host churns (coherence)")
    ap.add_argument("--churn-log")
    ap.add_argument("--device", default="cpu")
    ap.add_argument("--fanout", default="15,10")
    ap.add_argument("--batch-size", type=int, default=1024)
    ap.add_argument("--steps", type=int, default=50)
    ap.add_argument("--epochs", type=int, default=1)
    ap.add_argument("--capacity", type=int, default=200_000)
    ap.add_argument("--count-batches", type=int, default=200, help="batches the admission pass samples")
    ap.add_argument("--refresh-every", type=int, default=20)
    ap.add_argument("--min-accuracy", type=float, default=0.80,
                    help="the floor docs/m4-6c-gate.md sets (measured 0.8574 and 0.8489 after 1 epoch)")
    ap.add_argument("--atol", type=float, default=None, help="0 = bit-identical (default on cpu)")
    a = ap.parse_args(argv)
    fanout = [int(k) for k in a.fanout.split(",")]
    labels = read_labels(a.labels)
    classes = max(labels.values()) + 1
    train_seeds, valid_seeds = split(labels)
    dims = 100
    atol = a.atol if a.atol is not None else (0.0 if a.device == "cpu" else 1e-5)
    admit_seeds = train_seeds[: a.count_batches * a.batch_size]
    ok = True
    with Client(a.addr, deadline=600) as c:
        refresh_until_done(c, 1)
        if a.emit_hot:
            cache = admitted_cache(c, admit_seeds, fanout, dims=dims, capacity=a.capacity,
                                   batch_size=a.batch_size, rng_seed=11, device="cpu")
            with open(a.emit_hot, "w") as f:
                f.writelines(f"{v}\n" for v in cache.vids())
            print(f"emitted {len(cache.vids())} hot vids")
            return 0
        for name in a.check.split(","):
            t0 = time.time()
            if name == "batches":
                passed, detail = check_batches(c, train_seeds, fanout, dims=dims, batches=20,
                                               batch_size=a.batch_size, rng_seed=1)
            elif name == "transparency":
                passed, detail = check_transparency(c, admit_seeds, fanout, dims=dims, classes=classes,
                                                    labels=labels, batch_size=a.batch_size, rng_seed=11,
                                                    steps=a.steps, device=a.device, capacity=a.capacity,
                                                    atol=atol)
            elif name == "coherence":
                with open(a.hot) as f:
                    hot = [int(x) for x in f]
                passed, detail = check_coherence(c, admit_seeds, fanout, dims=dims, hot=hot,
                                                 churn_log=a.churn_log, batch_size=a.batch_size, rng_seed=11,
                                                 steps=a.steps, device=a.device, capacity=a.capacity,
                                                 refresh_every=a.refresh_every)
            elif name == "accuracy":
                model, losses, _ = train(c, train_seeds, fanout, dims=dims, classes=classes, labels=labels,
                                         batch_size=a.batch_size, rng_seed=3, steps=0, device=a.device,
                                         epochs=a.epochs)
                acc = evaluate(model, c, valid_seeds, fanout, dims=dims, labels=labels,
                               batch_size=a.batch_size, device=a.device)
                passed = acc >= a.min_accuracy
                detail = (f"valid accuracy {acc:.4f} (floor {a.min_accuracy}) after {a.epochs} epoch(s), "
                          f"final loss {losses[-1]:.4f}")
            else:
                passed, detail = False, f"unknown check {name!r}"
            ok &= passed
            print(f"check {name}: {'PASS' if passed else 'FAIL'} {detail} ({time.time() - t0:.0f}s)", flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
