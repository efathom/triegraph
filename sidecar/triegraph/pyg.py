"""PyG mini-batches from sample() (design 2026-11-30, M4-6c).

build_batch turns one sample() call's Hops into the Data a PyG model
consumes, in NeighborLoader's shape, so a stock GraphSAGE with
trim_to_layer runs unchanged:

- n_id: every vertex once -- the distinct seeds first, in request order,
  then each hop's new vertices in first-seen order. batch_size is the
  number of distinct seeds; num_sampled_nodes[k] counts the vertices new
  at hop k (index 0 = seeds), num_sampled_edges[k] hop k's edges.
- edge_index: messages flow from the sampled neighbour (Hop.dst) to the
  vertex it was sampled for (Hop.src), as local indices into n_id.
- x: one feature group's rows, a fresh tensor (hop tensors are read-only
  views over mapped files). A vertex with no row is a zero row, counted in
  missing_rows -- never dropped, which would break the hop structure.
- unrouted: the hops' unrouted counts summed; snapshot: the newest
  partition snapshot the hops were sampled at (snapshot_ts).

Needs the optional extra: pip install 'triegraph[pyg]'.
"""
import numpy as np
import torch
from torch_geometric.data import Data

from .blocks import vid_i64


def _first_seen(vids):
    """Distinct vids of a 1-D int64 array in first-occurrence order, and for
    each of them the position it first occurred at."""
    uniq, first = np.unique(vids, return_index=True)
    order = np.argsort(first, kind="stable")
    return uniq[order], first[order]


def _local(sorted_nid, nid_pos, vids):
    """Local indices of vids (all present) given n_id sorted and the
    position of each sorted entry in n_id."""
    return nid_pos[np.searchsorted(sorted_nid, vids)]


def _rows_from_views(hops, group):
    """(sorted vids, rows aligned) of every row the hops' feature views hold."""
    vids, rows = [], []
    for h in hops:
        fv = h.features.get(group)
        if fv is not None and len(fv.vids):
            vids.append(fv.vids.numpy())
            rows.append(fv.tensor)
    if not vids:
        return np.empty(0, dtype=np.int64), None
    v = np.concatenate(vids)
    r = torch.cat([t.to(torch.float32) for t in rows])
    uniq, first = np.unique(v, return_index=True)
    return uniq, r[torch.from_numpy(first)]


def fill_rows(n_id, x, have, hops, group, fetch):
    """Fill rows of x (len(n_id), dims) for every n_id position not in have
    (a bool mask), from the hops' views, then fetch. Returns the number of
    positions that found no row (left zero)."""
    need = np.flatnonzero(~have)
    if len(need) == 0:
        return 0
    want = n_id[need]
    vv, vr = _rows_from_views(hops, group)
    found = np.zeros(len(need), dtype=bool)
    if len(vv):
        pos = np.searchsorted(vv, want)
        pos_c = np.minimum(pos, len(vv) - 1)
        hit = vv[pos_c] == want
        x[torch.from_numpy(need[hit])] = vr[torch.from_numpy(pos_c[hit])]
        found |= hit
    rest = np.flatnonzero(~found)
    if len(rest) and fetch is not None:
        fv, fr = fetch(torch.from_numpy(want[rest]))[:2]
        fv = fv.numpy() if isinstance(fv, torch.Tensor) else np.asarray(fv, dtype=np.int64)
        if len(fv):
            order = np.argsort(fv)
            fv, fr = fv[order], fr[torch.from_numpy(order)].to(torch.float32)
            pos = np.searchsorted(fv, want[rest])
            pos_c = np.minimum(pos, len(fv) - 1)
            hit = fv[pos_c] == want[rest]
            x[torch.from_numpy(need[rest[hit]])] = fr[torch.from_numpy(pos_c[hit])]
            found[rest[hit]] = True
    return int((~found).sum())


def structure(hops, seeds):
    """The batch's topology without rows: (n_id, edge_index, batch_size,
    num_sampled_nodes, num_sampled_edges)."""
    seeds = np.asarray([vid_i64(s) for s in seeds], dtype=np.int64)
    segs = [seeds] + [h.dst.numpy() for h in hops]
    allv = np.concatenate(segs) if segs else seeds
    n_id, first = _first_seen(allv)
    bounds = np.cumsum([0] + [len(s) for s in segs])
    num_nodes = [int(((first >= bounds[k]) & (first < bounds[k + 1])).sum()) for k in range(len(segs))]
    order = np.argsort(n_id, kind="stable")
    sorted_nid = n_id[order]
    src = [_local(sorted_nid, order, h.dst.numpy()) for h in hops]
    dst = [_local(sorted_nid, order, h.src.numpy()) for h in hops]
    if hops:
        edge_index = torch.from_numpy(np.stack([np.concatenate(src), np.concatenate(dst)]).astype(np.int64))
    else:
        edge_index = torch.empty(2, 0, dtype=torch.int64)
    return n_id, edge_index, num_nodes[0], num_nodes, [len(h.dst) for h in hops]


def build_batch(hops, seeds, *, group, dims, fetch=None, labels=None, cache=None):
    """One sample() call's hops as a PyG Data. fetch(vids) -> (vids, rows[, origins])
    reads rows the hops' views do not hold (the last hop's new vertices
    have none); labels maps vid -> class and sets y for the seeds.

    With a FeatureCache, rows it holds come from it -- only once its
    watermark has reached the sample's snapshot (see FeatureCache.lookup);
    the rest are read as without it. cache_hits counts the rows it served."""
    n_id, edge_index, batch_size, num_nodes, num_edges = structure(hops, seeds)
    x = torch.zeros(len(n_id), dims, dtype=torch.float32)
    have = np.zeros(len(n_id), dtype=bool)
    snapshot = max((ts for h in hops for ts in h.snapshots.values()), default=0)
    watermark = 0
    if cache is not None and len(n_id):
        rows, hit, watermark = cache.lookup(torch.from_numpy(n_id), at_least=snapshot, with_watermark=True)
        if hit.any():
            x[hit] = rows[hit.to(rows.device)].to("cpu", torch.float32)
        have = hit.numpy()
    missing = fill_rows(n_id, x, have, hops, group, fetch)
    # cache_mask/cache_watermark: which rows the cache served, and the
    # position they are as of -- what a coherence check needs.
    return _data(hops, n_id, x, edge_index, batch_size, num_nodes, num_edges, missing, labels,
                 cache_hits=int(have.sum()), cache_mask=torch.from_numpy(have.copy()),
                 cache_watermark=watermark)


def _data(hops, n_id, x, edge_index, batch_size, num_nodes, num_edges, missing, labels, **extra):
    d = Data(x=x, edge_index=edge_index, n_id=torch.from_numpy(n_id), batch_size=batch_size,
             num_sampled_nodes=num_nodes, num_sampled_edges=num_edges, missing_rows=missing,
             unrouted=sum(h.unrouted for h in hops),
             snapshot_ts=max((ts for h in hops for ts in h.snapshots.values()), default=0), **extra)
    if labels is not None:
        d.y = torch.tensor([labels.get(int(v), -1) for v in n_id[:batch_size]], dtype=torch.int64)
    return d


class Batches:
    """One epoch of batches over seeds: batch i samples
    seeds[i*batch_size:(i+1)*batch_size] with RNG seed rng_seed + i, so two
    runs with the same arguments draw the same batches."""

    def __init__(self, client, seeds, fanout, *, batch_size, group, dims, rng_seed,
                 labels=None, etypes=(), cache=None):
        self.client, self.seeds, self.fanout = client, list(seeds), list(fanout)
        self.batch_size, self.group, self.dims = batch_size, group, dims
        self.rng_seed, self.labels, self.etypes, self.cache = rng_seed, labels, etypes, cache

    def __len__(self):
        return (len(self.seeds) + self.batch_size - 1) // self.batch_size

    def _fetch(self, vids):
        v, r, _ = self.client.features(self.group, vids)
        return v, r

    def __iter__(self):
        for i in range(len(self)):
            seeds = self.seeds[i * self.batch_size:(i + 1) * self.batch_size]
            hops = self.client.sample_all(seeds, self.fanout, groups=[self.group],
                                          etypes=self.etypes, seed=self.rng_seed + i)
            yield build_batch(hops, seeds, group=self.group, dims=self.dims,
                              fetch=self._fetch, labels=self.labels, cache=self.cache)
