package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"triegraph/internal/cluster"
	"triegraph/internal/exec"
	"triegraph/internal/kv"
	"triegraph/internal/rpc"
)

// A read routed by a PD directory is only as right as the directory. PD
// learns a split or merge from a partition leader's heartbeat, after the
// replicas have applied it, and every node serves a cached copy for a
// while after that (DirectoryTTL, and up to MaxDirectoryAge while a
// background refresh runs). A read by a directory from before a split asks
// the parent, which no longer holds the moved vertices, and never the
// child, which the directory does not list: the answer is short and
// nothing fails. These helpers compare a partition's own range record with
// the directory's range for it, so such a read is refused as transient,
// with the cached directory invalidated, instead of answered.

// matchRange judges one partition's range record (v, found) against the
// range the directory gives it. A partition with no record is not judged:
// it was born after the read's timestamp, or never given a range.
func matchRange(pid uint32, v []byte, found bool, want kv.VIDRange) error {
	if !found {
		return nil
	}
	if len(v) < 16 {
		return fmt.Errorf("server: partition %d range record is %d bytes", pid, len(v))
	}
	held := kv.VIDRange{Lo: binary.BigEndian.Uint64(v[0:8]), Hi: binary.BigEndian.Uint64(v[8:16])}
	if held != want {
		return fmt.Errorf("%w: partition %d holds [%d,%d) at the read's timestamp, "+
			"its directory says [%d,%d): the directory is from another topology",
			exec.ErrTransient, pid, held.Lo, held.Hi, want.Lo, want.Hi)
	}
	return nil
}

// checkDirectory compares every partition the directory lists with its own
// range record: at readTS on a managed store (each local partition settled
// there first, a remote one by the node serving it), at latest on an
// unmanaged one (readTS zero). Distributed.Run's read sources route by the
// directory from many places; checking every partition before any of them
// runs is what lets them trust it. The partitions are asked in parallel,
// one row each.
//
// A mismatch invalidates the cached directory, so the client's retry
// fetches a fresh one from PD.
func (d *Distributed) checkDirectory(ctx context.Context, loc *pdLocator, dial peerDialer,
	gate *settler, readTS uint64) error {
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, l := range loc.Partitions() {
		wg.Add(1)
		go func(l exec.Location) {
			defer wg.Done()
			if err := d.checkPartition(ctx, l, loc, dial, gate, readTS); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(l)
	}
	wg.Wait()
	if len(errs) == 0 {
		return nil
	}
	for _, err := range errs {
		if errors.Is(err, exec.ErrTransient) {
			d.pc.InvalidateDirectory()
			return err
		}
	}
	return errs[0]
}

func (d *Distributed) checkPartition(ctx context.Context, l exec.Location, loc *pdLocator,
	dial peerDialer, gate *settler, readTS uint64) error {
	key := kv.PartitionRangeKey(l.PID)
	var (
		v     []byte
		found bool
	)
	if l.Local {
		if err := gate.once(ctx, l.PID); err != nil {
			return err
		}
		b, ok, err := d.cn.RowGet(readTS, l.PID, key)
		if errors.Is(err, cluster.ErrNotHosted) {
			// The directory names this node a voter it no longer is.
			return fmt.Errorf("%w: partition %d is not hosted here any more: %w",
				exec.ErrTransient, l.PID, err)
		}
		if err != nil {
			return err
		}
		v, found = b, ok
	} else {
		cl, err := dial.Expansion(l.Node)
		if err != nil {
			return err
		}
		resp, err := cl.ReadRows(ctx, &rpc.ReadRowsRequest{Pid: l.PID, ReadTs: readTS, Keys: [][]byte{key}})
		if err != nil {
			return remoteReadError(l.PID, l.Node, err)
		}
		for _, r := range resp.GetRows() {
			if bytes.Equal(r.GetKey(), key) {
				v, found = r.GetValue(), true
			}
		}
	}
	return matchRange(l.PID, v, found, loc.dir.Partitions[l.PID].Range)
}
