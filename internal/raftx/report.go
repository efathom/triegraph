package raftx

import "go.etcd.io/raft/v3"

// Reporter is how a transport tells a group that a message did not reach
// its peer. etcd raft needs to hear it: a leader that sent a snapshot keeps
// the follower in StateSnapshot, sending it nothing, until the snapshot is
// reported -- so a snapshot the transport dropped, unreported, leaves the
// follower behind forever. (A delivered one is reported from the
// follower's acknowledgement; see reportAppliedSnapshot.)
type Reporter interface {
	// ReportUnreachable: a message to `to` could not be sent.
	ReportUnreachable(to uint64)
	// ReportSnapshotFailure: a snapshot to `to` could not be sent; raft
	// probes the follower again and sends another.
	ReportSnapshotFailure(to uint64)
}

// ReportingTransport is a Transport that reports failed sends. StartGroup
// hands it the group before the group sends anything.
type ReportingTransport interface {
	Transport
	SetReporter(Reporter)
}

// peerReport is one transport report, queued for the loop.
type peerReport struct {
	to   uint64
	snap bool // a snapshot failure; otherwise unreachable
}

// ReportUnreachable implements Reporter. It never blocks: a transport may
// call it from the group's own loop goroutine (Send runs there), so the
// report is queued and the loop applies it on its next pass.
func (g *Group) ReportUnreachable(to uint64) { g.queueReport(peerReport{to: to}) }

// ReportSnapshotFailure implements Reporter; non-blocking, like
// ReportUnreachable.
func (g *Group) ReportSnapshotFailure(to uint64) { g.queueReport(peerReport{to: to, snap: true}) }

// queueReport appends to an unbounded list rather than a bounded channel:
// a dropped report is exactly the lost signal this exists to prevent.
func (g *Group) queueReport(r peerReport) {
	g.reportMu.Lock()
	g.reports = append(g.reports, r)
	g.reportMu.Unlock()
	select {
	case g.reportc <- struct{}{}:
	default: // a wake-up is already pending; it will see this report
	}
}

// applyReports hands the queued reports to raft. Loop goroutine only.
func (g *Group) applyReports() {
	g.reportMu.Lock()
	rs := g.reports
	g.reports = nil
	g.reportMu.Unlock()
	for _, r := range rs {
		if r.snap {
			g.rn.ReportSnapshot(r.to, raft.SnapshotFailure)
		} else {
			g.rn.ReportUnreachable(r.to)
		}
	}
}
