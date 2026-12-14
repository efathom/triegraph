package raftx

import "go.etcd.io/raft/v3"

// Reporter is how a transport tells a group what became of its messages to
// a peer. etcd raft needs to hear it: a leader that sent a snapshot keeps
// the follower in StateSnapshot, sending it nothing, until the snapshot is
// reported -- so a snapshot dropped or lost unreported leaves the follower
// behind forever. A transport reports every snapshot either sent or failed;
// the follower's acknowledgement reports it again (reportAppliedSnapshot),
// which is harmless and covers a transport that does not report.
type Reporter interface {
	// ReportUnreachable: a message to `to` could not be sent.
	ReportUnreachable(to uint64)
	// ReportSnapshotFailure: a snapshot to `to` could not be sent; raft
	// probes the follower again and sends another.
	ReportSnapshotFailure(to uint64)
	// ReportSnapshotFinish: a snapshot to `to` left this node (the write
	// returned). That is etcd rafthttp's model: raft probes the follower
	// rather than waiting on it, so a snapshot lost after this point (the
	// peer died mid-transfer, the receiver refused it) is recovered from
	// too -- the follower rejects the probe, and is sent a fresh snapshot.
	ReportSnapshotFinish(to uint64)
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
	kind reportKind
}

type reportKind int

const (
	reportUnreachable reportKind = iota
	reportSnapFailure
	reportSnapFinish
)

// ReportUnreachable implements Reporter. It never blocks: a transport may
// call it from the group's own loop goroutine (Send runs there), so the
// report is queued and the loop applies it on its next pass.
func (g *Group) ReportUnreachable(to uint64) {
	g.queueReport(peerReport{to: to, kind: reportUnreachable})
}

// ReportSnapshotFailure implements Reporter; non-blocking, like
// ReportUnreachable.
func (g *Group) ReportSnapshotFailure(to uint64) {
	g.queueReport(peerReport{to: to, kind: reportSnapFailure})
}

// ReportSnapshotFinish implements Reporter; non-blocking, like
// ReportUnreachable.
func (g *Group) ReportSnapshotFinish(to uint64) {
	g.queueReport(peerReport{to: to, kind: reportSnapFinish})
}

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
		switch r.kind {
		case reportSnapFailure:
			g.copyReported(r.to)
			g.rn.ReportSnapshot(r.to, raft.SnapshotFailure)
		case reportSnapFinish:
			g.copyReported(r.to)
			g.rn.ReportSnapshot(r.to, raft.SnapshotFinish)
		default:
			g.rn.ReportUnreachable(r.to)
		}
	}
}
