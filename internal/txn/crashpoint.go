package txn

// Commit stages a test can stop a coordinator at. See crashpoints.go,
// which exists only in a binary built with the crashpoints tag.
const (
	// StageBeforePrimary is reached once every partition is prewritten and
	// the commit timestamp taken, before the primary's commit is sent:
	// a coordinator lost here leaves an undecided transaction.
	StageBeforePrimary = "before-primary"
	// StageAfterPrimary is reached once the primary's commit has applied,
	// before any secondary's is sent: a coordinator lost here leaves a
	// decided transaction whose secondaries are still locked.
	StageAfterPrimary = "after-primary"
)

// commitStage, when set, is called as DirectTxn.Commit reaches each stage,
// with the number of partitions the transaction writes. It is nil in every
// build but one tagged crashpoints, which the M5-1 driver gate uses to stop
// a coordinator at an exact point and SIGKILL it there.
var commitStage func(stage string, partitions int)
