package cluster

// applyTestKnobs sets the test-only knobs of a configuration (the fields
// with no JSON name) in a build made for the chaos harness, which runs
// nodes as separate processes and cannot set them any other way. In every
// other build it does nothing. See knobs_chaos.go.
var applyTestKnobs = func(*Config) {}

// peerAddrOverride, in a build made for the chaos harness, gives the
// address to dial a peer at ahead of PD's directory: the harness puts a
// proxy between every pair of nodes, a node that joined later included,
// which one address per store in PD cannot express. In every other build it
// has nothing to say. See knobs_chaos.go.
var peerAddrOverride = func(uint64) (string, bool) { return "", false }
