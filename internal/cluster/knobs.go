package cluster

// applyTestKnobs sets the test-only knobs of a configuration (the fields
// with no JSON name) in a build made for the chaos harness, which runs
// nodes as separate processes and cannot set them any other way. In every
// other build it does nothing. See knobs_chaos.go.
var applyTestKnobs = func(*Config) {}
