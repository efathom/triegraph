//go:build !race

package testkit

// raceEnabled reports whether the binary was built with -race.
const raceEnabled = false
