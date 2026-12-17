//go:build gate && !(darwin && cgo)

package clustertest

// physFootprint falls back to ps's resident size where macOS's footprint
// is not to be had. On Linux that is what a node's memory is judged by.
func physFootprint() (uint64, error) { return processRSS() }
