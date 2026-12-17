//go:build gate && !(darwin && cgo)

package clustertest

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// physFootprint falls back to ps's resident size where macOS's footprint
// is not to be had. On Linux that is what a node's memory is judged by.
func physFootprint() (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, err
	}
	kib, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	return kib << 10, err
}
