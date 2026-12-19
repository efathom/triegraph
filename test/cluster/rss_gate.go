//go:build gate

package clustertest

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
)

// processRSS reads this process's resident size from ps, which works on
// macOS, where there is no /proc, and on Linux alike. ps reports KiB.
func processRSS() (uint64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return 0, err
	}
	kib, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	return kib << 10, err
}
