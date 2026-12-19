//go:build chaos

package chaos

import (
	"fmt"
	"os"
	"testing"
)

// TestMain runs the chaos tests, then checks across all of them that
// partition copies were exercised under faults (checkCopiesExercised).
func TestMain(m *testing.M) {
	code := m.Run()
	if err := checkCopiesExercised(); err != nil && code == 0 {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		code = 1
	}
	os.Exit(code)
}
