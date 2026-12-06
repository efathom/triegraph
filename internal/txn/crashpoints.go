//go:build crashpoints

package txn

import (
	"log"
	"os"
)

// A crashpoints build stops a coordinator at one commit stage, so a test
// harness can SIGKILL it exactly there. Never in a release binary: the tag
// is only ever passed by test/bolt's process gate.
//
//	TRIEGRAPH_CRASHPOINT          the stage (StageBeforePrimary or StageAfterPrimary)
//	TRIEGRAPH_CRASHPOINT_ARM      a file whose existence arms the point
//	TRIEGRAPH_CRASHPOINT_REACHED  a file written when the point is reached
//
// Only a transaction writing two or more partitions stops: the point is a
// cross-partition commit cut in half. Once reached, the commit blocks
// forever and the process waits for its SIGKILL.
func init() {
	stage := os.Getenv("TRIEGRAPH_CRASHPOINT")
	arm := os.Getenv("TRIEGRAPH_CRASHPOINT_ARM")
	reached := os.Getenv("TRIEGRAPH_CRASHPOINT_REACHED")
	if stage == "" || arm == "" || reached == "" {
		return
	}
	commitStage = func(at string, partitions int) {
		if at != stage || partitions < 2 {
			return
		}
		if _, err := os.Stat(arm); err != nil {
			return
		}
		log.Printf("txn: crashpoint %s reached (%d partitions); waiting to be killed", at, partitions)
		if err := os.WriteFile(reached, []byte(at), 0o644); err != nil {
			log.Printf("txn: crashpoint: %v", err)
		}
		select {}
	}
}
