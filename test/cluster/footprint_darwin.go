//go:build gate && darwin && cgo

package clustertest

/*
#include <libproc.h>
#include <sys/resource.h>
#include <unistd.h>

static unsigned long long phys_footprint(void) {
	struct rusage_info_v2 ri;
	if (proc_pid_rusage(getpid(), RUSAGE_INFO_V2, (rusage_info_t *)&ri) != 0) {
		return 0;
	}
	return ri.ri_phys_footprint;
}
*/
import "C"

import "errors"

// physFootprint is the process's physical footprint, as macOS accounts it
// for memory pressure: its dirty memory, compressed or swapped pages
// included, and not the clean file pages of its memory-mapped files. ps's
// RSS is the wrong measure under pressure the other way round: it leaves
// out compressed pages, so a process whose memory is being compressed
// looks to shrink while it grows.
func physFootprint() (uint64, error) {
	n := uint64(C.phys_footprint())
	if n == 0 {
		return 0, errors.New("proc_pid_rusage failed")
	}
	return n, nil
}
