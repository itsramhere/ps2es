package main

import (
	"fmt"
	"io"

	"elastic-proj/internal/reconcile"
)

// Exit codes. 1 is only used for differences, so that a script can tell them
// from a failure.
const (
	exitInSync       = 0
	exitDifferences  = 1
	exitUsage        = 2
	exitUndetermined = 3
)

func exitCode(r reconcile.Report, err error) int {
	switch {
	case err != nil:
		return exitUndetermined
	case len(r.Remaining) > 0:
		return exitDifferences
	case len(r.Unsettled) > 0:
		return exitUndetermined
	default:
		return exitInSync
	}
}

func printReport(out io.Writer, r reconcile.Report, repair bool) {
	r.Print(out, repair)
	switch exitCode(r, nil) {
	case exitInSync:
		fmt.Fprintln(out, "result: in sync")
	case exitDifferences:
		fmt.Fprintln(out, "result: differences remain")
	default:
		fmt.Fprintln(out, "result: could not determine, unsettled rows kept changing; run again")
	}
}
