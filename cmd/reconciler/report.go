package main

import (
	"fmt"
	"io"
	"strconv"
	"strings"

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

// sampleSize is how many ids are listed for each class.
const sampleSize = 10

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

var reported = []reconcile.Class{
	reconcile.Missing, reconcile.Tombstoned, reconcile.Stale, reconcile.Orphan,
	reconcile.ForeignID, reconcile.VersionAhead,
}

var advice = map[reconcile.Class]string{
	reconcile.ForeignID:    "not written by this pipeline; delete these documents by hand",
	reconcile.VersionAhead: "no change can overwrite these documents; rebuild the index",
}

// printReport describes a completed run.
func printReport(out io.Writer, r reconcile.Report, repair bool) {
	fmt.Fprintf(out, "checked: rows=%d documents=%d\n", r.Rows, r.Documents)
	printFindings(out, "found", r.Found)
	if repair {
		fmt.Fprintf(out, "repaired: %d\n", r.Repaired)
		printFindings(out, "unrepaired", r.Remaining)
	}
	fmt.Fprintf(out, "unsettled: %d\n", len(r.Unsettled))
	if len(r.Unsettled) > 0 {
		ids := make([]string, len(r.Unsettled[:min(sampleSize, len(r.Unsettled))]))
		for i := range ids {
			ids[i] = strconv.FormatInt(r.Unsettled[i], 10)
		}
		fmt.Fprintf(out, "  %s\n", sample(ids, len(r.Unsettled)))
	}
	switch exitCode(r, nil) {
	case exitInSync:
		fmt.Fprintln(out, "result: in sync")
	case exitDifferences:
		fmt.Fprintln(out, "result: differences remain")
	default:
		fmt.Fprintln(out, "result: could not determine, unsettled rows kept changing; run again")
	}
}

func printFindings(out io.Writer, title string, findings []reconcile.Finding) {
	counts := map[reconcile.Class]int{}
	samples := map[reconcile.Class][]string{}
	for _, f := range findings {
		counts[f.Class]++
		if len(samples[f.Class]) == sampleSize {
			continue
		}
		id := f.ID
		if f.Class == reconcile.ForeignID {
			id = strconv.Quote(id)
		}
		if len(f.Fields) > 0 {
			id += " (" + strings.Join(f.Fields, " ") + ")"
		}
		samples[f.Class] = append(samples[f.Class], id)
	}
	fmt.Fprintf(out, "%s:", title)
	for _, class := range reported {
		fmt.Fprintf(out, " %s=%d", class, counts[class])
	}
	fmt.Fprintln(out)
	for _, class := range reported {
		if counts[class] == 0 {
			continue
		}
		fmt.Fprintf(out, "  %s: %s\n", class, sample(samples[class], counts[class]))
		if advice[class] != "" {
			fmt.Fprintf(out, "    %s\n", advice[class])
		}
	}
}

func sample(ids []string, total int) string {
	s := strings.Join(ids, ", ")
	if more := total - len(ids); more > 0 {
		s += fmt.Sprintf(" and %d more", more)
	}
	return s
}
