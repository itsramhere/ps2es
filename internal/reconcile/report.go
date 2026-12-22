package reconcile

import (
	"fmt"
	"io"
	"strconv"
	"strings"
)

// sampleSize is how many ids are listed for each class.
const sampleSize = 10

var reported = []Class{
	Missing, Tombstoned, Stale, Orphan,
	ForeignID, VersionAhead,
}

var advice = map[Class]string{
	ForeignID:    "not written by this pipeline; delete these documents by hand",
	VersionAhead: "no change can overwrite these documents; rebuild the index",
}

// Print describes a completed run, which was asked to repair or not.
func (r Report) Print(out io.Writer, repair bool) {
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
}

func printFindings(out io.Writer, title string, findings []Finding) {
	counts := map[Class]int{}
	samples := map[Class][]string{}
	for _, f := range findings {
		counts[f.Class]++
		if len(samples[f.Class]) == sampleSize {
			continue
		}
		id := f.ID
		if f.Class == ForeignID {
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
