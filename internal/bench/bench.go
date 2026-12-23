// Package bench holds the arithmetic of the benchmarks in test/, where a mistake
// would give a wrong number and not an error.
package bench

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"
)

// Percentile returns the smallest value that at least p percent of the values do
// not exceed. It never interpolates, so the result is one that was measured.
// values must be sorted and not empty.
func Percentile[T cmp.Ordered](values []T, p float64) T {
	rank := int(math.Ceil(p / 100 * float64(len(values))))
	return values[min(max(rank, 1), len(values))-1]
}

// Spread returns the median and the range of a few repeats.
func Spread(values []float64) (median, low, high float64) {
	sorted := slices.Sorted(slices.Values(values))
	n := len(sorted)
	return (sorted[(n-1)/2] + sorted[n/2]) / 2, sorted[0], sorted[n-1]
}

// Document is the state of one document that matters for correctness: the
// version says which change wrote it.
type Document struct {
	Version int64
	Deleted bool
}

// Compare returns an error unless got holds exactly the documents of want.
func Compare(want, got map[int64]Document) error {
	wrong, example := 0, ""
	note := func(format string, args ...any) {
		if wrong++; wrong == 1 {
			example = fmt.Sprintf(format, args...)
		}
	}
	for id, w := range want {
		if g, found := got[id]; !found {
			note("document %d is missing", id)
		} else if g != w {
			note("document %d is %+v, want %+v", id, g, w)
		}
	}
	for id := range got {
		if _, found := want[id]; !found {
			note("document %d should not exist", id)
		}
	}
	if wrong > 0 {
		return fmt.Errorf("%d of %d documents are wrong, for example: %s", wrong, len(want), example)
	}
	return nil
}

// Change is one committed change to a row.
type Change struct {
	ID, Version int64
	Committed   time.Time // in Postgres
	Sent        time.Time // to Kafka, by Debezium
}

// Sighting says that a search, answered at At, returned this version of a
// document. SeqNo is the position of that write in the index.
type Sighting struct {
	ID, Version, SeqNo int64
	At                 time.Time
}

// Checkpoint says that at At every write up to SeqNo was stored.
type Checkpoint struct {
	SeqNo int64
	At    time.Time
}

// Delays are measured from the commit in Postgres.
type Delays struct {
	Committed  time.Time
	Searchable time.Duration

	// Known is false if a newer version of the row replaced this one before any
	// search could show it. When that one was stored says nothing about this one.
	Known         bool
	Sent, Indexed time.Duration
}

// Match finds out when each change became searchable: when a search first showed
// it, or a newer version of its row. Sightings and checkpoints must be in the
// order of their times. A change that no search ever showed is an error, because
// leaving it out would hide the worst delay of all.
func Match(changes []Change, sightings []Sighting, checkpoints []Checkpoint) ([]Delays, error) {
	seen := map[int64][]Sighting{}
	for _, s := range sightings {
		seen[s.ID] = append(seen[s.ID], s)
	}
	delays := make([]Delays, 0, len(changes))
	for _, c := range changes {
		i := slices.IndexFunc(seen[c.ID], func(s Sighting) bool { return s.Version >= c.Version })
		if i < 0 {
			return nil, fmt.Errorf("no search showed version %d of document %d", c.Version, c.ID)
		}
		s := seen[c.ID][i]
		d := Delays{Committed: c.Committed, Searchable: s.At.Sub(c.Committed)}
		if s.Version == c.Version {
			at, _ := slices.BinarySearchFunc(checkpoints, s.SeqNo, func(p Checkpoint, seqNo int64) int { return cmp.Compare(p.SeqNo, seqNo) })
			if at == len(checkpoints) {
				return nil, fmt.Errorf("no checkpoint covers document %d", c.ID)
			}
			d.Known, d.Sent, d.Indexed = true, c.Sent.Sub(c.Committed), checkpoints[at].At.Sub(c.Committed)
		}
		delays = append(delays, d)
	}
	return delays, nil
}

// Growth is how much later the changes of the last quarter became searchable than
// those of the first quarter, by their medians. In a pipeline that keeps up it is
// close to zero. In one that does not, it grows with the length of the run, and
// percentiles then describe the run and not the pipeline.
func Growth(delays []Delays) time.Duration {
	inOrder := slices.SortedFunc(slices.Values(delays), func(a, b Delays) int { return a.Committed.Compare(b.Committed) })
	quarter := len(inOrder) / 4
	if quarter == 0 {
		return 0
	}
	median := func(part []Delays) time.Duration {
		waits := make([]time.Duration, len(part))
		for i, d := range part {
			waits[i] = d.Searchable
		}
		slices.Sort(waits)
		return Percentile(waits, 50)
	}
	return median(inOrder[len(inOrder)-quarter:]) - median(inOrder[:quarter])
}
