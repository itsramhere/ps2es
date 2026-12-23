package bench

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	hundred := make([]int, 100)
	for i := range hundred {
		hundred[i] = i + 1
	}
	for _, tt := range []struct {
		values []int
		p      float64
		want   int
	}{
		{hundred, 50, 50},
		{hundred, 99, 99},
		{hundred, 100, 100},
		{hundred, 0, 1},
		{hundred[:10], 99, 10}, // too few for a p99: the largest
		{[]int{7, 9}, 50, 7},
		{[]int{7, 9, 11}, 50, 9},
		{[]int{7}, 99, 7},
	} {
		if got := Percentile(tt.values, tt.p); got != tt.want {
			t.Errorf("percentile %v of %d values is %d, want %d", tt.p, len(tt.values), got, tt.want)
		}
	}
}

func TestSpread(t *testing.T) {
	values := []float64{5, 1, 3}
	if m, low, high := Spread(values); m != 3 || low != 1 || high != 5 {
		t.Errorf("got %v, %v to %v", m, low, high)
	}
	if values[0] != 5 {
		t.Error("the order of the input changed")
	}
	if m, _, _ := Spread([]float64{4, 1, 2, 9}); m != 3 {
		t.Errorf("median of four is %v, want 3", m)
	}
}

func TestCompare(t *testing.T) {
	want := map[int64]Document{1: {Version: 10}, 2: {Version: 20, Deleted: true}}
	for name, tt := range map[string]struct {
		got     map[int64]Document
		problem string
	}{
		"same":        {map[int64]Document{1: {10, false}, 2: {20, true}}, ""},
		"missing":     {map[int64]Document{1: {10, false}}, "document 2 is missing"},
		"old version": {map[int64]Document{1: {9, false}, 2: {20, true}}, "document 1 is"},
		"not deleted": {map[int64]Document{1: {10, false}, 2: {20, false}}, "document 2 is"},
		"extra":       {map[int64]Document{1: {10, false}, 2: {20, true}, 3: {5, false}}, "document 3 should not exist"},
		"empty":       {nil, "2 of 2 documents are wrong"},
	} {
		err := Compare(want, tt.got)
		if (err == nil) != (tt.problem == "") || err != nil && !strings.Contains(err.Error(), tt.problem) {
			t.Errorf("%s: %v, want %q", name, err, tt.problem)
		}
	}
}

func at(ms int) time.Time { return time.UnixMilli(1_000_000 + int64(ms)) }

func TestMatch(t *testing.T) {
	const ms = time.Millisecond
	sightings := []Sighting{
		{ID: 2, Version: 5, SeqNo: 0, At: at(100)}, // before the change below
		{ID: 1, Version: 10, SeqNo: 1, At: at(100)},
		{ID: 1, Version: 30, SeqNo: 4, At: at(1100)},
		{ID: 2, Version: 25, SeqNo: 3, At: at(1100)},
	}
	checkpoints := []Checkpoint{{1, at(50)}, {3, at(300)}, {4, at(400)}}
	got, err := Match([]Change{
		{ID: 1, Version: 10, Committed: at(0), Sent: at(20)},
		{ID: 1, Version: 20, Committed: at(150), Sent: at(160)}, // replaced by 30 before any refresh
		{ID: 1, Version: 30, Committed: at(200), Sent: at(210)},
		{ID: 2, Version: 25, Committed: at(100), Sent: at(130)},
	}, sightings, checkpoints)
	if err != nil {
		t.Fatal(err)
	}
	want := []Delays{
		{Committed: at(0), Searchable: 100 * ms, Known: true, Sent: 20 * ms, Indexed: 50 * ms},
		{Committed: at(150), Searchable: 950 * ms},
		{Committed: at(200), Searchable: 900 * ms, Known: true, Sent: 10 * ms, Indexed: 200 * ms},
		{Committed: at(100), Searchable: 1000 * ms, Known: true, Sent: 30 * ms, Indexed: 200 * ms},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %+v\nwant %+v", got, want)
	}

	if _, err := Match([]Change{{ID: 1, Version: 31}}, sightings, checkpoints); err == nil {
		t.Error("a change that no search showed was not reported")
	}
	if _, err := Match([]Change{{ID: 1, Version: 30}}, sightings, checkpoints[:1]); err == nil {
		t.Error("a write that no checkpoint covers was not reported")
	}
}

func TestGrowth(t *testing.T) {
	var steady, behind []Delays
	for i := range 100 {
		// Not in the order of the commits, as they come from several partitions.
		n := (i * 37) % 100
		steady = append(steady, Delays{Committed: at(n), Searchable: time.Duration(500+n%10) * time.Millisecond})
		behind = append(behind, Delays{Committed: at(n), Searchable: time.Duration(n) * time.Second})
	}
	if got := Growth(steady); got.Abs() > 10*time.Millisecond {
		t.Errorf("steady: %s", got)
	}
	if got := Growth(behind); got != 75*time.Second {
		t.Errorf("behind: %s, want 75 s", got)
	}
	if got := Growth(steady[:3]); got != 0 {
		t.Errorf("three changes: %s", got)
	}
}
