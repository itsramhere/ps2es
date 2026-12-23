package main

import (
	"context"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseMix(t *testing.T) {
	got, err := parseMix("insert=1, update=2,reinsert=4,details=3")
	if want := (mix{1, 2, 0, 4, 3}); err != nil || got != want {
		t.Fatalf("got %v, %v; want %v", got, err, want)
	}
	for _, bad := range []string{"", "insert", "upsert=1", "insert=-1", "insert=x", "insert=1,insert=2", "insert=1.5", "insert=2000000"} {
		if _, err := parseMix(bad); err == nil {
			t.Errorf("parseMix(%q) succeeded, want error", bad)
		}
	}
}

func TestPickFollowsWeights(t *testing.T) {
	m := mix{opInsert: 60, opUpdate: 30, opDelete: 0, opReinsert: 10}
	r := rand.New(rand.NewPCG(1, 2))
	const n = 100_000
	var counts [numOperations]int
	for range n {
		counts[m.pick(r)]++
	}
	for op, weight := range m {
		got := float64(counts[op]) / n
		want := float64(weight) / float64(m.total())
		if got < want-0.01 || got > want+0.01 || (weight == 0 && counts[op] != 0) {
			t.Errorf("%s: share %.3f, want %.3f", operation(op), got, want)
		}
	}
}

func TestParseConfig(t *testing.T) {
	c, err := parseConfig(nil, "postgres://default", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.dsn != "postgres://default" || c.workers != 4 || c.duration != 30*time.Second || c.mix != (mix{40, 40, 10, 10, 0}) {
		t.Errorf("unexpected defaults: %+v", c)
	}

	c, err = parseConfig([]string{"-dsn", "postgres://flag", "-rate", "0", "-duration", "0"}, "postgres://default", io.Discard)
	if err != nil || c.dsn != "postgres://flag" || c.rate != 0 || c.duration != 0 {
		t.Errorf("got %+v, %v", c, err)
	}

	for _, args := range [][]string{
		{"-rate", "-1"},
		{"-rate", "NaN"},
		{"-rate", "+Inf"},
		{"-duration", "-1s"},
		{"-workers", "0"},
		{"-workers", "91"},
		{"-description-size", "0"},
		{"-vocabulary", "-1"},
		{"-mix", "insert=0"},
		{"-mix", "nonsense"},
		{"stray"},
	} {
		if _, err := parseConfig(args, "postgres://default", io.Discard); err == nil {
			t.Errorf("parseConfig(%q) succeeded, want error", args)
		}
	}
}

func TestNextNeedsARow(t *testing.T) {
	w := &worker{rand: rand.New(rand.NewPCG(1, 1)), mix: mix{opDelete: 1}}
	if op, _ := w.next(); op != opInsert {
		t.Errorf("with no rows: got %s, want insert", op)
	}
	w.ids = []int64{7}
	if op, i := w.next(); op != opDelete || i != 0 {
		t.Errorf("with one row: got %s index %d, want delete index 0", op, i)
	}
}

func TestDetailsNeedNoRow(t *testing.T) {
	w := &worker{rand: rand.New(rand.NewPCG(1, 1)), mix: mix{opDetails: 1}}
	if op, _ := w.next(); op != opDetails {
		t.Errorf("got %s, want details", op)
	}
}

func TestForget(t *testing.T) {
	w := &worker{ids: []int64{1, 2, 3}}
	w.forget(0)
	slices.Sort(w.ids)
	if !slices.Equal(w.ids, []int64{2, 3}) {
		t.Errorf("got %v", w.ids)
	}
}

func TestSeedRepeatsChoices(t *testing.T) {
	product := func(seed uint64) []any {
		return (&worker{rand: rand.New(rand.NewPCG(seed, 0)), descriptionSize: 100}).product()
	}
	if !slices.Equal(product(5), product(5)) {
		t.Error("same seed gave different products")
	}
	if slices.Equal(product(5), product(6)) {
		t.Error("different seeds gave the same product")
	}
}

func TestRandomTextLength(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for _, n := range []int{1, 100, 8192} {
		if got := len(randomText(r, n, nil)); got != n {
			t.Errorf("length %d, want %d", got, n)
		}
	}
}

func TestVocabularyLimitsWords(t *testing.T) {
	words := vocabulary(50)
	if !slices.Equal(words, vocabulary(50)) {
		t.Error("the vocabulary changes between runs")
	}
	text := strings.Fields(randomText(rand.New(rand.NewPCG(1, 1)), 4096, words))
	for _, word := range text[:len(text)-1] { // the last one may be cut off
		if !slices.Contains(words, word) {
			t.Fatalf("%q is not in the vocabulary", word)
		}
	}
}

func TestRunStopsWhenWaitFails(t *testing.T) {
	w := &worker{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w.run(ctx, func(context.Context) error { t.Fatal("wait called after cancel"); return nil })
}
