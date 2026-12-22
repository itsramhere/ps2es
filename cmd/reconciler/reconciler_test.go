package main

import (
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"elastic-proj/internal/reconcile"
)

func TestParseConfig(t *testing.T) {
	none := func(string) string { return "" }
	c, err := parseConfig([]string{"-index", "products_v2"}, none, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.Group != "indexer-products_v2" || c.Topic != "cdc.public.products" {
		t.Errorf("group %q topic %q, want the indexer's defaults", c.Group, c.Topic)
	}
	if c.Repair {
		t.Error("repair is on by default")
	}

	env := func(name string) string {
		return map[string]string{
			"DATABASE_URL": "postgres://env", "KAFKA_BROKERS": "a:1,b:2", "ELASTICSEARCH_URL": "http://env:9",
		}[name]
	}
	if c, err = parseConfig([]string{"-elasticsearch", "http://flag:9"}, env, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.dsn != "postgres://env" || !reflect.DeepEqual(c.brokers, []string{"a:1", "b:2"}) || c.elasticsearch != "http://flag:9" {
		t.Errorf("dsn %q brokers %q elasticsearch %q, want the environment, then the flag, to win", c.dsn, c.brokers, c.elasticsearch)
	}

	for _, args := range [][]string{
		{"extra"},
		{"-elasticsearch", "localhost:9200"},
		{"-index", ""},
		{"-page-size", "0"},
		{"-page-size", "10001"},
		{"-grace", "-1s"},
		{"-grace", "5s", "-settle-timeout", "5s"},
	} {
		if _, err := parseConfig(args, none, io.Discard); err == nil {
			t.Errorf("%q: want an error", args)
		}
	}
}

func TestExitCode(t *testing.T) {
	stale := []reconcile.Finding{{ID: "1", Class: reconcile.Stale}}
	for name, c := range map[string]struct {
		report reconcile.Report
		err    error
		want   int
	}{
		"in sync":                    {reconcile.Report{}, nil, 0},
		"everything repaired":        {reconcile.Report{Found: stale, Repaired: 1}, nil, 0},
		"differences":                {reconcile.Report{Found: stale, Remaining: stale}, nil, 1},
		"differences and unsettled":  {reconcile.Report{Remaining: stale, Unsettled: []int64{2}}, nil, 1},
		"unsettled":                  {reconcile.Report{Unsettled: []int64{2}}, nil, 3},
		"failed after finding some":  {reconcile.Report{Found: stale, Remaining: stale}, errors.New("x"), 3},
		"failed before finding some": {reconcile.Report{}, errors.New("x"), 3},
	} {
		if got := exitCode(c.report, c.err); got != c.want {
			t.Errorf("%s: exit code %d, want %d", name, got, c.want)
		}
	}
}

func TestReportIsBounded(t *testing.T) {
	var r reconcile.Report
	for range 1000 {
		r.Found = append(r.Found, reconcile.Finding{ID: "123456789", Class: reconcile.Stale, Fields: []string{"name"}})
		r.Unsettled = append(r.Unsettled, 987654321)
	}
	r.Remaining = r.Found
	var out strings.Builder
	printReport(&out, r, false)
	for id, title := range map[string]string{"123456789": "stale=1000", "987654321": "unsettled: 1000"} {
		if n := strings.Count(out.String(), id); n == 0 || n > 20 || !strings.Contains(out.String(), title) {
			t.Errorf("id %s is listed %d times, want a sample and the full count:\n%s", id, n, out.String())
		}
	}
}
