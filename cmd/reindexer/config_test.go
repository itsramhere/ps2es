package main

import (
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"elastic-proj/internal/transform"
)

func TestParseConfig(t *testing.T) {
	none := func(string) string { return "" }
	c, err := parseConfig([]string{"build", "-index", "products_v2"}, none, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.group != "indexer-products_v2" || c.topic != "cdc.public.products" || c.alias != "products_read" {
		t.Errorf("group %q topic %q alias %q, want the indexer's defaults", c.group, c.topic, c.alias)
	}
	if !reflect.DeepEqual(c.mapping, transform.Index) {
		t.Errorf("mapping %s, want the built-in one", c.mapping)
	}

	env := func(name string) string {
		return map[string]string{
			"DATABASE_URL": "postgres://env", "KAFKA_BROKERS": "a:1,b:2", "ELASTICSEARCH_URL": "http://env:9",
		}[name]
	}
	if c, err = parseConfig([]string{"switch", "-index", "i", "-elasticsearch", "http://flag:9"}, env, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.dsn != "postgres://env" || !reflect.DeepEqual(c.kafka.Brokers, []string{"a:1", "b:2"}) || !reflect.DeepEqual(c.elasticsearch.Nodes, []string{"http://flag:9"}) {
		t.Errorf("dsn %q brokers %q elasticsearch %q, want the environment, then the flag, to win", c.dsn, c.kafka.Brokers, c.elasticsearch.Nodes)
	}
	if c.force {
		t.Error("force is on by default")
	}

	for _, args := range [][]string{
		{},
		{"-index", "i"},
		{"drop", "-index", "i"},
		{"build"},
		{"switch"},
		{"build", "-index", "i", "extra"},
		{"build", "-index", "i", "-force"},
		{"build", "-index", "i", "-settle-timeout", "1m"},
		{"switch", "-index", "i", "-settle-timeout", "1s"},
		{"build", "-index", "i", "-page-size", "0"},
		{"build", "-index", "products_read"},
		{"switch", "-index", "products_read", "-force"},
		{"switch", "-index", "i", "-mapping", "x.json"},
		{"switch", "-index", "i", "-elasticsearch", "localhost:9200"},
	} {
		if _, err := parseConfig(args, none, io.Discard); err == nil || errors.Is(err, flag.ErrHelp) {
			t.Errorf("%q: got %v, want an error", args, err)
		}
	}
	for _, args := range [][]string{{"-h"}, {"build", "-h"}} {
		if _, err := parseConfig(args, none, io.Discard); !errors.Is(err, flag.ErrHelp) {
			t.Errorf("%q: got %v, want help", args, err)
		}
	}
}

func TestMappingFile(t *testing.T) {
	parse := func(content string) (config, error) {
		file := filepath.Join(t.TempDir(), "mapping.json")
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return parseConfig([]string{"build", "-index", "i", "-mapping", file}, os.Getenv, io.Discard)
	}
	const whole = `{"mappings": {"properties": {"id": {"type": "long"}}}}`
	if c, err := parse(whole); err != nil || string(c.mapping) != whole {
		t.Errorf("got %s, %v", c.mapping, err)
	}
	for _, content := range []string{"", "{oops", "{}", `{"mappings": {}}`, `{"properties": {"id": {"type": "long"}}}`} {
		if _, err := parse(content); err == nil {
			t.Errorf("%q: want an error, or Elasticsearch would guess the types", content)
		}
	}
	if _, err := parseConfig([]string{"build", "-index", "i", "-mapping", "absent.json"}, os.Getenv, io.Discard); err == nil {
		t.Error("absent file: want an error")
	}
}

// The printed commands must reach the same index, group, topic and alias.
func TestPrintedFlagsParseBack(t *testing.T) {
	none := func(string) string { return "" }
	for _, args := range []string{
		"-index i",
		"-index i -group g -topic t -alias a",
	} {
		want, err := parseConfig(append([]string{"switch"}, strings.Fields(args)...), none, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if got := want.flags(want.index, want.group); got != args {
			t.Errorf("got %q, want %q", got, args)
		}
	}
}
