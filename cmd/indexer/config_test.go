package main

import (
	"io"
	"reflect"
	"testing"
)

func TestParseConfig(t *testing.T) {
	none := func(string) string { return "" }
	c, err := parseConfig([]string{"-index", "products_v2"}, none, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.group != "indexer-products_v2" {
		t.Errorf("group %q is not derived from the index", c.group)
	}
	if c.dlq != "cdc.public.products.dlq" || c.alias != "products_read" {
		t.Errorf("dlq %q alias %q", c.dlq, c.alias)
	}

	env := func(name string) string {
		return map[string]string{
			"DATABASE_URL": "postgres://env", "KAFKA_BROKERS": "a:1,b:2", "ELASTICSEARCH_URL": "http://env:9",
		}[name]
	}
	if c, err = parseConfig([]string{"-elasticsearch", "http://flag:9"}, env, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.dsn != "postgres://env" || !reflect.DeepEqual(c.kafka.Brokers, []string{"a:1", "b:2"}) || !reflect.DeepEqual(c.elasticsearch.Nodes, []string{"http://flag:9"}) {
		t.Errorf("dsn %q brokers %q elasticsearch %q, want the environment, then the flag, to win", c.dsn, c.kafka.Brokers, c.elasticsearch.Nodes)
	}

	if c, err = parseConfig([]string{"-elasticsearch", "http://a:9200,http://b:9200"}, none, io.Discard); err != nil || !reflect.DeepEqual(c.elasticsearch.Nodes, []string{"http://a:9200", "http://b:9200"}) {
		t.Errorf("elasticsearch %q, %v, want both nodes", c.elasticsearch.Nodes, err)
	}

	for _, args := range [][]string{
		{"extra"},
		{"-elasticsearch", "localhost:9200"},
		{"-elasticsearch", "http://localhost:9200,"},
		{"-elasticsearch", "http://localhost:9200,localhost:9201"},
		{"-index", ""},
		{"-batch-records", "0"},
		{"-batch-bytes", "0"},
		{"-dlq", "cdc.public.products"},
		{"-metrics", "9101"},
		{"-metrics", "localhost:http"},
		{"-metrics", "localhost:9104-9101"},
		{"-metrics", "localhost:9101-"},
		{"-metrics", "localhost:65535-65536"},
	} {
		if _, err := parseConfig(args, none, io.Discard); err == nil {
			t.Errorf("%q: want an error", args)
		}
	}
}

func TestMetricsAddresses(t *testing.T) {
	for raw, want := range map[string][]string{
		"":                nil,
		"localhost:0":     {"localhost:0"},
		"[::1]:9101-9102": {"[::1]:9101", "[::1]:9102"},
		"127.0.0.1:65535": {"127.0.0.1:65535"},
		defaultMetrics:    {"127.0.0.1:9101", "127.0.0.1:9102", "127.0.0.1:9103", "127.0.0.1:9104"},
	} {
		if got, err := metricsAddresses(raw); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q: got %q, %v; want %q", raw, got, err, want)
		}
	}
}
