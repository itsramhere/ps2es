package main

import (
	"io"
	"reflect"
	"testing"
)

func TestParseConfig(t *testing.T) {
	none := func(string) string { return "" }
	c, err := parseConfig(nil, none, io.Discard)
	if err != nil || c.rate != 500 || c.batchRows != 100 {
		t.Errorf("got %+v, %v; want the defaults", c, err)
	}

	env := func(name string) string {
		return map[string]string{"DATABASE_URL": "postgres://env", "KAFKA_BROKERS": "a:1,b:2"}[name]
	}
	if c, err = parseConfig([]string{"-brokers", "flag:9", "-rate", "0"}, env, io.Discard); err != nil {
		t.Fatal(err)
	}
	if c.dsn != "postgres://env" || !reflect.DeepEqual(c.kafka.Brokers, []string{"flag:9"}) || c.rate != 0 {
		t.Errorf("got %+v, want the environment, then the flag, to win", c)
	}

	for _, args := range [][]string{
		{"extra"},
		{"-rate", "-1"},
		{"-rate", "NaN"},
		{"-rate", "+Inf"},
		{"-batch-rows", "0"},
		{"-batch-rows", "10001"},
		{"-slot", ""},
	} {
		if _, err := parseConfig(args, none, io.Discard); err == nil {
			t.Errorf("%q: want an error", args)
		}
	}
}
