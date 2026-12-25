package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// fakeTools stands in for the Postgres tools. The real ones run in the tests of the stack.
func fakeTools(t *testing.T) (calls func() string) {
	t.Helper()
	bin, record := t.TempDir(), filepath.Join(t.TempDir(), "calls")
	write := func(name, script string) {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write("pg_basebackup", `while [ "$1" != --pgdata ]; do shift; done
mkdir "$2"
echo "START WAL LOCATION: 0/5000028 (file 000000010000000000000005)" >"$2/backup_label"
`)
	write("pg_verifybackup", `exit "${BROKEN:-0}"`)
	write("pg_archivecleanup", `echo "$@" >>'`+record+`'`)
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	return func() string {
		data, _ := os.ReadFile(record)
		return string(data)
	}
}

func TestOldBackupsAreRemoved(t *testing.T) {
	calls := fakeTools(t)
	dir := t.TempDir()
	own := filepath.Join(dir, "7412345678901234567")
	for _, name := range []string{"base/20260101T000000Z", "base/20260102T000000Z", "base/notes", "wal", "../7/base/20990101T000000Z"} {
		if err := os.MkdirAll(filepath.Join(own, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(own, "base/20260102T000000Z/backup_label"),
		[]byte("START WAL LOCATION: 0/3000028 (file 000000010000000000000003)\nLABEL: x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := time.Now().Add(-time.Second)
	s := store{dir: dir, system: "7412345678901234567", keep: 2}
	if err := s.add(t.Context(), "postgres://"); err != nil {
		t.Fatal(err)
	}
	names, err := completed(filepath.Join(own, "base"))
	if err != nil || len(names) != 2 || names[0] != "20260102T000000Z" {
		t.Errorf("left are %v, %v", names, err)
	}
	if at, err := s.newest(); err != nil || at.Before(before) {
		t.Errorf("newest is from %v, %v", at, err)
	}
	if got, want := calls(), "--strip-extension .gz "+own+"/wal 000000010000000000000003\n"; got != want {
		t.Errorf("cleaned %q, want %q", got, want)
	}
}

func TestBrokenBackupDoesNotCount(t *testing.T) {
	fakeTools(t)
	t.Setenv("BROKEN", "1")
	s := store{dir: t.TempDir(), system: "7", keep: 1}
	if err := s.add(t.Context(), "postgres://"); err == nil {
		t.Error("a backup that fails the check was accepted")
	}
	if at, err := s.newest(); err != nil || !at.IsZero() {
		t.Errorf("newest is from %v, %v", at, err)
	}
}

func TestParseConfig(t *testing.T) {
	none := func(string) string { return "" }
	for _, args := range [][]string{{}, {"-dsn", "x", "-keep", "0"}, {"-dsn", "x", "-every", "0s"}, {"-dsn", "x", "more"}} {
		if _, err := parseConfig(args, none, t.Output()); err == nil {
			t.Errorf("%v accepted", args)
		}
	}
	got, err := parseConfig([]string{"-keep", "3"}, func(string) string { return "url" }, t.Output())
	want := config{dsn: "url", dir: "/backup", keep: 3, every: 24 * time.Hour, metrics: ":9105"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, %v; want %+v", got, err, want)
	}
}
