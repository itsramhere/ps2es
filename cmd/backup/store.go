package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// store is the backup directory. Every Postgres installation, named by its system identifier,
// has a directory of its own there, because the names of the log files start anew with each:
//
//	<system>/base/<time>/  a whole copy, named after the moment at which it was complete
//	<system>/wal/          the log, archived by Postgres itself
//
// A backup that is being made or removed is in <dir>/partial, so whatever is under base is whole.
type store struct {
	dir    string
	system string
	keep   int
}

// timeFormat sorts like the times. deploy/restore.sh reads it as well.
const timeFormat = "20060102T150405Z"

var errBusy = errors.New("another backup is running")

// add makes a backup, checks it, and then removes what is no longer needed.
func (s store) add(ctx context.Context, dsn string) error {
	lock, err := os.OpenFile(filepath.Join(s.dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("%w: %w", errBusy, err)
	}
	partial := filepath.Join(s.dir, "partial")
	if err := os.RemoveAll(partial); err != nil {
		return err
	}
	started := time.Now()
	// It also copies the log that the backup itself needs, so it can be used without the archive.
	if err := tool(ctx, "pg_basebackup", "--dbname", dsn, "--no-password", "--pgdata", partial, "--checkpoint", "fast", "--wal-method", "stream"); err != nil {
		return err
	}
	if err := tool(ctx, "pg_verifybackup", "--quiet", partial); err != nil {
		return err
	}
	own := filepath.Join(s.dir, s.system)
	base := filepath.Join(own, "base")
	if err := os.MkdirAll(base, 0o700); err != nil {
		return err
	}
	name := time.Now().UTC().Format(timeFormat)
	if err := os.Rename(partial, filepath.Join(base, name)); err != nil {
		return err
	}
	if err := syncDir(base); err != nil {
		return err
	}
	log.Printf("backup %s/%s made and checked in %s", s.system, name, time.Since(started).Round(time.Millisecond))
	return s.prune(ctx, own)
}

// prune removes the oldest backups of a system, and the log from before the oldest that stays.
func (s store) prune(ctx context.Context, own string) error {
	base := filepath.Join(own, "base")
	names, err := completed(base)
	if err != nil {
		return err
	}
	for len(names) > s.keep {
		partial := filepath.Join(s.dir, "partial")
		if err := os.Rename(filepath.Join(base, names[0]), partial); err != nil {
			return err
		}
		if err := os.RemoveAll(partial); err != nil {
			return err
		}
		log.Printf("removed backup %s", names[0])
		names = names[1:]
	}
	first, err := firstLogFile(filepath.Join(base, names[0]))
	if err != nil {
		return err
	}
	wal := filepath.Join(own, "wal")
	if _, err := os.Stat(wal); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("the backup is complete, but Postgres archives no log to %s", wal)
	}
	return tool(ctx, "pg_archivecleanup", "--strip-extension", ".gz", wal, first)
}

// newest returns when the newest backup was complete, the zero time without one. One of another
// system does not count: after an upgrade the new Postgres cannot use it.
func (s store) newest() (time.Time, error) {
	names, err := completed(filepath.Join(s.dir, s.system, "base"))
	if errors.Is(err, os.ErrNotExist) || err == nil && len(names) == 0 {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.Parse(timeFormat, names[len(names)-1])
}

// completed returns the names of the backups, oldest first.
func completed(base string) ([]string, error) {
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if _, err := time.Parse(timeFormat, e.Name()); err == nil && e.IsDir() {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	return names, nil
}

// identifySystem asks Postgres for its system identifier.
func identifySystem(ctx context.Context, dsn string) (string, error) {
	config, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return "", err
	}
	config.RuntimeParams["replication"] = "true"
	conn, err := pgconn.ConnectConfig(ctx, config)
	if err != nil {
		return "", err
	}
	defer conn.Close(ctx)
	results, err := conn.Exec(ctx, "IDENTIFY_SYSTEM").ReadAll()
	if err != nil {
		return "", err
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) == 0 {
		return "", errors.New("IDENTIFY_SYSTEM gave no answer")
	}
	return string(results[0].Rows[0][0]), nil
}

var startLocation = regexp.MustCompile(`(?m)^START WAL LOCATION: \S+ \(file ([0-9A-F]{24})\)$`)

// firstLogFile returns the name of the first log file that the backup needs.
func firstLogFile(backup string) (string, error) {
	label, err := os.ReadFile(filepath.Join(backup, "backup_label"))
	if err != nil {
		return "", err
	}
	m := startLocation.FindSubmatch(label)
	if m == nil {
		return "", fmt.Errorf("%s: backup_label names no log file", backup)
	}
	return string(m[1]), nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func tool(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w: %s", name, err, out)
	}
	return nil
}
