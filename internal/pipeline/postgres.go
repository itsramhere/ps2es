package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// connectTimeout bounds the wait for Postgres while a program starts.
	connectTimeout = 30 * time.Second

	// statementTimeout is long for any statement of these programs, so that a
	// Postgres that does not answer is asked again.
	statementTimeout = time.Minute

	postgresPause = time.Second
)

// ConnectPostgres returns a single connection that is made anew after Postgres
// was away. It fails if Postgres cannot be reached now. It never connects to a
// replica: one that lags behind shows rows as they were before the change that an
// event tells about.
func ConnectPostgres(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("dsn: %w", err)
	}
	config.MaxConns = 1
	if config.ConnConfig.TLSConfig != nil && config.ConnConfig.TLSConfig.VerifyConnection == nil {
		noteExpiry(config.ConnConfig.TLSConfig)
	}
	config.ConnConfig.ValidateConnect = pgconn.ValidateConnectTargetSessionAttrsPrimary
	db, err := pgxpool.NewWithConfig(ctx, config)
	if err == nil {
		ctx, cancel := context.WithTimeout(ctx, connectTimeout)
		defer cancel()
		if err = RetryPostgres(ctx, db.Ping); err != nil {
			db.Close()
		}
	}
	if err != nil {
		return nil, fmt.Errorf("connect to Postgres: %w", err)
	}
	return db, nil
}

// SlotHasRoom reports whether at least half of the log that Postgres may keep for
// a replication slot is still free. A slot that is missing or lost has none.
func SlotHasRoom(ctx context.Context, db interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, slot string) (bool, error) {
	rows, err := db.Query(ctx, `
		SELECT wal_status <> 'lost' AND
		       (safe_wal_size IS NULL OR safe_wal_size >= pg_size_bytes(current_setting('max_slot_wal_keep_size')) / 2)
		FROM pg_replication_slots WHERE slot_name = $1 AND wal_status IS NOT NULL`, slot)
	if err != nil {
		return false, fmt.Errorf("read replication slot %s: %w", slot, err)
	}
	room, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[bool])
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read replication slot %s: %w", slot, err)
	}
	return room, nil
}

// RetryPostgres repeats work, which must be safe to repeat, while Postgres is
// away or does not answer. It gives up when ctx ends, and on an error that would
// come back.
func RetryPostgres(ctx context.Context, work func(context.Context) error) error {
	for {
		attempt, cancel := context.WithTimeout(ctx, statementTimeout)
		err := work(attempt)
		cancel()
		if err == nil || ctx.Err() != nil || !passing(err) {
			return err
		}
		log.Printf("no result from Postgres, trying again: %v", err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(postgresPause):
		}
	}
}

// passing reports whether Postgres may well succeed later: it could not be
// reached, the connection broke, it was starting, stopping or overloaded, or
// another transaction was in the way.
func passing(err error) bool {
	if answer, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch answer.Code[:min(2, len(answer.Code))] {
		case "08", // connection exception
			"40", // transaction rollback, such as a deadlock
			"53", // insufficient resources
			"57": // operator intervention, such as a shutdown
			return true
		}
		return answer.Code == "55P03" // lock not available in time
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	return pgconn.SafeToRetry(err) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}
