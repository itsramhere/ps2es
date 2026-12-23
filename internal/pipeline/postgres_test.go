package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRetryPostgres(t *testing.T) {
	for _, tt := range []struct {
		err   error
		again bool
	}{
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		{fmt.Errorf("read rows: %w", io.ErrUnexpectedEOF), true},
		{&pgconn.PgError{Code: "57P03"}, true},  // starting up
		{&pgconn.PgError{Code: "57P01"}, true},  // shutting down
		{&pgconn.PgError{Code: "53300"}, true},  // too many connections
		{&pgconn.PgError{Code: "08006"}, true},  // connection failure
		{&pgconn.PgError{Code: "40001"}, true},  // could not serialize access
		{&pgconn.PgError{Code: "55P03"}, true},  // lock timeout
		{&pgconn.PgError{Code: "28P01"}, false}, // wrong password
		{&pgconn.PgError{Code: "42P01"}, false}, // no such table
		{errors.New("cannot scan"), false},
	} {
		synctest.Test(t, func(t *testing.T) {
			attempts := 0
			err := RetryPostgres(t.Context(), func(context.Context) error {
				if attempts++; attempts < 3 {
					return tt.err
				}
				return nil
			})
			if tt.again && (err != nil || attempts != 3) || !tt.again && (!errors.Is(err, tt.err) || attempts != 1) {
				t.Errorf("%v: %d attempts, then %v; want it repeated: %t", tt.err, attempts, err, tt.again)
			}
		})
	}
}

func TestRetryPostgresAsksAgainWithoutAnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		if err := RetryPostgres(t.Context(), func(ctx context.Context) error {
			if attempts++; attempts == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}); err != nil || attempts != 2 {
			t.Errorf("%d attempts, then %v; want a second one", attempts, err)
		}
	})
}

func TestRetryPostgresEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*postgresPause)
		defer cancel()
		if err := RetryPostgres(ctx, func(context.Context) error { return io.ErrUnexpectedEOF }); err == nil {
			t.Error("no error, want the last one")
		}
	})
}
