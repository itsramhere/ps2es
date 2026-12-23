//go:build smoke

package test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const placeholder = "__debezium_unavailable_value"

type row struct {
	ID          int64  `json:"id"`
	SKU         string `json:"sku"`
	Description string `json:"description"`
	Price       string `json:"price"`
	Stock       int    `json:"stock"`
}

type envelope struct {
	Op     string `json:"op"`
	Before *row   `json:"before"`
	After  *row   `json:"after"`
	Source struct {
		LSN int64 `json:"lsn"`
	} `json:"source"`
}

func TestChangesReachKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	db, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect to Postgres: %v", err)
	}
	defer db.Close(context.Background())

	// Note where the topics end now, so that only new events are read.
	admin, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	ends, err := kadm.NewClient(admin).ListEndOffsets(ctx, topic, categoryTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		t.Fatalf("list offsets: %v", err)
	}
	if n := len(ends[topic]); n < 2 {
		t.Fatalf("topic has %d partitions, want several", n)
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(ends.KOffsets()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	// Random letters do not compress, and 16 kB is far past the TOAST limit.
	description := randomLetters(16 * 1024)
	sku := fmt.Sprintf("SMOKE-%d", time.Now().UnixNano())

	exec := func(sql string, args ...any) {
		t.Helper()
		tag, err := db.Exec(ctx, sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if tag.RowsAffected() != 1 {
			t.Fatalf("%s: affected %d rows, want 1", sql, tag.RowsAffected())
		}
	}

	// Debezium has no topic for a message of an application, and would stop here.
	exec(`SELECT pg_logical_emit_message(true, 'smoke', 'test')`)

	// The fanout program relies on the key and the op of these events.
	exec(`INSERT INTO categories (code, name) VALUES ($1, 'Smoke test')`, sku)
	exec(`INSERT INTO brands (code, name) VALUES ($1, 'Smoke test')`, sku)
	defer func() {
		_, _ = db.Exec(context.Background(), `DELETE FROM categories WHERE code = $1`, sku)
		_, _ = db.Exec(context.Background(), `DELETE FROM brands WHERE code = $1`, sku)
	}()
	exec(`UPDATE categories SET name = 'Smoke test, renamed' WHERE code = $1`, sku)
	for i, record := range readKey(ctx, t, consumer, fmt.Sprintf(`{"code":%q}`, sku), 2) {
		var e struct{ Op string }
		if err := json.Unmarshal(record.Value, &e); err != nil || e.Op != []string{"c", "u"}[i] || record.Topic != categoryTopic {
			t.Fatalf("event %d of the category: op %q in topic %s, %v", i, e.Op, record.Topic, err)
		}
	}

	var id int64
	if err := db.QueryRow(ctx, `
		INSERT INTO products (sku, name, description, category, brand, price, stock)
		VALUES ($1, 'Smoke test', $2, $1, $1, 10.10, 5) RETURNING id`,
		sku, description).Scan(&id); err != nil {
		t.Fatalf("insert: %v", err)
	}
	// Do not leave the row behind if the test stops early.
	defer func() {
		_, _ = db.Exec(context.Background(), `DELETE FROM products WHERE id = $1`, id)
	}()

	// Without this the TOAST assertion below would prove nothing.
	var toasted bool
	if err := db.QueryRow(ctx, `SELECT pg_column_toast_chunk_id(description) IS NOT NULL FROM products WHERE id = $1`, id).Scan(&toasted); err != nil {
		t.Fatal(err)
	}
	if !toasted {
		t.Fatal("description is not stored in TOAST")
	}

	exec(`UPDATE products SET price = 1234567890.05, stock = 4 WHERE id = $1`, id)
	exec(`DELETE FROM products WHERE id = $1`, id)
	exec(`INSERT INTO products (id, sku, name, description, category, brand, price, stock)
		VALUES ($1, $2, 'Smoke test again', 'short', $2, $2, 0.01, 1)`, id, sku)

	records := readKey(ctx, t, consumer, fmt.Sprintf(`{"id":%d}`, id), 4)

	inserted := row{ID: id, SKU: sku, Description: description, Price: "10.10", Stock: 5}
	updated := row{ID: id, SKU: sku, Description: description, Price: "1234567890.05", Stock: 4}
	reinserted := row{ID: id, SKU: sku, Description: "short", Price: "0.01", Stock: 1}
	want := []struct {
		name, op      string
		before, after *row
	}{
		{"insert", "c", nil, &inserted},
		{"update", "u", &inserted, &updated},
		{"delete", "d", &updated, nil},
		{"reinsert", "c", nil, &reinserted},
	}

	var previousLSN int64
	for i, w := range want {
		record := records[i]
		var e envelope
		if err := json.Unmarshal(record.Value, &e); err != nil {
			t.Fatalf("%s: decode value: %v", w.name, err)
		}
		if e.Op != w.op {
			t.Errorf("%s: op %q, want %q", w.name, e.Op, w.op)
		}
		checkRow(t, w.name+" before", e.Before, w.before)
		checkRow(t, w.name+" after", e.After, w.after)
		if e.Source.LSN <= 0 {
			t.Errorf("%s: source.lsn %d, want positive", w.name, e.Source.LSN)
		}
		// The indexer will use the LSN as a version, so it has to move forward.
		if e.Source.LSN <= previousLSN {
			t.Errorf("%s: source.lsn %d is not after %d", w.name, e.Source.LSN, previousLSN)
		}
		previousLSN = e.Source.LSN
		if record.Partition != records[0].Partition {
			t.Errorf("%s: partition %d, but the insert went to %d", w.name, record.Partition, records[0].Partition)
		}
	}
}

// readKey returns the next n records with this key, then checks that no more
// follow (a tombstone or a duplicate would be a surprise).
func readKey(ctx context.Context, t *testing.T, consumer *kgo.Client, wantKey string, n int) []*kgo.Record {
	t.Helper()
	var found []*kgo.Record

	poll := func(ctx context.Context) {
		fetches := consumer.PollFetches(ctx)
		for _, e := range fetches.Errors() {
			if ctx.Err() == nil {
				t.Fatalf("consume: %v", e.Err)
			}
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) == wantKey {
				found = append(found, r)
			}
		})
	}

	deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for len(found) < n {
		if deadline.Err() != nil {
			t.Fatalf("got %d of %d events with key %s before the timeout", len(found), n, wantKey)
		}
		poll(deadline)
	}
	quiet, cancelQuiet := context.WithTimeout(ctx, 3*time.Second)
	defer cancelQuiet()
	for quiet.Err() == nil {
		poll(quiet)
	}
	if len(found) != n {
		t.Fatalf("got %d events with key %s, want %d", len(found), wantKey, n)
	}
	return found
}

func checkRow(t *testing.T, what string, got, want *row) {
	t.Helper()
	switch {
	case got == nil && want == nil:
	case got == nil || want == nil:
		t.Errorf("%s: present=%t, want present=%t", what, got != nil, want != nil)
	default:
		if got.Description == placeholder {
			t.Errorf("%s: description is the Debezium placeholder", what)
		}
		g, w := *got, *want
		if g.Description != w.Description {
			t.Errorf("%s: description differs (%d bytes, want %d)", what, len(g.Description), len(w.Description))
		}
		g.Description, w.Description = "", ""
		if g != w {
			t.Errorf("%s: got %+v, want %+v", what, g, w)
		}
	}
}

func randomLetters(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + rand.IntN(26))
	}
	return string(b)
}
