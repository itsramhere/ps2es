//go:build integration

package test

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// A database from before the categories and brands existed gets them from the
// values in use, also from one that is written while the migration starts.
func TestMigrationOfExistingDatabase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	name := uniqueName("migration")
	_, err := db.Exec(ctx, `CREATE DATABASE `+name)
	must(t, err)
	t.Cleanup(func() {
		if _, err := db.Exec(context.Background(), `DROP DATABASE `+name+` WITH (FORCE)`); err != nil {
			t.Error(err)
		}
	})
	u, err := url.Parse(databaseURL)
	must(t, err)
	u.Path = "/" + name
	connect := func() *pgx.Conn {
		t.Helper()
		conn, err := pgx.Connect(ctx, u.String())
		must(t, err)
		t.Cleanup(func() { conn.Close(context.Background()) })
		return conn
	}
	app, migrating := connect(), connect()
	apply := func(file string) error {
		sql, err := os.ReadFile("../migrations/" + file)
		if err != nil {
			return err
		}
		_, err = migrating.PgConn().Exec(ctx, string(sql)).ReadAll()
		return err
	}
	const insert = `INSERT INTO products (sku, name, description, category, brand, price) VALUES ($1, 'n', 'd', $2, $3, 1)`

	must(t, apply("001_products.sql"))
	for i, codes := range [][2]string{{"toys", "Acme"}, {"toys", "acme"}, {"", "Ünï 'q'"}} {
		_, err := app.Exec(ctx, insert, fmt.Sprint(i), codes[0], codes[1])
		must(t, err)
	}
	tx, err := app.Begin(ctx)
	must(t, err)
	_, err = tx.Exec(ctx, insert, "late", "late", "Late")
	must(t, err)
	migrated := make(chan error, 1)
	go func() { migrated <- apply("003_categories_brands.sql") }()
	select {
	case err := <-migrated:
		t.Fatalf("the migration did not wait for an open transaction: %v", err)
	case <-time.After(time.Second):
	}
	must(t, tx.Commit(ctx))
	must(t, <-migrated)

	names := func(table string) map[string]string {
		t.Helper()
		rows, err := app.Query(ctx, `SELECT code, name FROM `+table)
		must(t, err)
		found := map[string]string{}
		var code, name string
		_, err = pgx.ForEachRow(rows, []any{&code, &name}, func() error { found[code] = name; return nil })
		must(t, err)
		return found
	}
	for table, want := range map[string]map[string]string{
		"categories": {"toys": "toys", "": "", "late": "late"},
		"brands":     {"Acme": "Acme", "acme": "acme", "Ünï 'q'": "Ünï 'q'", "Late": "Late"},
	} {
		if got := names(table); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %q, want %q", table, got, want)
		}
	}
	if _, err := app.Exec(ctx, insert, "new", "unknown", "Acme"); err == nil {
		t.Error("a product can have a category that does not exist")
	}

	_, err = app.Exec(ctx, `UPDATE categories SET name = 'Toys and games' WHERE code = 'toys'`)
	must(t, err)
	must(t, apply("003_categories_brands.sql"))
	if got := names("categories")["toys"]; got != "Toys and games" {
		t.Errorf("a second run changed the name to %q", got)
	}
}
