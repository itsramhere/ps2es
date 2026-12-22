// Package products reads the products table and builds the search document of
// each row.
package products

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/transform"
)

// Row is one version of a products row. The zero Row is an absent one: Postgres
// never uses 0 as a transaction id.
type Row struct {
	ID       int64
	Xmin     uint32 // the transaction that wrote this version
	Document []byte // nil if the row cannot have one
	Problem  error  // why it cannot
}

// currency has no cast: one to text would drop the padding of char(3), which
// change events and so documents keep.
const selectRows = `
	SELECT xmin, id, sku, name, description, category, brand, price::text, currency,
	       stock, attributes::text, active, created_at, updated_at
	FROM products `

// ByID leaves out ids that have no row.
func ByID(ctx context.Context, db *pgx.Conn, ids []int64) (map[int64]Row, error) {
	found, err := query(ctx, db, `WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]Row, len(found))
	for _, row := range found {
		byID[row.ID] = row
	}
	return byID, nil
}

// EachPage calls visit with all rows in primary key order. Each page is a query
// of its own, so no transaction stays open while visit runs.
func EachPage(ctx context.Context, db *pgx.Conn, size int, visit func([]Row) error) error {
	for first := int64(math.MinInt64); ; {
		page, err := query(ctx, db, `WHERE id >= $1 ORDER BY id LIMIT $2`, first, size)
		if err != nil {
			return err
		}
		if err := visit(page); err != nil {
			return err
		}
		if len(page) < size || page[len(page)-1].ID == math.MaxInt64 {
			return nil
		}
		first = page[len(page)-1].ID + 1
	}
}

func query(ctx context.Context, db *pgx.Conn, where string, args ...any) ([]Row, error) {
	rows, err := db.Query(ctx, selectRows+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(rows pgx.CollectableRow) (Row, error) {
		var xmin uint32
		var p cdc.Row
		var created, updated pgtype.Timestamptz
		err := rows.Scan(&xmin, &p.ID, &p.SKU, &p.Name, &p.Description, &p.Category, &p.Brand, &p.Price, &p.Currency,
			&p.Stock, &p.Attributes, &p.Active, &created, &updated)
		if err != nil {
			return Row{}, err
		}
		result := Row{ID: p.ID, Xmin: xmin}
		if created.InfinityModifier != pgtype.Finite || updated.InfinityModifier != pgtype.Finite {
			result.Problem = errors.New("created_at or updated_at is infinite")
			return result, nil
		}
		p.CreatedAt, p.UpdatedAt = created.Time, updated.Time
		result.Document, result.Problem = transform.Document(p)
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	return found, nil
}
