// Package products reads products together with their categories and brands,
// builds the search document of each, and touches rows so that they are sent
// again. All SQL about these tables that the pipeline needs is here.
package products

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/transform"
)

// DB is one connection or a pool of them.
type DB interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Reference is a table that products refer to. Each has the columns code, name
// and description.
type Reference struct {
	Table  string
	Column string // of products, holds the code
	Topic  string // of the table's change events

	code func(cdc.Row) string // the value of Column
}

// References lists them all. Whatever holds one value for each reference is an
// array in this order.
var References = [...]Reference{
	{"categories", "category", "cdc.public.categories", func(r cdc.Row) string { return r.Category }},
	{"brands", "brand", "cdc.public.brands", func(r cdc.Row) string { return r.Brand }},
}

// Version identifies one state of everything that a document is made of, by the
// transactions that wrote its rows. The zero Version stands for an absent
// product: Postgres never uses 0 as a transaction id.
type Version struct {
	Product, Category, Brand uint32
}

// Exists reports whether there is a product.
func (v Version) Exists() bool { return v.Product != 0 }

// Row is one version of a product with its category and brand. The zero Row is an
// absent one.
type Row struct {
	ID       int64
	Version  Version
	Document []byte // nil if the row cannot have one
	Problem  error  // why it cannot
}

// details is a category or brand read by an outer join, null if there is none.
type details struct {
	xmin              pgtype.Uint32
	name, description pgtype.Text
}

func (d details) value() *transform.Details {
	if !d.name.Valid {
		return nil
	}
	return &transform.Details{Name: d.name.String, Description: d.description.String}
}

const fromJoined = `
	FROM products p
	LEFT JOIN categories c ON c.code = p.category
	LEFT JOIN brands b ON b.code = p.brand `

// One statement sees one state of all three tables. currency has no cast: one to
// text would drop the padding of char(3), which change events and so documents
// keep.
const selectRows = `
	SELECT p.xmin, p.id, p.sku, p.name, p.description, p.category, p.brand, p.price::text, p.currency,
	       p.stock, p.attributes::text, p.active, p.created_at, p.updated_at,
	       c.xmin, c.name, c.description, b.xmin, b.name, b.description` + fromJoined

// ByID leaves out ids that have no row.
func ByID(ctx context.Context, db DB, ids []int64) (map[int64]Row, error) {
	found, err := query(ctx, db, `WHERE p.id = ANY($1)`, ids)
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
func EachPage(ctx context.Context, db DB, size int, visit func([]Row) error) error {
	for first := int64(math.MinInt64); ; {
		page, err := query(ctx, db, `WHERE p.id >= $1 ORDER BY p.id LIMIT $2`, first, size)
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

func query(ctx context.Context, db DB, where string, args ...any) ([]Row, error) {
	rows, err := db.Query(ctx, selectRows+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(rows pgx.CollectableRow) (Row, error) {
		var xmin uint32
		var p cdc.Row
		var created, updated pgtype.Timestamptz
		var category, brand details
		err := rows.Scan(&xmin, &p.ID, &p.SKU, &p.Name, &p.Description, &p.Category, &p.Brand, &p.Price, &p.Currency,
			&p.Stock, &p.Attributes, &p.Active, &created, &updated,
			&category.xmin, &category.name, &category.description, &brand.xmin, &brand.name, &brand.description)
		if err != nil {
			return Row{}, err
		}
		result := Row{ID: p.ID, Version: Version{xmin, category.xmin.Uint32, brand.xmin.Uint32}}
		if created.InfinityModifier != pgtype.Finite || updated.InfinityModifier != pgtype.Finite {
			result.Problem = errors.New("created_at or updated_at is infinite")
			return result, nil
		}
		p.CreatedAt, p.UpdatedAt = created.Time, updated.Time
		result.Document, result.Problem = transform.Document(p, category.value(), brand.value())
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	return found, nil
}

// Versions leaves out ids that have no row.
func Versions(ctx context.Context, db DB, ids []int64) (map[int64]Version, error) {
	rows, err := db.Query(ctx, `SELECT p.id, p.xmin, c.xmin, b.xmin`+fromJoined+`WHERE p.id = ANY($1)`, ids)
	if err != nil {
		return nil, fmt.Errorf("read row versions: %w", err)
	}
	versions := make(map[int64]Version, len(ids))
	var id int64
	var product uint32
	var category, brand pgtype.Uint32
	if _, err := pgx.ForEachRow(rows, []any{&id, &product, &category, &brand}, func() error {
		versions[id] = Version{product, category.Uint32, brand.Uint32}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("read row versions: %w", err)
	}
	return versions, nil
}

// Details holds categories and brands by their codes.
type Details [len(References)]map[string]transform.Details

// Lookup reads the categories and brands of the given rows as they are now, all
// in one query. A code without a row is left out.
func Lookup(ctx context.Context, db DB, products []cdc.Row) (Details, error) {
	var selects []string
	var args []any
	var found Details
	for i, ref := range References {
		found[i] = map[string]transform.Details{}
		codes := map[string]bool{}
		for _, p := range products {
			// Postgres refuses a zero byte, so no row has it, but it can be in an
			// event that did not come from there.
			if code := ref.code(p); !strings.ContainsRune(code, 0) {
				codes[code] = true
			}
		}
		selects = append(selects, fmt.Sprintf(`SELECT %d, code, name, description FROM %s WHERE code = ANY($%d)`, i, ref.Table, i+1))
		args = append(args, slices.Collect(maps.Keys(codes)))
	}
	rows, err := db.Query(ctx, strings.Join(selects, " UNION ALL "), args...)
	if err != nil {
		return Details{}, fmt.Errorf("look up categories and brands: %w", err)
	}
	var ref int
	var code string
	var d transform.Details
	if _, err := pgx.ForEachRow(rows, []any{&ref, &code, &d.Name, &d.Description}, func() error {
		found[ref][code] = d
		return nil
	}); err != nil {
		return Details{}, fmt.Errorf("look up categories and brands: %w", err)
	}
	return found, nil
}

// Document returns the search document for a row that was among those looked up.
func (d Details) Document(row cdc.Row) ([]byte, error) {
	var of [len(References)]*transform.Details
	for i, ref := range References {
		if details, found := d[i][ref.code(row)]; found {
			of[i] = &details
		}
	}
	return transform.Document(row, of[0], of[1])
}

// Using returns the next ids, from first on, of the products that refer to code,
// in ascending order and at most limit.
func Using(ctx context.Context, db DB, ref Reference, code string, first int64, limit int) ([]int64, error) {
	rows, err := db.Query(ctx, `SELECT id FROM products WHERE `+ref.Column+` = $1 AND id >= $2 ORDER BY id LIMIT $3`, code, first, limit)
	if err != nil {
		return nil, fmt.Errorf("list products of %s %q: %w", ref.Column, code, err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("list products of %s %q: %w", ref.Column, code, err)
	}
	return ids, nil
}

// Touch updates rows without changing them, so that each makes a new event. It
// never waits, which could block or deadlock the application: a row that somebody
// has locked is left out. It returns the ids of the touched rows.
func Touch(ctx context.Context, db DB, ids []int64) ([]int64, error) {
	rows, err := db.Query(ctx, `
		UPDATE products SET id = id
		WHERE id IN (SELECT id FROM products WHERE id = ANY($1) FOR NO KEY UPDATE SKIP LOCKED)
		RETURNING id`, ids)
	if err != nil {
		return nil, fmt.Errorf("touch rows: %w", err)
	}
	touched, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("touch rows: %w", err)
	}
	return touched, nil
}

// TouchLocked touches one row in a transaction of its own and waits for whoever
// has locked it. Holding nothing else, it cannot be part of a deadlock. If the
// row no longer refers to code after the wait, it stays as it is.
func TouchLocked(ctx context.Context, db DB, ref Reference, code string, id int64) error {
	if _, err := db.Exec(ctx, `UPDATE products SET id = id WHERE id = $1 AND `+ref.Column+` = $2`, id, code); err != nil {
		return fmt.Errorf("touch row %d, which another transaction may hold: %w", id, err)
	}
	return nil
}
