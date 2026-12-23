package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// opTimeout bounds a single operation. Operations already started when the run
// ends are allowed to finish, so a reinsert is not cut off half way.
const opTimeout = 10 * time.Second

// stats counts what one worker did.
type stats struct {
	done    [numOperations]int
	missing int // the target row had already gone
	errors  int
}

func (s *stats) add(o stats) {
	for i := range s.done {
		s.done[i] += o.done[i]
	}
	s.missing += o.missing
	s.errors += o.errors
}

// worker owns a set of product ids, so workers never fight over a row.
type worker struct {
	db              *pgxpool.Pool
	rand            *rand.Rand
	mix             mix
	descriptionSize int
	words           []string // descriptions use only these, if there are any
	ids             []int64
	stats           stats
}

// next picks an operation and, if it acts on a product, the index of its id. With
// no products to act on, it becomes an insert.
func (w *worker) next() (operation, int) {
	op := w.mix.pick(w.rand)
	if op == opDetails {
		return op, -1
	}
	if op == opInsert || len(w.ids) == 0 {
		return opInsert, -1
	}
	return op, w.rand.IntN(len(w.ids))
}

// forget removes the id at index i. Order does not matter.
func (w *worker) forget(i int) {
	last := len(w.ids) - 1
	w.ids[i] = w.ids[last]
	w.ids = w.ids[:last]
}

var errMissing = errors.New("row no longer exists")

// run performs one operation each time wait returns nil.
func (w *worker) run(ctx context.Context, wait func(context.Context) error) {
	for ctx.Err() == nil && wait(ctx) == nil {
		op, i := w.next()
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opTimeout)
		err := w.apply(opCtx, op, i)
		cancel()
		switch {
		case errors.Is(err, errMissing):
			w.stats.missing++
			w.forget(i)
		case err != nil:
			w.stats.errors++
			// Enough to diagnose without flooding the terminal.
			if w.stats.errors <= 5 {
				log.Printf("%s: %v", op, err)
			}
		default:
			w.stats.done[op]++
		}
	}
}

func (w *worker) apply(ctx context.Context, op operation, i int) error {
	switch op {
	case opInsert:
		id, err := w.insert(ctx)
		if err == nil {
			w.ids = append(w.ids, id)
		}
		return err
	case opUpdate:
		return w.update(ctx, w.ids[i])
	case opDelete:
		if err := w.delete(ctx, w.ids[i]); err != nil {
			return err
		}
		w.forget(i)
		return nil
	case opReinsert:
		// Two separate transactions, so the delete and the insert are both
		// real changes that a consumer has to order correctly.
		id := w.ids[i]
		if err := w.delete(ctx, id); err != nil {
			return err
		}
		if err := w.reinsert(ctx, id); err != nil {
			w.forget(i)
			return err
		}
		return nil
	case opDetails:
		return w.changeDetails(ctx)
	default:
		return fmt.Errorf("unknown operation %d", op)
	}
}

const insertColumns = `id, sku, name, description, category, brand, price, stock, attributes`

func (w *worker) insert(ctx context.Context) (int64, error) {
	var id int64
	err := w.db.QueryRow(ctx, `
		WITH next AS (SELECT nextval(pg_get_serial_sequence('products', 'id')) AS id)
		INSERT INTO products (`+insertColumns+`)
		SELECT id, 'SKU-' || id, $1, $2, $3, $4, $5::numeric, $6, $7::jsonb FROM next
		RETURNING id`, w.product()...).Scan(&id)
	return id, err
}

func (w *worker) reinsert(ctx context.Context, id int64) error {
	_, err := w.db.Exec(ctx, `
		INSERT INTO products (`+insertColumns+`)
		VALUES ($8::bigint, 'SKU-' || $8::bigint, $1, $2, $3, $4, $5::numeric, $6, $7::jsonb)`,
		append(w.product(), id)...)
	return err
}

func (w *worker) update(ctx context.Context, id int64) error {
	// Usually the description is left alone, which is the unchanged-TOAST case.
	var description *string
	if w.rand.IntN(10) == 0 {
		d := randomText(w.rand, w.descriptionSize, w.words)
		description = &d
	}
	return affectedOne(w.db.Exec(ctx, `
		UPDATE products
		SET price = $2::numeric, stock = $3, description = COALESCE($4, description), updated_at = now()
		WHERE id = $1`, id, w.price(), w.rand.IntN(1000), description))
}

func (w *worker) delete(ctx context.Context, id int64) error {
	return affectedOne(w.db.Exec(ctx, `DELETE FROM products WHERE id = $1`, id))
}

func (w *worker) changeDetails(ctx context.Context) error {
	k := kinds[w.rand.IntN(len(kinds))]
	code := choose(w.rand, k.codes)
	column, value := "name", choose(w.rand, adjectives)+" "+title(code)
	if w.rand.IntN(2) == 0 {
		column, value = "description", randomText(w.rand, 100, w.words)
	}
	err := affectedOne(w.db.Exec(ctx, `UPDATE `+k.table+` SET `+column+` = $2, updated_at = now() WHERE code = $1`, code, value))
	if errors.Is(err, errMissing) {
		return fmt.Errorf("%s: no row for %q", k.table, code)
	}
	return err
}

// createDetails adds the categories and brands that products will refer to. It
// leaves those alone that exist.
func createDetails(ctx context.Context, db *pgxpool.Pool) error {
	for _, k := range kinds {
		names := make([]string, len(k.codes))
		descriptions := make([]string, len(k.codes))
		for i, code := range k.codes {
			names[i], descriptions[i] = title(code), "Everything from "+title(code)
		}
		if _, err := db.Exec(ctx, `
			INSERT INTO `+k.table+` (code, name, description)
			SELECT * FROM unnest($1::text[], $2::text[], $3::text[])
			ON CONFLICT DO NOTHING`, k.codes, names, descriptions); err != nil {
			return fmt.Errorf("create %s: %w", k.table, err)
		}
	}
	return nil
}

func title(code string) string { return strings.ToUpper(code[:1]) + code[1:] }

func affectedOne(tag interface{ RowsAffected() int64 }, err error) error {
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return errMissing
	}
	return nil
}

var (
	categories = []string{"audio", "books", "cameras", "garden", "kitchen", "toys"}
	brands     = []string{"Acme", "Globex", "Initech", "Umbrella", "Hooli"}
	adjectives = []string{"Compact", "Classic", "Portable", "Deluxe", "Wireless", "Rugged"}
	nouns      = []string{"Speaker", "Lamp", "Kettle", "Backpack", "Monitor", "Notebook"}
	colours    = []string{"black", "white", "red", "blue", "green"}
)

// kinds are the tables that products refer to, with the codes in use.
var kinds = []struct {
	table string
	codes []string
}{
	{"categories", categories},
	{"brands", brands},
}

func choose(r *rand.Rand, from []string) string { return from[r.IntN(len(from))] }

// price returns a decimal string: money never goes through a float.
func (w *worker) price() string {
	cents := 100 + w.rand.IntN(100_000)
	return fmt.Sprintf("%d.%02d", cents/100, cents%100)
}

// product returns the values for $1..$7 of an insert.
func (w *worker) product() []any {
	attributes, _ := json.Marshal(map[string]any{ // cannot fail for these types
		"colour":    choose(w.rand, colours),
		"weight_g":  50 + w.rand.IntN(5000),
		"warranty":  w.rand.IntN(2) == 0,
		"rating_10": w.rand.IntN(11),
	})
	return []any{
		choose(w.rand, adjectives) + " " + choose(w.rand, nouns),
		randomText(w.rand, w.descriptionSize, w.words),
		choose(w.rand, categories),
		choose(w.rand, brands),
		w.price(),
		w.rand.IntN(1000),
		string(attributes),
	}
}

// randomText returns exactly n bytes of space-separated words, chosen from words
// or, if that is empty, made up on the spot.
func randomText(r *rand.Rand, n int, words []string) string {
	var b strings.Builder
	b.Grow(n + 16)
	for b.Len() < n {
		if len(words) > 0 {
			b.WriteString(choose(r, words))
		} else {
			b.WriteString(randomWord(r))
		}
		b.WriteByte(' ')
	}
	return b.String()[:n]
}

func randomWord(r *rand.Rand) string {
	word := make([]byte, 3+r.IntN(8))
	for i := range word {
		word[i] = byte('a' + r.IntN(26))
	}
	return string(word)
}

// vocabulary returns n words, the same ones in every run.
func vocabulary(n int) []string {
	r := rand.New(rand.NewPCG(0, 0))
	words := make([]string, n)
	for i := range words {
		words[i] = randomWord(r)
	}
	return words
}

// existingIDs returns up to limit ids already in the table, so that a run can
// update and delete rows left by earlier runs.
func existingIDs(ctx context.Context, db *pgxpool.Pool, limit int) ([]int64, error) {
	rows, err := db.Query(ctx, `SELECT id FROM products ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}
