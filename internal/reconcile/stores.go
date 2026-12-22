package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"elastic-proj/internal/cdc"
	"elastic-proj/internal/transform"
)

// answerTimeout bounds one Elasticsearch call with its retries. It is longer
// than the minute Elasticsearch itself waits for an unavailable shard.
const answerTimeout = 2 * time.Minute

// currency has no cast: one to text would drop the padding of char(3), which
// change events and so documents keep.
const selectRows = `
	SELECT xmin, id, sku, name, description, category, brand, price::text, currency,
	       stock, attributes::text, active, created_at, updated_at
	FROM products `

func (r *reconciler) queryRows(ctx context.Context, where string, args ...any) ([]row, error) {
	rows, err := r.db.Query(ctx, selectRows+where, args...)
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	found, err := pgx.CollectRows(rows, func(rows pgx.CollectableRow) (row, error) {
		var xmin uint32
		var p cdc.Row
		var created, updated pgtype.Timestamptz
		err := rows.Scan(&xmin, &p.ID, &p.SKU, &p.Name, &p.Description, &p.Category, &p.Brand, &p.Price, &p.Currency,
			&p.Stock, &p.Attributes, &p.Active, &created, &updated)
		if err != nil {
			return row{}, err
		}
		result := row{id: p.ID, xmin: xmin}
		if created.InfinityModifier != pgtype.Finite || updated.InfinityModifier != pgtype.Finite {
			return result, nil
		}
		p.CreatedAt, p.UpdatedAt = created.Time, updated.Time
		if want, err := transform.Document(p); err == nil {
			result.want = want
		}
		return result, nil
	})
	if err != nil {
		return nil, fmt.Errorf("read rows: %w", err)
	}
	return found, nil
}

// rowsByID leaves out ids that have no row.
func (r *reconciler) rowsByID(ctx context.Context, ids []int64) (map[int64]row, error) {
	found, err := r.queryRows(ctx, `WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]row, len(found))
	for _, row := range found {
		byID[row.id] = row
	}
	return byID, nil
}

// addXmins records the xmin of each row that exists.
func (r *reconciler) addXmins(ctx context.Context, ids []int64, xmins map[int64]uint32) error {
	rows, err := r.db.Query(ctx, `SELECT id, xmin FROM products WHERE id = ANY($1)`, ids)
	if err != nil {
		return fmt.Errorf("read row versions: %w", err)
	}
	var id int64
	var xmin uint32
	if _, err := pgx.ForEachRow(rows, []any{&id, &xmin}, func() error {
		xmins[id] = xmin
		return nil
	}); err != nil {
		return fmt.Errorf("read row versions: %w", err)
	}
	return nil
}

func (r *reconciler) logPosition(ctx context.Context) (int64, error) {
	var lsn int64
	err := r.db.QueryRow(ctx, `SELECT (pg_current_wal_lsn() - '0/0')::bigint`).Scan(&lsn)
	if err != nil {
		return 0, fmt.Errorf("read log position: %w", err)
	}
	return lsn, nil
}

// touch updates rows without changing them, so that each emits a new event. A
// locked row is left out: whoever holds it is probably about to change it, and
// waiting could block or deadlock the application.
func (r *reconciler) touch(ctx context.Context, ids []int64) error {
	_, err := r.db.Exec(ctx, `
		UPDATE products SET id = id
		WHERE id IN (SELECT id FROM products WHERE id = ANY($1) FOR NO KEY UPDATE SKIP LOCKED)`, ids)
	if err != nil {
		return fmt.Errorf("touch rows: %w", err)
	}
	return nil
}

// call sends one request to Elasticsearch and decodes a successful answer.
func (r *reconciler) call(ctx context.Context, method, path string, body, answer any) error {
	var encoded []byte
	if body != nil {
		var err error
		if encoded, err = json.Marshal(body); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	status, response, err := r.es.Do(ctx, method, path, encoded)
	if err != nil {
		return fmt.Errorf("elasticsearch %s %s: %w", method, path, err)
	}
	if status != http.StatusOK {
		return fmt.Errorf("elasticsearch %s %s: status %d: %.500s", method, path, status, response)
	}
	if answer == nil {
		return nil
	}
	if err := json.Unmarshal(response, answer); err != nil {
		return fmt.Errorf("decode answer to %s %s: %w", method, path, err)
	}
	return nil
}

// documents reads the newest version of each document, searchable or not. An
// absent one is the zero document.
func (r *reconciler) documents(ctx context.Context, ids []int64) (map[int64]document, error) {
	docs := make(map[int64]document, len(ids))
	if len(ids) == 0 {
		return docs, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = strconv.FormatInt(id, 10)
	}
	var answer struct {
		Docs []struct {
			Found   bool            `json:"found"`
			Version int64           `json:"_version"`
			Source  json.RawMessage `json:"_source"`
			Error   json.RawMessage `json:"error"`
		} `json:"docs"`
	}
	if err := r.call(ctx, http.MethodPost, "/"+r.cfg.Index+"/_mget", map[string]any{"ids": keys}, &answer); err != nil {
		return nil, err
	}
	if len(answer.Docs) != len(ids) {
		return nil, fmt.Errorf("elasticsearch returned %d documents for %d ids", len(answer.Docs), len(ids))
	}
	for i, d := range answer.Docs { // in the order of the request
		if d.Error != nil {
			return nil, fmt.Errorf("read document %d of index %s: %.500s", ids[i], r.cfg.Index, d.Error)
		}
		if d.Found {
			docs[ids[i]] = document{found: true, version: d.Version, source: d.Source}
		}
	}
	return docs, nil
}

// eachPageOfRows calls visit with all rows in primary key order.
func (r *reconciler) eachPageOfRows(ctx context.Context, visit func([]row) error) error {
	for first := int64(math.MinInt64); ; {
		page, err := r.queryRows(ctx, `WHERE id >= $1 ORDER BY id LIMIT $2`, first, r.cfg.PageSize)
		if err != nil {
			return err
		}
		if err := visit(page); err != nil {
			return err
		}
		if len(page) < r.cfg.PageSize || page[len(page)-1].id == math.MaxInt64 {
			return nil
		}
		first = page[len(page)-1].id + 1
	}
}

// eachPageOfLiveIDs calls visit with the _id of every document that is not a
// tombstone, as of now.
func (r *reconciler) eachPageOfLiveIDs(ctx context.Context, visit func([]string) error) (err error) {
	const keepAlive = "5m" // renewed by every page
	if err := r.call(ctx, http.MethodPost, "/"+r.cfg.Index+"/_refresh", nil, nil); err != nil {
		return err
	}
	var pit struct {
		ID string `json:"id"`
	}
	if err := r.call(ctx, http.MethodPost, "/"+r.cfg.Index+"/_pit?keep_alive="+keepAlive, nil, &pit); err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err = errors.Join(err, r.call(ctx, http.MethodDelete, "/_pit", pit, nil))
	}()

	search := map[string]any{
		"size":             r.cfg.PageSize,
		"query":            map[string]any{"bool": map[string]any{"must_not": map[string]any{"term": map[string]any{"deleted": true}}}},
		"sort":             []string{"_shard_doc"},
		"_source":          false,
		"track_total_hits": false,
	}
	for {
		search["pit"] = map[string]any{"id": pit.ID, "keep_alive": keepAlive}
		var answer struct {
			PIT  string `json:"pit_id"`
			Hits struct {
				Hits []struct {
					ID   string          `json:"_id"`
					Sort json.RawMessage `json:"sort"`
				} `json:"hits"`
			} `json:"hits"`
		}
		// Without the parameter, a failed shard would only shorten the list.
		if err := r.call(ctx, http.MethodPost, "/_search?allow_partial_search_results=false", search, &answer); err != nil {
			return err
		}
		pit.ID = answer.PIT
		hits := answer.Hits.Hits
		ids := make([]string, len(hits))
		for i, h := range hits {
			ids[i] = h.ID
		}
		if err := visit(ids); err != nil {
			return err
		}
		if len(hits) < r.cfg.PageSize {
			return nil
		}
		search["search_after"] = slices.Clone(hits[len(hits)-1].Sort)
	}
}

// rowID returns the row id behind a document _id. ok is false if the pipeline
// could not have written that _id, for example "abc" or "007".
func rowID(docID string) (id int64, ok bool) {
	id, err := strconv.ParseInt(docID, 10, 64)
	return id, err == nil && strconv.FormatInt(id, 10) == docID
}
