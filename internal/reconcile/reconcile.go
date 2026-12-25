// Package reconcile compares the products table with its Elasticsearch index
// and repairs the documents that differ.
//
// It first reads both stores to find suspects, then confirms each one, because
// a change that is still on its way looks just like damage.
package reconcile

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
	"elastic-proj/internal/products"
	"elastic-proj/internal/transform"
)

const (
	// maxRounds limits how often a suspect that keeps changing is looked at.
	maxRounds = 3

	// touchBatch is how many rows one repair transaction locks.
	touchBatch = 100
)

// Defaults for Config.
const (
	PageSize      = 500
	SettleTimeout = 30 * time.Second
)

// MinSettleTimeout leaves time for Debezium's heartbeat, which comes every 5 seconds. On
// a quiet table, nothing else makes progress.
const MinSettleTimeout = 10 * time.Second

type Config struct {
	Index, Topic, Group, Slot string

	PageSize      int           // rows or documents read at once
	SettleTimeout time.Duration // longest wait without progress
	Repair        bool
}

// Finding is one confirmed difference.
type Finding struct {
	ID     string // the document's _id
	Class  Class
	Fields []string // that differ, for a stale document

	version int64
}

type Report struct {
	Rows, Documents int // checked; documents are live ones
	Found           []Finding
	Repaired        int
	Remaining       []Finding // confirmed again after the repair, or all of Found without one
	Unsettled       []int64   // rows that changed too often to judge
}

type reconciler struct {
	cfg   Config
	db    *pgx.Conn
	kafka *kadm.Client
	es    *esbulk.Client
}

// Run checks every row and every live document. An error means that no
// conclusion was possible; the report then holds only what was checked. Unless
// cfg.Repair is set, it changes neither store.
func Run(ctx context.Context, cfg Config, db *pgx.Conn, kafka *kadm.Client, es *esbulk.Client) (Report, error) {
	r := &reconciler{cfg: cfg, db: db, kafka: kafka, es: es}
	var report Report
	suspects, err := r.scan(ctx, &report)
	if err != nil {
		return report, err
	}
	found, unsettled, err := r.confirm(ctx, suspects)
	if err != nil {
		return report, fmt.Errorf("%d possible differences could not be confirmed, nothing was repaired: %w", len(suspects), err)
	}
	report.Found = append(report.Found, found...)
	report.Unsettled = unsettled
	if !cfg.Repair {
		report.Remaining = report.Found
		return report, nil
	}

	var broken []int64
	for _, f := range report.Found {
		if f.Class == ForeignID || f.Class == VersionAhead {
			report.Remaining = append(report.Remaining, f)
			continue
		}
		id, _ := rowID(f.ID)
		broken = append(broken, id)
	}
	if len(broken) == 0 {
		return report, nil
	}
	if err := r.repair(ctx, found); err != nil {
		return report, err
	}
	remaining, unsettled, err := r.confirm(ctx, broken)
	if err != nil {
		return report, fmt.Errorf("the repair of %d documents could not be confirmed: %w", len(broken), err)
	}
	report.Repaired = len(broken) - len(remaining) - len(unsettled)
	report.Remaining = append(report.Remaining, remaining...)
	report.Unsettled = append(report.Unsettled, unsettled...)
	return report, nil
}

// scan reads both stores once. It returns the ids that need confirmation and
// adds documents with a foreign _id to the report, since those need none.
func (r *reconciler) scan(ctx context.Context, report *Report) ([]int64, error) {
	var suspects []int64
	err := products.EachPage(ctx, r.db, r.cfg.PageSize, func(page []products.Row) error {
		report.Rows += len(page)
		ids := make([]int64, len(page))
		for i, row := range page {
			ids[i] = row.ID
		}
		docs, err := r.documents(ctx, ids)
		if err != nil {
			return err
		}
		now, err := r.logPosition(ctx)
		if err != nil {
			return err
		}
		for _, row := range page {
			doc := docs[row.ID]
			class, _, err := compare(row, doc)
			if err != nil {
				return fmt.Errorf("document %d: %w", row.ID, err)
			}
			if class != InSync || doc.version > now {
				suspects = append(suspects, row.ID)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	err = r.eachPageOfLiveIDs(ctx, func(page []string) error {
		report.Documents += len(page)
		var ids []int64
		for _, docID := range page {
			if id, ok := rowID(docID); ok {
				ids = append(ids, id)
			} else {
				report.Found = append(report.Found, Finding{ID: docID, Class: ForeignID})
			}
		}
		versions, err := products.Versions(ctx, r.db, ids)
		if err != nil {
			return err
		}
		for _, id := range ids {
			if !versions[id].Exists() {
				suspects = append(suspects, id)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(suspects)
	return slices.Compact(suspects), nil
}

// confirm separates real differences from changes that are still on their way.
// It returns the ids it could not decide on as unsettled.
func (r *reconciler) confirm(ctx context.Context, ids []int64) (found []Finding, unsettled []int64, err error) {
	for round := 0; round < maxRounds && len(ids) > 0; round++ {
		// The order of these reads is what makes judge correct.
		before := map[int64]products.Version{}
		for chunk := range slices.Chunk(ids, r.cfg.PageSize) {
			versions, err := products.Versions(ctx, r.db, chunk)
			if err != nil {
				return nil, nil, err
			}
			maps.Copy(before, versions)
		}
		settled, err := r.logPosition(ctx)
		if err != nil {
			return nil, nil, err
		}
		if err := r.settle(ctx, settled); err != nil {
			return nil, nil, err
		}

		var again []int64
		for chunk := range slices.Chunk(ids, r.cfg.PageSize) {
			if err := r.findMember(ctx); err != nil {
				return nil, nil, err
			}
			docs, err := r.documents(ctx, chunk)
			if err != nil {
				return nil, nil, err
			}
			rows, err := products.ByID(ctx, r.db, chunk)
			if err != nil {
				return nil, nil, err
			}
			now, err := r.logPosition(ctx)
			if err != nil {
				return nil, nil, err
			}
			for _, id := range chunk {
				doc := docs[id]
				class, fields, err := judge(observation{before[id], settled, doc, rows[id], now})
				switch {
				case err != nil:
					return nil, nil, fmt.Errorf("document %d: %w", id, err)
				case class == InSync:
				case class == Unsettled:
					again = append(again, id)
				default:
					found = append(found, Finding{strconv.FormatInt(id, 10), class, fields, doc.version})
				}
			}
		}
		ids = again
	}
	return found, ids, nil
}

// repair never writes product data to the index. For a row it causes a new
// event, which the indexer handles like any other. For an orphan it writes a
// tombstone one version up: any real event is far higher and still wins, and if
// one was already indexed, Elasticsearch refuses the tombstone.
func (r *reconciler) repair(ctx context.Context, found []Finding) error {
	if err := r.checkIndexerRuns(ctx); err != nil {
		return err
	}
	var rows []int64
	var tombstones []esbulk.Op
	for _, f := range found {
		id, _ := rowID(f.ID)
		switch f.Class {
		case Missing, Tombstoned, Stale:
			rows = append(rows, id)
		case Orphan:
			tombstones = append(tombstones, esbulk.Op{ID: f.ID, Version: f.version + 1, Source: transform.Deleted(id)})
		}
	}
	for batch := range slices.Chunk(rows, touchBatch) {
		if err := r.awaitRoom(ctx); err != nil {
			return fmt.Errorf("the repair stopped early and can be run again: %w", err)
		}
		// A locked row is probably about to change anyway.
		if _, err := products.Touch(ctx, r.db, batch); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	if _, err := r.es.Write(ctx, r.cfg.Index, tombstones); err != nil {
		return fmt.Errorf("write tombstones: %w", err)
	}
	return nil
}

// checkIndexerRuns refuses a repair that nothing would carry out.
func (r *reconciler) checkIndexerRuns(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.SettleTimeout)
	defer cancel()
	running, err := pipeline.IndexerRuns(ctx, r.kafka, r.cfg.Group)
	if err != nil {
		return err
	}
	if !running {
		return fmt.Errorf("nothing was repaired: a repair needs an indexer, and none is running in consumer group %s", r.cfg.Group)
	}
	return nil
}
