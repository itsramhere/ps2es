// Package cdc parses Debezium change events for the products table and for the
// tables of categories and brands.
package cdc

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Row is one products row. Money and jsonb stay as the text Postgres produced.
type Row struct {
	ID          int64     `json:"id"`
	SKU         string    `json:"sku"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Category    string    `json:"category"`
	Brand       string    `json:"brand"`
	Price       string    `json:"price"`
	Currency    string    `json:"currency"`
	Stock       int32     `json:"stock"`
	Attributes  string    `json:"attributes"`
	Active      bool      `json:"active"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Every column is NOT NULL, so an absent or null one means a malformed event.
var columns = []string{
	"id", "sku", "name", "description", "category", "brand", "price", "currency",
	"stock", "attributes", "active", "created_at", "updated_at",
}

// Change is the state of one row after one committed change.
type Change struct {
	ID      int64
	Version int64 // orders the changes to one row
	Row     *Row  // nil if the row was deleted

	// Committed is when Postgres committed the change, to the millisecond. It is
	// zero for a snapshot row, and where the event does not tell.
	Committed time.Time
}

// SnapshotVersion is the version of a row that was read from the table and not
// from a change. It is lower than any LSN, so a live change always beats such a
// row, whichever arrives first.
const SnapshotVersion = 1

// unavailable is what Debezium sends in place of an unchanged TOASTed value
// that Postgres did not log.
const unavailable = "__debezium_unavailable_value"

type envelope struct {
	Op     string          `json:"op"`
	Before json.RawMessage `json:"before"`
	After  json.RawMessage `json:"after"`
	Source struct {
		LSN         int64 `json:"lsn"`
		CommittedMS int64 `json:"ts_ms"`
	} `json:"source"`
}

// Parse decodes one Kafka record. ok is false for a tombstone, which carries no
// change. An error is permanent: parsing the same record again cannot succeed.
func Parse(key, value []byte) (c Change, ok bool, err error) {
	if value == nil {
		return Change{}, false, nil
	}
	c, err = parse(key, value)
	return c, err == nil, err
}

func parse(key, value []byte) (Change, error) {
	id, err := parseID(key)
	if err != nil {
		return Change{}, fmt.Errorf("key: %w", err)
	}
	var e envelope
	if err := json.Unmarshal(value, &e); err != nil {
		return Change{}, fmt.Errorf("value: %w", err)
	}
	v, err := version(e.Op, e.Source.LSN)
	if err != nil {
		return Change{}, err
	}
	c := Change{ID: id, Version: v}
	if e.Op != "r" && e.Source.CommittedMS > 0 {
		c.Committed = time.UnixMilli(e.Source.CommittedMS)
	}

	image := e.After
	if e.Op == "d" {
		image = e.Before
	}
	if absent(image) {
		if e.Op == "d" {
			return c, nil // the key is enough
		}
		return Change{}, fmt.Errorf("op %q has no after", e.Op)
	}
	rowID, err := parseID(image)
	if err != nil {
		return Change{}, fmt.Errorf("row: %w", err)
	}
	if rowID != id {
		return Change{}, fmt.Errorf("key id %d does not match row id %d", id, rowID)
	}
	if e.Op != "d" {
		if c.Row, err = parseRow(image); err != nil {
			return Change{}, fmt.Errorf("after: %w", err)
		}
	}
	return c, nil
}

// ParseReference decodes one Kafka record of the categories or brands. It returns
// the code of the row and whether the row was updated, not created, deleted or
// read by a snapshot. An error is permanent.
func ParseReference(key, value []byte) (code string, updated bool, err error) {
	var k struct {
		Code *string `json:"code"`
	}
	if err := json.Unmarshal(key, &k); err != nil {
		return "", false, fmt.Errorf("key: %w", err)
	}
	// Postgres refuses a zero byte, so no code has one.
	if k.Code == nil || strings.ContainsRune(*k.Code, 0) {
		return "", false, errors.New("key: no valid code")
	}
	if value == nil {
		return *k.Code, false, nil // a tombstone
	}
	var e envelope
	if err := json.Unmarshal(value, &e); err != nil {
		return "", false, fmt.Errorf("value: %w", err)
	}
	switch e.Op {
	case "u":
		return *k.Code, true, nil
	case "c", "d", "r":
		return *k.Code, false, nil
	default:
		return "", false, fmt.Errorf("unknown op %q", e.Op)
	}
}

// version decides how changes are ordered.
func version(op string, lsn int64) (int64, error) {
	switch op {
	case "r":
		return SnapshotVersion, nil
	case "c", "u", "d":
		if lsn <= 0 {
			return 0, fmt.Errorf("op %q has source.lsn %d, want a positive one", op, lsn)
		}
		return lsn, nil
	default:
		return 0, fmt.Errorf("unknown op %q", op)
	}
}

func parseID(data []byte) (int64, error) {
	var v struct {
		ID *int64 `json:"id"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return 0, err
	}
	if v.ID == nil {
		return 0, errors.New("no id")
	}
	return *v.ID, nil
}

func parseRow(data []byte) (*Row, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for _, name := range columns {
		switch {
		case absent(fields[name]):
			return nil, fmt.Errorf("column %s is missing", name)
		case string(fields[name]) == `"`+unavailable+`"`:
			return nil, fmt.Errorf("column %s is %s", name, unavailable)
		}
	}
	var row Row
	if err := json.Unmarshal(data, &row); err != nil {
		return nil, err
	}
	return &row, nil
}

func absent(raw json.RawMessage) bool {
	return len(raw) == 0 || string(raw) == "null"
}
