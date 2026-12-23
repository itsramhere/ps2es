package cdc

import (
	"strings"
	"testing"
	"time"
)

// 2^53+1 is the first integer a float64 cannot hold.
const (
	key = `{"id":9007199254740993}`
	row = `{"id":9007199254740993,"sku":"S-1","name":"Lamp","description":"d","category":"toys",` +
		`"brand":"Acme","price":"10.10","currency":"USD","stock":7,"attributes":"{\"a\": 1}","active":true,` +
		`"created_at":"2026-01-02T03:04:05.123456Z","updated_at":"2026-01-02T03:04:06Z"}`
)

func event(op, before, after, lsn string) string {
	return `{"op":"` + op + `","before":` + before + `,"after":` + after + `,"source":{"lsn":` + lsn + `}}`
}

func TestParseUpserts(t *testing.T) {
	want := Row{
		ID: 9007199254740993, SKU: "S-1", Name: "Lamp", Description: "d", Category: "toys",
		Brand: "Acme", Price: "10.10", Currency: "USD", Stock: 7, Attributes: `{"a": 1}`, Active: true,
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 123456000, time.UTC),
		UpdatedAt: time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC),
	}
	for _, tt := range []struct {
		name, value string
		version     int64
	}{
		{"snapshot", event("r", "null", row, "500"), 1},
		{"snapshot without lsn", event("r", "null", row, "null"), 1},
		{"create", event("c", "null", row, "9007199254740995"), 9007199254740995},
		{"update", event("u", row, row, "501"), 501},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, ok, err := Parse([]byte(key), []byte(tt.value))
			if err != nil || !ok {
				t.Fatalf("ok=%t err=%v", ok, err)
			}
			if c.ID != want.ID || c.Version != tt.version {
				t.Errorf("id %d version %d, want %d and %d", c.ID, c.Version, want.ID, tt.version)
			}
			if c.Row == nil || *c.Row != want {
				t.Errorf("row %+v, want %+v", c.Row, want)
			}
		})
	}
}

func TestParseDelete(t *testing.T) {
	for _, before := range []string{row, "null", `{"id":9007199254740993,"sku":null}`} {
		c, ok, err := Parse([]byte(key), []byte(event("d", before, "null", "502")))
		if err != nil || !ok {
			t.Fatalf("before %s: ok=%t err=%v", before, ok, err)
		}
		if want := (Change{ID: 9007199254740993, Version: 502}); c != want {
			t.Errorf("before %s: got %+v, want %+v", before, c, want)
		}
	}
}

// A snapshot row was read at ts_ms, not committed then.
func TestParseCommitTime(t *testing.T) {
	committed := time.UnixMilli(1767323045123)
	for op, want := range map[string]time.Time{"c": committed, "u": committed, "d": committed, "r": {}} {
		value := event(op, row, row, `500,"ts_ms":1767323045123`)
		c, ok, err := Parse([]byte(key), []byte(value))
		if err != nil || !ok || !c.Committed.Equal(want) {
			t.Errorf("op %s: committed %v ok=%t err=%v, want %v", op, c.Committed, ok, err, want)
		}
	}
}

func TestParseSkipsTombstone(t *testing.T) {
	if _, ok, err := Parse([]byte(key), nil); ok || err != nil {
		t.Errorf("ok=%t err=%v, want neither a change nor an error", ok, err)
	}
}

func TestParsePermanentErrors(t *testing.T) {
	with := func(old, new string) string {
		if !strings.Contains(row, old) {
			t.Fatalf("%q is not in the row", old)
		}
		return event("u", "null", strings.Replace(row, old, new, 1), "500")
	}
	good := event("u", "null", row, "500")
	for _, tt := range []struct{ name, key, value string }{
		{"empty value", key, ""},
		{"value is not JSON", key, "{oops"},
		{"value is JSON null", key, "null"},
		{"key is not JSON", "oops", good},
		{"no key", "", good},
		{"key without id", `{}`, good},
		{"key id is a string", `{"id":"1"}`, good},
		{"key id does not match row", `{"id":9007199254740992}`, good},
		{"key id does not match deleted row", `{"id":1}`, event("d", row, "null", "500")},
		{"unknown op", key, event("x", "null", row, "500")},
		{"no op", key, `{"after":` + row + `,"source":{"lsn":5}}`},
		{"create without after", key, event("c", "null", "null", "500")},
		{"update without after", key, event("u", row, "null", "500")},
		{"snapshot without after", key, event("r", "null", "null", "500")},
		{"after field absent", key, `{"op":"u","source":{"lsn":5}}`},
		{"no lsn", key, `{"op":"u","after":` + row + `,"source":{}}`},
		{"zero lsn", key, event("c", "null", row, "0")},
		{"negative lsn", key, event("u", "null", row, "-1")},
		{"zero lsn on delete", key, event("d", row, "null", "0")},
		{"fractional lsn", key, event("u", "null", row, "1.5")},
		{"unavailable description", key, with(`"description":"d"`, `"description":"__debezium_unavailable_value"`)},
		{"unavailable attributes", key, with(`"{\"a\": 1}"`, `"__debezium_unavailable_value"`)},
		{"missing column", key, with(`"price":"10.10",`, ``)},
		{"null column", key, with(`"name":"Lamp"`, `"name":null`)},
		{"wrong type", key, with(`"stock":7`, `"stock":"seven"`)},
		{"bad timestamp", key, with(`2026-01-02T03:04:06Z`, `yesterday`)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if c, ok, err := Parse([]byte(tt.key), []byte(tt.value)); err == nil || ok {
				t.Errorf("got %+v ok=%t, want an error", c, ok)
			}
		})
	}
}

func TestParseReference(t *testing.T) {
	const key = `{"code":"t\u00f6ys \"&\""}`
	for _, tt := range []struct {
		value   string
		updated bool
	}{
		{`{"op":"u","before":null,"after":{"code":"ignored"}}`, true},
		{`{"op":"c","after":{}}`, false},
		{`{"op":"d","before":{}}`, false},
		{`{"op":"r","after":{}}`, false},
	} {
		code, updated, err := ParseReference([]byte(key), []byte(tt.value))
		if err != nil || code != `töys "&"` || updated != tt.updated {
			t.Errorf("%s: got %q %t %v, want updated=%t", tt.value, code, updated, err, tt.updated)
		}
	}
	if _, updated, err := ParseReference([]byte(key), nil); updated || err != nil {
		t.Errorf("tombstone: updated=%t err=%v, want neither", updated, err)
	}
	for _, code := range []string{``, `{"code":""}`} {
		if got, _, err := ParseReference([]byte(code), []byte(`{"op":"u"}`)); (err == nil) != (code != "") || got != "" {
			t.Errorf("key %q: got %q, %v; only an empty code is one", code, got, err)
		}
	}
	for _, tt := range []struct{ key, value string }{
		{"oops", `{"op":"u"}`},
		{`{"id":1}`, `{"op":"u"}`},
		{`{"code":null}`, `{"op":"u"}`},
		{`{"code":1}`, `{"op":"u"}`},
		{`{"code":"a\u0000b"}`, `{"op":"u"}`},
		{key, ""},
		{key, "{oops"},
		{key, "null"},
		{key, `{"op":"x"}`},
	} {
		if code, updated, err := ParseReference([]byte(tt.key), []byte(tt.value)); err == nil {
			t.Errorf("%s = %s: got %q %t, want an error", tt.key, tt.value, code, updated)
		}
	}
}
