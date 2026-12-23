package reconcile

import (
	"reflect"
	"testing"

	"elastic-proj/internal/products"
)

const product = `{"id":7,"name":"Lamp","price":"1.10","attributes":{"n":9007199254740993,"f":1.10}}`

func doc(version int64, source string) document {
	return document{found: true, version: version, source: []byte(source)}
}

func TestCompare(t *testing.T) {
	version := products.Version{Product: 1, Category: 2, Brand: 3}
	live := products.Row{ID: 7, Version: version, Document: []byte(product)}
	for name, c := range map[string]struct {
		row    products.Row
		doc    document
		want   Class
		fields []string
	}{
		"same content, other layout": {live, doc(1, `{"price": "1.10", "attributes": {"f":1.10, "n":9007199254740993}, "name":"Lamp", "id":7}`), InSync, nil},
		"no document":                {live, document{}, Missing, nil},
		"tombstone over a row":       {live, doc(1, `{"id":7,"deleted":true}`), Tombstoned, nil},
		"large integer off by one":   {live, doc(1, `{"id":7,"name":"Lamp","price":"1.10","attributes":{"n":9007199254740992,"f":1.10}}`), Stale, []string{"attributes"}},
		"other row's id":             {live, doc(1, `{"id":8,"name":"Lamp","price":"1.10","attributes":{"n":9007199254740993,"f":1.10}}`), Stale, []string{"id"}},
		"price as a number, absent and extra fields": {live, doc(1, `{"id":7,"price":1.10,"attributes":{"n":9007199254740993,"f":1.10},"deleted":false}`), Stale,
			[]string{"deleted", "name", "price"}},
		"row that has no valid document": {products.Row{ID: 7, Version: version}, doc(1, product), Stale, nil},
		"deleted row":                    {products.Row{}, doc(1, `{"id":7,"deleted":true}`), InSync, nil},
		"never existed":                  {products.Row{}, document{}, InSync, nil},
		"live document without a row":    {products.Row{}, doc(1, product), Orphan, nil},
	} {
		got, fields, err := compare(c.row, c.doc)
		if err != nil || got != c.want || !reflect.DeepEqual(fields, c.fields) {
			t.Errorf("%s: got %v %v %v, want %v %v", name, got, fields, err, c.want, c.fields)
		}
	}
}

func TestJudge(t *testing.T) {
	// Rows written by transaction 5, except for one of them.
	five := products.Version{Product: 5, Category: 5, Brand: 5}
	product6, category6, brand6 := five, five, five
	product6.Product, category6.Category, brand6.Brand = 6, 6, 6
	absent := products.Version{}
	live := func(v products.Version) products.Row {
		return products.Row{ID: 7, Version: v, Document: []byte(product)}
	}
	const old = `{"id":7,"name":"Old"}`
	// The pipeline settled at log position 100, and the log is at 200 now.
	for name, c := range map[string]struct {
		before products.Version
		row    products.Row
		doc    document
		want   Class
	}{
		"same row version, old document":           {five, live(five), doc(100, old), Stale},
		"same row version, no document":            {five, live(five), document{}, Missing},
		"absent both times, live document":         {absent, products.Row{}, doc(100, product), Orphan},
		"updated meanwhile":                        {five, live(product6), doc(100, old), Unsettled},
		"category changed meanwhile":               {five, live(category6), doc(100, old), Unsettled},
		"brand changed meanwhile":                  {five, live(brand6), doc(100, old), Unsettled},
		"inserted meanwhile":                       {absent, live(product6), document{}, Unsettled},
		"deleted meanwhile":                        {five, products.Row{}, doc(100, product), Unsettled},
		"inserted and deleted meanwhile":           {absent, products.Row{}, doc(101, product), Unsettled},
		"updated meanwhile and already indexed":    {five, live(product6), doc(150, product), InSync},
		"content matches but no event can beat it": {five, live(five), doc(201, product), VersionAhead},
		"orphan that no event can beat":            {absent, products.Row{}, doc(201, product), VersionAhead},
	} {
		got, _, err := judge(observation{before: c.before, settled: 100, doc: c.doc, row: c.row, now: 200})
		if err != nil || got != c.want {
			t.Errorf("%s: got %v %v, want %v", name, got, err, c.want)
		}
	}
}

func TestRowID(t *testing.T) {
	for docID, want := range map[string]int64{"0": 0, "-3": -3, "9223372036854775807": 9223372036854775807} {
		if id, ok := rowID(docID); !ok || id != want {
			t.Errorf("%q: got %d %t", docID, id, ok)
		}
	}
	for _, docID := range []string{"", "abc", "007", "+7", "7.0", " 7", "9223372036854775808"} {
		if id, ok := rowID(docID); ok {
			t.Errorf("%q was taken for row %d", docID, id)
		}
	}
}
