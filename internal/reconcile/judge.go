package reconcile

import (
	"bytes"
	"encoding/json"
	"reflect"
	"slices"
)

// Class says how a document relates to its row.
type Class int

const (
	InSync       Class = iota
	Unsettled          // they differ, but a change may still be on its way
	Missing            // the row has no document
	Tombstoned         // the row exists, the document says it was deleted
	Stale              // the document differs from the row
	Orphan             // a live document has no row
	ForeignID          // the document's _id is not one the pipeline writes
	VersionAhead       // no event can overwrite the document
)

var classNames = [...]string{
	"in-sync", "unsettled", "missing", "tombstoned", "stale", "orphan", "foreign-id", "version-ahead",
}

func (c Class) String() string { return classNames[c] }

// row is one version of a products row. The zero row is an absent one:
// Postgres never uses 0 as a transaction id.
type row struct {
	id   int64
	xmin uint32 // the transaction that wrote this version
	want []byte // the document it should have, nil if it cannot have one
}

// document is what the index holds under one _id.
type document struct {
	found   bool
	version int64
	source  []byte
}

// compare returns InSync or the kind of difference, and for a stale document
// the names of the fields that differ.
func compare(r row, d document) (Class, []string, error) {
	var got map[string]any
	if d.found {
		var err error
		if got, err = decode(d.source); err != nil {
			return 0, nil, err
		}
	}
	live := d.found && got["deleted"] != true
	switch {
	case r.xmin == 0 && live:
		return Orphan, nil, nil
	case r.xmin == 0:
		return InSync, nil, nil
	case !d.found:
		return Missing, nil, nil
	case !live:
		return Tombstoned, nil, nil
	case r.want == nil:
		return Stale, nil, nil
	}
	want, err := decode(r.want)
	if err != nil {
		return 0, nil, err
	}
	var fields []string
	for name, value := range want {
		if other, ok := got[name]; !ok || !reflect.DeepEqual(value, other) {
			fields = append(fields, name)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			fields = append(fields, name)
		}
	}
	if len(fields) == 0 {
		return InSync, nil, nil
	}
	slices.Sort(fields)
	return Stale, fields, nil
}

// decode keeps numbers as text, so that none is rounded.
func decode(data []byte) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var v map[string]any
	err := d.Decode(&v)
	return v, err
}

// observation is what one round of confirmation saw of one id, in this order.
type observation struct {
	before  uint32 // the row's xmin, 0 if absent
	settled int64  // log position by which every earlier change is in the index
	doc     document
	row     row
	now     int64 // log position after reading doc
}

// judge decides whether a difference is real. It is if the row did not change
// while the pipeline settled and the document does not hold a later change.
// Otherwise the difference may be a change on its way.
func judge(o observation) (Class, []string, error) {
	if o.doc.version > o.now {
		return VersionAhead, nil, nil
	}
	class, fields, err := compare(o.row, o.doc)
	if err != nil || class == InSync {
		return class, nil, err
	}
	// The version matters when the row is absent both times: it may have been
	// inserted and deleted in between.
	if o.before != o.row.xmin || o.doc.version > o.settled {
		return Unsettled, nil, nil
	}
	return class, fields, nil
}
