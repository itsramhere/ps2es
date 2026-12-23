package transform

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"elastic-proj/internal/cdc"
)

func decode(t *testing.T, data []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatalf("%v in %s", err, data)
	}
	return v
}

func TestDocument(t *testing.T) {
	got, err := Document(cdc.Row{
		ID: 9007199254740993, SKU: "S-1", Name: "Lamp <b>", Description: "line\nbreak", Category: "toys",
		Brand: "Acme", Price: "9999999999.90", Currency: "USD", Stock: 7,
		Attributes: "{\"big\": 9007199254740993,\n \"tags\": [\"x\"], \"in\": {\"a\": 1.10}}",
		CreatedAt:  time.Date(2026, 1, 2, 5, 4, 5, 123456000, time.FixedZone("", 2*60*60)),
		UpdatedAt:  time.Date(2026, 1, 2, 3, 4, 6, 0, time.UTC),
	}, &Details{Name: "Toys \"&\" games", Description: "For\nplay"}, &Details{Name: "Acme"})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"id":9007199254740993,"sku":"S-1","name":"Lamp <b>","description":"line\nbreak",
		"category":"toys","brand":"Acme",
		"category_details":{"name":"Toys \"&\" games","description":"For\nplay"},
		"brand_details":{"name":"Acme","description":""},"price":"9999999999.90","currency":"USD","stock":7,
		"attributes":{"big":9007199254740993,"tags":["x"],"in":{"a":1.10}},"active":false,
		"created_at":"2026-01-02T03:04:05.123456Z","updated_at":"2026-01-02T03:04:06Z"}`
	if !reflect.DeepEqual(decode(t, got), decode(t, []byte(want))) {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if bytes.ContainsRune(got, '\n') {
		t.Error("the document spans lines, which a bulk request does not allow")
	}
}

func TestDocumentWithoutDetails(t *testing.T) {
	got, err := Document(cdc.Row{ID: 1, Category: "toys", Brand: "Acme", Attributes: "{}"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	fields := decode(t, got).(map[string]any)
	for _, name := range []string{"category_details", "brand_details"} {
		if value, found := fields[name]; found {
			t.Errorf("%s is %v, want no such field", name, value)
		}
	}
	if fields["category"] != "toys" || fields["brand"] != "Acme" {
		t.Errorf("category %v and brand %v, want the codes", fields["category"], fields["brand"])
	}
}

func TestDocumentRejectsBadAttributes(t *testing.T) {
	for _, attributes := range []string{"", "{oops", "{} {}"} {
		if doc, err := Document(cdc.Row{ID: 1, Attributes: attributes}, nil, nil); err == nil {
			t.Errorf("attributes %q: got %s, want an error", attributes, doc)
		}
	}
}

func TestDeleted(t *testing.T) {
	want := map[string]any{"id": json.Number("9007199254740993"), "deleted": true}
	if got := decode(t, Deleted(9007199254740993)); !reflect.DeepEqual(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
