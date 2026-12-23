// Package transform defines the search document for a product: how it is built
// from its row and the details of its category and brand, and how Elasticsearch
// indexes it.
package transform

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"time"

	"elastic-proj/internal/cdc"
)

// Index is the body that creates an index for these documents.
//
//go:embed index.json
var Index []byte

// Details describes a category or a brand.
type Details struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type document struct {
	ID          int64           `json:"id"`
	SKU         string          `json:"sku"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Category    string          `json:"category"`
	Brand       string          `json:"brand"`
	Price       string          `json:"price"` // a string, so _source is exact
	Currency    string          `json:"currency"`
	Stock       int32           `json:"stock"`
	Attributes  json.RawMessage `json:"attributes"`
	Active      bool            `json:"active"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`

	CategoryDetails *Details `json:"category_details,omitempty"`
	BrandDetails    *Details `json:"brand_details,omitempty"`
}

// Document returns the search document for a row. Without category or brand, the
// document does not have the field.
func Document(r cdc.Row, category, brand *Details) ([]byte, error) {
	doc, err := json.Marshal(document{
		ID:          r.ID,
		SKU:         r.SKU,
		Name:        r.Name,
		Description: r.Description,
		Category:    r.Category,
		Brand:       r.Brand,
		Price:       r.Price,
		Currency:    r.Currency,
		Stock:       r.Stock,
		Attributes:  json.RawMessage(r.Attributes),
		Active:      r.Active,
		CreatedAt:   r.CreatedAt.UTC(),
		UpdatedAt:   r.UpdatedAt.UTC(),

		CategoryDetails: category,
		BrandDetails:    brand,
	})
	if err != nil {
		return nil, fmt.Errorf("product %d: %w", r.ID, err)
	}
	return doc, nil
}

// Deleted returns the document that replaces a deleted row. It keeps the
// delete's version in the index, so that a late update cannot bring the row back.
func Deleted(id int64) []byte {
	return fmt.Appendf(nil, `{"id":%d,"deleted":true}`, id)
}
