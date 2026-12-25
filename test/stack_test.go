//go:build smoke || integration || faults || cluster || bench

// Package test holds end-to-end tests. They need the stack from "make up".
package test

import (
	"os"
	"strings"
)

const (
	topic         = "cdc.public.products"
	categoryTopic = "cdc.public.categories"
	brandTopic    = "cdc.public.brands"
	fanoutGroup   = "fanout"
)

var (
	databaseURL = env("DATABASE_URL", "postgres://postgres:postgres@127.0.0.1:5432/catalog?sslmode=disable")
	brokers     = strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ",")
)

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
