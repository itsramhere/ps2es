//go:build smoke || integration || faults || cluster || bench || apps || restore || upgrade

// Package test holds end-to-end tests. They need the stack from "make up".
package test

import (
	"os"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/pipeline"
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

// secrets is the folder with the logins if the stack was started with SECURE=1. The tests
// then act as the admin, and each program that they start has its own limited account.
var secrets = env("SECRETS", "")

func init() {
	for _, setting := range access("admin") {
		name, value, _ := strings.Cut(setting, "=")
		os.Setenv(name, value)
	}
}

// access returns the environment variables that log a program in, none without SECURE=1.
func access(program string) []string {
	if secrets == "" {
		return nil
	}
	dir := secrets + "/" + program + "/"
	user := program
	if program == "admin" {
		user = "postgres"
	}
	return []string{
		"PGUSER=" + user, "PGPASSFILE=" + dir + "pgpass",
		"KAFKA_CA_FILE=" + dir + "ca.crt", "KAFKA_CERT_FILE=" + dir + "tls.crt", "KAFKA_KEY_FILE=" + dir + "tls.key",
		"ELASTICSEARCH_CA_FILE=" + dir + "ca.crt", "ELASTICSEARCH_USER=" + program, "ELASTICSEARCH_PASSWORD_FILE=" + dir + "elasticsearch-password",
	}
}

// kafkaAt says how to reach Kafka through these brokers.
func kafkaAt(seeds ...string) pipeline.Kafka {
	k, err := pipeline.KafkaFrom(strings.Join(seeds, ","), os.Getenv)
	if err != nil {
		panic(err)
	}
	return k
}

// newClient does not share the programs' ways with a silent broker.
func newClient(seeds []string, options ...kgo.Opt) (*kgo.Client, error) {
	options = append(options, kgo.SeedBrokers(seeds...))
	if config := kafkaAt(seeds...).TLS; config != nil {
		options = append(options, kgo.DialTLSConfig(config))
	}
	return kgo.NewClient(options...)
}
