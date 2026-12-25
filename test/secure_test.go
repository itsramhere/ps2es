//go:build integration

package test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kversion"

	"elastic-proj/internal/pipeline"
)

func needSecure(t *testing.T) {
	t.Helper()
	if secrets == "" {
		t.Skip(`needs the stack of "make up SECURE=1"`)
	}
}

// settingsOf is the environment of a program, for the functions that read it.
func settingsOf(program string) func(string) string {
	values := map[string]string{}
	for _, setting := range access(program) {
		name, value, _ := strings.Cut(setting, "=")
		values[name] = value
	}
	return func(name string) string { return values[name] }
}

// postgresAs connects with a program's own account, after change has altered the settings.
func postgresAs(ctx context.Context, program string, change func(u *url.URL, password *string)) (*pgx.Conn, error) {
	u, err := url.Parse(databaseURL)
	if err != nil {
		return nil, err
	}
	password, err := os.ReadFile(secrets + "/passwords/postgres-" + program)
	if err != nil {
		return nil, err
	}
	p := strings.TrimSpace(string(password))
	if change != nil {
		change(u, &p)
	}
	u.User = url.UserPassword(program, p)
	return pgx.Connect(ctx, u.String())
}

// askKafka lists the topics with this TLS configuration, nil for none.
func askKafka(t *testing.T, config *tls.Config) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// Without a retry, so that a refusal is an answer and not a wait.
	options := []kgo.Opt{kgo.SeedBrokers(brokers[0]), kgo.RequestRetries(0), kgo.MaxVersions(kversion.Stable())}
	if config != nil {
		options = append(options, kgo.DialTLSConfig(config))
	}
	client, err := kgo.NewClient(options...)
	must(t, err)
	defer client.Close()
	return client.Ping(ctx)
}

// stranger makes a certificate that says it is the admin, but nobody has signed it.
func stranger(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	template := x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "admin"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	must(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestNobodyGetsInWithoutLogin(t *testing.T) {
	needSecure(t)
	t.Parallel()
	ctx := t.Context()

	otherCA := filepath.Join(t.TempDir(), "ca.crt")
	nodesCA, err := os.ReadFile(secrets + "/elasticsearch-nodes-ca.crt")
	must(t, err)
	must(t, os.WriteFile(otherCA, nodesCA, 0o600))
	set := func(name, value string) func(*url.URL, *string) {
		return func(u *url.URL, _ *string) {
			query := u.Query()
			query.Set(name, value)
			u.RawQuery = query.Encode()
		}
	}
	for what, c := range map[string]struct {
		change func(*url.URL, *string)
		says   string
	}{
		"nothing changed":     {nil, ""},
		"without encryption":  {set("sslmode", "disable"), "no encryption"},
		"wrong password":      {func(_ *url.URL, password *string) { *password = "postgres" }, "password authentication failed"},
		"other authority":     {set("sslrootcert", otherCA), "certificate signed by unknown authority"},
		"replication, no TLS": {func(u *url.URL, _ *string) { u.RawQuery = "sslmode=disable&replication=database" }, "no encryption"},
	} {
		conn, err := postgresAs(ctx, "indexer", c.change)
		if err == nil {
			conn.Close(ctx)
		}
		if (err == nil) != (c.says == "") || err != nil && !strings.Contains(err.Error(), c.says) {
			t.Errorf("Postgres, %s: %v, want %q", what, err, c.says)
		}
	}

	good := kafkaAt(brokers...).TLS
	noCertificate, forged := good.Clone(), good.Clone()
	noCertificate.Certificates, noCertificate.GetClientCertificate = nil, nil
	unsigned := stranger(t)
	// Sent although the broker asks for one of its own authority.
	forged.Certificates, forged.GetClientCertificate = nil, func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &unsigned, nil }
	must(t, askKafka(t, good))
	for what, config := range map[string]*tls.Config{"without encryption": nil, "without a certificate": noCertificate, "with a forged certificate": forged} {
		if err := askKafka(t, config); err == nil {
			t.Errorf("Kafka answers %s", what)
		} else {
			t.Logf("Kafka %s: %v", what, err)
		}
	}

	node, err := url.Parse(elasticsearchNodes[0])
	must(t, err)
	for what, password := range map[string]string{"no login": "", "wrong password": "postgres", "the default password": "changeme"} {
		for _, user := range []string{"admin", "elastic", "indexer"} {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, node.String()+"/", nil)
			must(t, err)
			req.Header["Authorization"] = nil
			if password != "" {
				req.SetBasicAuth(user, password)
			}
			resp, err := web.Do(req)
			must(t, err)
			resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Errorf("Elasticsearch, %s with %s: %s", user, what, resp.Status)
			}
		}
	}
	if resp, err := web.Get("http://" + node.Host); err == nil {
		resp.Body.Close()
		if resp.StatusCode < 400 {
			t.Errorf("Elasticsearch without encryption: %s", resp.Status)
		}
	}

	// Kafka Connect knows no logins.
	if conn, err := net.DialTimeout("tcp", "127.0.0.1:"+env("CONNECT_PORT", "8083"), time.Second); err == nil {
		conn.Close()
		t.Error("Kafka Connect can be reached from outside its container")
	}
	out, err := composeCommand(ctx, "exec", "-T", "postgres", "bash", "-c", "exec 3<>/dev/tcp/connect/8083").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "refused") {
		t.Errorf("another container reaches Kafka Connect: %v %s", err, out)
	}
}

func TestAccountsAreLimited(t *testing.T) {
	needSecure(t)
	t.Parallel()
	ctx := t.Context()

	for _, c := range []struct {
		program, sql string
		allowed      bool
	}{
		{"indexer", "SELECT count(*) FROM products", true},
		{"indexer", "UPDATE products SET id = id WHERE false", false},
		{"indexer", "CREATE TABLE mine (id int)", false},
		{"fanout", "UPDATE products SET id = id WHERE false", true},
		{"fanout", "UPDATE products SET name = name WHERE false", false},
		{"fanout", "UPDATE categories SET code = code WHERE false", false},
		{"reconciler", "UPDATE products SET price = 0 WHERE false", false},
		{"reconciler", "DELETE FROM products WHERE false", false},
		{"reindexer", "UPDATE products SET id = id WHERE false", false},
		{"connect", "INSERT INTO products SELECT * FROM products WHERE false", false},
		{"connect", "SELECT pg_read_file('/secrets/password')", false},
		{"monitoring", "SELECT count(*) FROM pg_stat_replication", true},
		{"monitoring", "SELECT count(*) FROM products", false},
	} {
		conn, err := postgresAs(ctx, c.program, nil)
		must(t, err)
		_, err = conn.Exec(ctx, c.sql)
		conn.Close(ctx)
		refusal, ok := errors.AsType[*pgconn.PgError](err)
		if c.allowed && err != nil || !c.allowed && (!ok || refusal.Code != "42501") {
			t.Errorf("Postgres, %s: %s: %v, want allowed=%v", c.program, c.sql, err, c.allowed)
		}
	}

	newCategory(t, "Limited", 1) // so that the topics are not empty
	const read, write = "read", "write"
	for _, c := range []struct {
		program, do, topic string
		allowed            bool
	}{
		{"indexer", read, topic, true},
		{"indexer", write, topic, false},
		{"indexer", read, brandTopic, false},
		{"fanout", read, categoryTopic, true},
		{"fanout", read, topic, false},
		{"fanout", write, brandTopic, false},
		{"reconciler", read, topic, false},
		{"reindexer", write, topic, false},
		{"connect", read, topic, false},
		{"connect", write, topic + ".dlq", false},
		{"monitoring", read, topic, false},
	} {
		if err := useTopic(t, c.program, c.do, c.topic); (err == nil) != c.allowed {
			t.Errorf("Kafka, %s: %s %s: %v, want allowed=%v", c.program, c.do, c.topic, err, c.allowed)
		}
	}
	// A program can neither give itself rights nor remove topics.
	k, err := pipeline.KafkaFrom(strings.Join(brokers, ","), settingsOf("indexer"))
	must(t, err)
	client, err := pipeline.NewKafkaClient(k)
	must(t, err)
	defer client.Close()
	asIndexer := kadm.NewClient(client)
	deleted, err := asIndexer.DeleteTopic(ctx, brandTopic)
	if !errors.Is(err, kerr.TopicAuthorizationFailed) && !errors.Is(deleted.Err, kerr.TopicAuthorizationFailed) {
		t.Errorf("the indexer deletes a topic: %v %v", err, deleted.Err)
	}
	granted, err := asIndexer.CreateACLs(ctx, kadm.NewACLs().Allow("User:indexer").AllowHosts("*").Topics("secrets").
		ResourcePatternType(kadm.ACLPatternLiteral).Operations(kadm.OpAll))
	if !errors.Is(err, kerr.ClusterAuthorizationFailed) && (len(granted) != 1 || !errors.Is(granted[0].Err, kerr.ClusterAuthorizationFailed)) {
		t.Errorf("the indexer gives itself rights: %v %+v", err, granted)
	}

	tg := newTarget(t, topic)
	request(t, http.MethodPut, "/"+tg.index, "")
	for _, c := range []struct {
		program, method, path, body string
		allowed                     bool
	}{
		{"indexer", http.MethodPut, "/" + tg.index + "/_doc/1", `{}`, true},
		{"indexer", http.MethodPut, "/orders", ``, false},
		{"indexer", http.MethodDelete, "/" + tg.index, ``, false},
		{"indexer", http.MethodPut, "/_cluster/settings", `{"persistent":{"indices.recovery.max_bytes_per_sec":null}}`, false},
		{"reindexer", http.MethodPut, "/" + tg.index + "/_doc/4", `{}`, true},
		{"reindexer", http.MethodPut, "/orders", ``, false},
		{"reconciler", http.MethodPut, "/" + tg.index + "/_doc/2", `{}`, true},
		{"reconciler", http.MethodPut, "/" + tg.index + "_other", ``, false},
		{"reconciler", http.MethodPost, "/_aliases", `{"actions":[{"add":{"index":"` + tg.index + `","alias":"products_other"}}]}`, false},
		{"search", http.MethodPut, "/" + tg.index + "/_doc/3", `{}`, false},
		{"search", http.MethodGet, "/" + tg.index + "/_doc/1", ``, false},
		{"search", http.MethodGet, "/_cluster/health", ``, false},
		{"monitoring", http.MethodGet, "/_cluster/health", ``, true},
		{"monitoring", http.MethodGet, "/" + tg.index + "/_search", ``, false},
	} {
		password, err := os.ReadFile(secrets + "/passwords/elasticsearch-" + c.program)
		must(t, err)
		req, err := http.NewRequestWithContext(ctx, c.method, elasticsearchNodes[0]+c.path, strings.NewReader(c.body))
		must(t, err)
		req.SetBasicAuth(c.program, strings.TrimSpace(string(password)))
		req.Header.Set("Content-Type", "application/json")
		resp, err := web.Do(req)
		must(t, err)
		answer, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if c.allowed && resp.StatusCode >= 300 || !c.allowed && resp.StatusCode != http.StatusForbidden {
			t.Errorf("Elasticsearch, %s: %s %s: %s %s, want allowed=%v", c.program, c.method, c.path, resp.Status, answer, c.allowed)
		}
	}
}

// useTopic returns nil if the program may read or write. It changes nothing: what it writes
// is larger than the topic takes, and Kafka checks the right to write before the size.
func useTopic(t *testing.T, program, do, topic string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	k, err := pipeline.KafkaFrom(strings.Join(brokers, ","), settingsOf(program))
	must(t, err)
	options := []kgo.Opt{kgo.SeedBrokers(k.Brokers...), kgo.DialTLSConfig(k.TLS)}
	if do == "read" {
		everyPartition := map[int32]kgo.Offset{}
		for p := range int32(6) {
			everyPartition[p] = kgo.NewOffset().AtStart()
		}
		options = append(options, kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: everyPartition}),
			kgo.FetchMaxWait(time.Second), kgo.KeepRetryableFetchErrors())
	} else {
		options = append(options, kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.DisableIdempotentWrite(),
			kgo.ProducerBatchMaxBytes(8<<20), kgo.ProducerBatchCompression(kgo.NoCompression()))
	}
	client, err := kgo.NewClient(options...)
	must(t, err)
	defer client.Close()
	if do == "write" {
		err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: []byte("0"), Value: make([]byte, 4<<20)}).FirstErr()
		if errors.Is(err, kerr.MessageTooLarge) {
			return nil
		}
		if err == nil {
			t.Fatalf("%s wrote 4 MiB to %s", program, topic)
		}
		return err
	}
	fetches := client.PollFetches(ctx)
	if err := fetches.Err0(); err != nil {
		return err
	}
	for _, e := range fetches.Errors() {
		return e.Err
	}
	if fetches.NumRecords() == 0 {
		return fmt.Errorf("no events in %s", topic)
	}
	return nil
}

func TestNoSecretInSight(t *testing.T) {
	needSecure(t)
	t.Parallel()
	found := map[string]string{}
	files, err := filepath.Glob(secrets + "/passwords/*")
	must(t, err)
	for _, file := range files {
		data, err := os.ReadFile(file)
		must(t, err)
		found[strings.TrimSpace(string(data))] = filepath.Base(file)
	}
	keys, err := filepath.Glob(secrets + "/*/*.key")
	must(t, err)
	for _, file := range keys {
		data, err := os.ReadFile(file)
		must(t, err)
		found[strings.Split(string(data), "\n")[1]] = file // the first line of the key itself
	}
	if len(files) < 12 || len(keys) < 12 {
		t.Fatalf("only %d passwords and %d keys", len(files), len(keys))
	}

	places := map[string]string{"the logs": compose(t, "logs", "--no-color")}
	for id := range strings.FieldsSeq(compose(t, "ps", "-aq")) {
		out, err := exec.Command("docker", "inspect", id).Output()
		must(t, err)
		places["container "+id[:12]] = string(out)
	}
	for _, path := range []string{"/connectors/products-connector", "/connectors/products-connector/tasks", "/connectors?expand=info&expand=status"} {
		status, body := askConnect(t, path)
		if status != http.StatusOK || !strings.Contains(string(body), "products-connector") {
			t.Errorf("Kafka Connect: %s: %d %s", path, status, body)
		}
		places["Kafka Connect, "+path] = string(body)
	}
	for place, text := range places {
		if len(text) < 100 {
			t.Errorf("%s: only %q", place, text)
		}
		for secret, name := range found {
			if strings.Contains(text, secret) {
				t.Errorf("%s: contains %s", place, name)
			}
		}
	}
}
