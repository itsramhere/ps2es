//go:build integration || faults || cluster || bench || apps || restore || upgrade

package test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"elastic-proj/internal/esbulk"
	"elastic-proj/internal/pipeline"
)

const patience = 60 * time.Second

// web sends every HTTP request of the tests. A request without a limit can wait for a
// quarter of an hour, and the test passes in the end. Elasticsearch itself may wait for a
// minute. TestRequestsHaveLimit keeps other clients out.
var web = http.Client{Timeout: 90 * time.Second, Transport: login{}}

// login adds the login to requests that go to Elasticsearch, unless they name one themselves.
type login struct{}

func (login) RoundTrip(req *http.Request) (*http.Response, error) {
	cluster := elasticsearch()
	if _, own := req.Header["Authorization"]; !own && cluster.User != "" && req.URL.Scheme == "https" {
		req = req.Clone(req.Context())
		req.SetBasicAuth(cluster.User, cluster.Password)
	}
	return transport().RoundTrip(req)
}

var (
	elasticsearch = sync.OnceValue(func() esbulk.Cluster {
		cluster, err := pipeline.ElasticsearchFrom(elasticsearchURL, os.Getenv)
		if err != nil {
			panic(err)
		}
		return cluster
	})
	transport = sync.OnceValue(func() *http.Transport { return elasticsearch().Transport() })
)

var (
	// Of every node, separated by commas, as the programs take it.
	elasticsearchURL   = env("ELASTICSEARCH_URL", "http://127.0.0.1:9200")
	elasticsearchNodes = strings.Split(elasticsearchURL, ",")

	// Nodes of each kind that the tests need. 0 stands for any number.
	needNodes int

	indexerBinary    string
	reconcilerBinary string
	reindexerBinary  string
	loadgenBinary    string
	fanoutBinary     string
	db               *pgxpool.Pool
	kafka            *kgo.Client
	admin            *kadm.Client
)

func TestMain(m *testing.M) {
	os.Exit(func() int {
		dir, err := os.MkdirTemp("", "indexer")
		if err != nil {
			log.Fatal(err)
		}
		defer os.RemoveAll(dir)
		// Real processes, not "go run", so that signals and exit codes get through.
		if out, err := exec.Command("go", "build", "-o", dir, "../cmd/indexer", "../cmd/reconciler", "../cmd/reindexer", "../cmd/loadgen", "../cmd/fanout").CombinedOutput(); err != nil {
			log.Printf("build: %v\n%s", err, out)
			return 1
		}
		indexerBinary = filepath.Join(dir, "indexer")
		reconcilerBinary = filepath.Join(dir, "reconciler")
		reindexerBinary = filepath.Join(dir, "reindexer")
		loadgenBinary = filepath.Join(dir, "loadgen")
		fanoutBinary = filepath.Join(dir, "fanout")
		if db, err = pgxpool.New(context.Background(), databaseURL); err != nil {
			log.Print(err)
			return 1
		}
		defer db.Close()
		if kafka, err = pipeline.NewKafkaClient(kafkaAt(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner())); err != nil {
			log.Print(err)
			return 1
		}
		defer kafka.Close()
		admin = kadm.NewClient(kafka)
		if err := checkNodes(); err != nil {
			log.Print(err)
			return 1
		}
		if err := allowTestTopics(); err != nil {
			log.Print(err)
			return 1
		}
		// Most rows of the tests are in this category and of this brand. It stays,
		// because an interrupted test may have left some behind.
		if _, err := db.Exec(context.Background(), `
			WITH c AS (INSERT INTO categories (code, name, description) VALUES ('it', 'Tests <c>', 'Cätegory') ON CONFLICT DO NOTHING)
			INSERT INTO brands (code, name, description) VALUES ('it', 'Tests <b>', 'Bränd') ON CONFLICT DO NOTHING`); err != nil {
			log.Print(err)
			return 1
		}
		return m.Run()
	}())
}

// allowTestTopics gives the programs the same rights to the topics of the tests as they have
// to the real ones. "make up SECURE=1" takes them back.
func allowTestTopics() error {
	if secrets == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	for program, operations := range map[string][]kadm.ACLOperation{
		"indexer":    {kadm.OpRead, kadm.OpWrite},
		"reconciler": {kadm.OpDescribe},
		"reindexer":  {kadm.OpRead},
	} {
		rules := kadm.NewACLs().Allow("User:" + program).AllowHosts("*").Topics("cdc_it_").
			ResourcePatternType(kadm.ACLPatternPrefixed).Operations(operations...)
		results, err := admin.CreateACLs(ctx, rules)
		if err != nil {
			return err
		}
		for _, r := range results {
			if r.Err != nil {
				return r.Err
			}
		}
	}
	return nil
}

// checkNodes makes sure that tests which take nodes away have the right stack.
func checkNodes() error {
	if needNodes == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	kafkas, err := admin.ListBrokers(ctx)
	if err != nil {
		return err
	}
	_, body, err := askNode(ctx, elasticsearchNodes[0], http.MethodGet, "/_cluster/health", "")
	if err != nil {
		return err
	}
	var health struct {
		Nodes int `json:"number_of_nodes"`
	}
	if err := json.Unmarshal(body, &health); err != nil {
		return err
	}
	if len(kafkas) != needNodes || health.Nodes != needNodes || len(elasticsearchNodes) != needNodes || len(brokers) != needNodes {
		return fmt.Errorf("the stack has %d Kafka and %d Elasticsearch nodes, ELASTICSEARCH_URL names %d and KAFKA_BROKERS %d; these tests need %d of each",
			len(kafkas), health.Nodes, len(elasticsearchNodes), len(brokers), needNodes)
	}
	return nil
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// composeCommand runs on the stack that COMPOSE_FILE stands for, as make does.
func composeCommand(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Env = append(os.Environ(), "COMPOSE_FILE="+env("COMPOSE_FILE", "../deploy/docker-compose.yml"))
	return cmd
}

func compose(t *testing.T, args ...string) string {
	t.Helper()
	cmd := composeCommand(context.Background(), args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("docker compose %v: %v\n%s", args, err, stderr.String())
	}
	return strings.TrimSpace(string(out))
}

// command runs something of the operator's.
func command(t *testing.T, name string, args ...string) (output string, err error) {
	t.Helper()
	return commandWithin(t, 5*time.Minute, name, args...)
}

func commandWithin(t *testing.T, limit time.Duration, name string, args ...string) (output string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), limit)
	defer cancel()
	started := time.Now()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	t.Logf("%s %v took %s: %v\n%s", name, args, time.Since(started).Round(time.Second), err, out)
	return string(out), err
}

// eventually polls until check returns nil, and fails the test with its last
// error if that takes too long.
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	within(t, patience, what, check)
}

// within does the same with another limit. One check that takes longer than that is a
// failure too, whatever it returns.
func within(t *testing.T, limit time.Duration, what string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		began := time.Now()
		err := check()
		if took := time.Since(began); took > limit {
			t.Fatalf("%s: one check took %s, with a limit of %s: %v", what, took.Round(time.Second), limit, err)
		}
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: gave up after %s: %v", what, limit, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// fillLog makes Postgres write this many files of log. Each uses up 16 MiB of the
// 2 GiB that a replication slot may hold back, however little is in it.
func fillLog(t *testing.T, files int) {
	t.Helper()
	for range files {
		for _, sql := range []string{`SELECT pg_create_restore_point('test')`, `SELECT pg_switch_wal()`} {
			_, err := db.Exec(t.Context(), sql)
			must(t, err)
		}
	}
}

var names atomic.Int64

func uniqueName(prefix string) string {
	return fmt.Sprintf("%s_it_%d_%d", prefix, time.Now().UnixNano(), names.Add(1))
}

// target names everything one indexer group uses.
type target struct {
	topic, index, alias, group string
}

func newTarget(t *testing.T, topic string) target {
	index := uniqueName("products")
	tg := target{topic: topic, index: index, alias: index + "_read", group: "indexer-" + index}
	t.Cleanup(func() { deleteIndex(t, index) })
	deleteGroupAfter(t, tg.group)
	return tg
}

// inFrontOfElasticsearch starts a proxy that hands every request to handle, which passes it
// on or not. Programs trust and log in to it as to a node.
func inFrontOfElasticsearch(t *testing.T, handle func(w http.ResponseWriter, r *http.Request, node http.Handler)) *httptest.Server {
	t.Helper()
	u, err := url.Parse(elasticsearchNodes[0])
	must(t, err)
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = transport()
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { handle(w, r, proxy) }))
	if secrets == "" {
		s.Start()
	} else {
		own, err := tls.LoadX509KeyPair(secrets+"/elasticsearch/tls.crt", secrets+"/elasticsearch/tls.key")
		must(t, err)
		s.TLS = &tls.Config{Certificates: []tls.Certificate{own}}
		s.StartTLS()
	}
	t.Cleanup(s.Close)
	return s
}

// askConnect asks Kafka Connect, which only its own container reaches in the secure stack.
func askConnect(t *testing.T, path string) (status int, body []byte) {
	t.Helper()
	if secrets != "" {
		out := compose(t, "exec", "-T", "connect", "curl", "-sS", "-w", `\n%{http_code}`, "http://127.0.0.1:8083"+path)
		end := strings.LastIndexByte(out, '\n')
		status, err := strconv.Atoi(out[end+1:])
		must(t, err)
		return status, []byte(out[:end])
	}
	resp, err := web.Get("http://127.0.0.1:" + env("CONNECT_PORT", "8083") + path)
	must(t, err)
	defer resp.Body.Close()
	body, err = io.ReadAll(resp.Body)
	must(t, err)
	return resp.StatusCode, body
}

func deleteIndex(t *testing.T, index string) {
	t.Helper()
	request(t, http.MethodDelete, "/"+index+"?ignore_unavailable=true", "")
}

func deleteGroupAfter(t *testing.T, group string) {
	t.Cleanup(func() {
		// A killed member still counts until its session ends.
		eventually(t, "delete group "+group, func() error {
			r, err := admin.DeleteGroup(context.Background(), group)
			if err == nil {
				err = r.Err
			}
			if errors.Is(err, kerr.GroupIDNotFound) {
				return nil
			}
			return err
		})
	})
}

// newTopic creates a temporary change topic and its dead-letter topic.
func newTopic(t *testing.T, partitions int32, dlqConfig map[string]*string) string {
	t.Helper()
	name := uniqueName("cdc")
	ctx := t.Context()
	_, err := admin.CreateTopic(ctx, partitions, -1, nil, name)
	must(t, err)
	_, err = admin.CreateTopic(ctx, 1, -1, dlqConfig, name+".dlq")
	must(t, err)
	t.Cleanup(func() {
		if _, err := admin.DeleteTopics(context.Background(), name, name+".dlq"); err != nil {
			t.Error(err)
		}
	})
	eventually(t, "topic "+name, func() error {
		found, err := admin.ListEndOffsets(ctx, name, name+".dlq")
		if err != nil {
			return err
		}
		return found.Error()
	})
	return name
}

func send(t *testing.T, records ...*kgo.Record) {
	t.Helper()
	must(t, kafka.ProduceSync(t.Context(), records...).FirstErr())
}

// event builds a change event by hand. A nil row makes it a delete.
func event(topic string, id, lsn int64, row map[string]any) *kgo.Record {
	op := "u"
	if row == nil {
		op = "d"
	}
	value, err := json.Marshal(map[string]any{
		"op": op, "before": nil, "after": row, "source": map[string]any{"lsn": lsn},
	})
	if err != nil {
		panic(err)
	}
	return &kgo.Record{Topic: topic, Key: fmt.Appendf(nil, `{"id":%d}`, id), Value: value}
}

// productRow is a row whose category and brand do not exist, as in the event of
// a product whose category was deleted since.
func productRow(id int64, name string) map[string]any {
	return map[string]any{
		"id": id, "sku": fmt.Sprintf("IT-%d", id), "name": name, "description": "d", "category": "c",
		"brand": "b", "price": "1.50", "currency": "USD", "stock": 1, "attributes": `{"a":1}`, "active": true,
		"created_at": "2026-01-02T03:04:05Z", "updated_at": "2026-01-02T03:04:05Z",
	}
}

// readAll returns every record now in the topic, which must not be a compacted one.
func readAll(t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	ends, err := admin.ListEndOffsets(t.Context(), topic)
	must(t, err)
	must(t, ends.Error())
	starts, err := admin.ListStartOffsets(t.Context(), topic)
	must(t, err)
	must(t, starts.Error())
	want := 0
	ends.Each(func(o kadm.ListedOffset) { want += int(o.Offset) })
	starts.Each(func(o kadm.ListedOffset) { want -= int(o.Offset) }) // old dead letters expire
	consumer, err := newClient(brokers, kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	must(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), patience)
	defer cancel()
	var records []*kgo.Record
	for len(records) < want {
		fetches := consumer.PollFetches(ctx)
		must(t, fetches.Err())
		records = append(records, fetches.Records()...)
	}
	return records
}

// process is one running program.
type process struct {
	t      *testing.T
	name   string
	cmd    *exec.Cmd
	output output
	done   chan struct{}
	err    error
}

// output collects what a process prints, and can be read while it runs.
type output struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.text.String()
}

// start runs an indexer. It serves no metrics unless the flags say so, because
// many run at once.
func start(t *testing.T, tg target, flags ...string) *process {
	t.Helper()
	return launch(t, indexerBinary, slices.Concat(tg.flags(), []string{"-metrics", ""}, flags)...)
}

// startFanout runs a fanout. There is one consumer group of them, so a test that
// calls this must not be parallel.
func startFanout(t *testing.T, flags ...string) *process {
	t.Helper()
	p := launch(t, fanoutBinary, flags...)
	eventually(t, "fanout starts", func() error {
		if !strings.Contains(p.output.String(), "as group "+fanoutGroup) {
			return fmt.Errorf("not yet")
		}
		return nil
	})
	return p
}

// fanoutLag returns how many changes of categories and brands fanout has not
// passed on.
func fanoutLag(t *testing.T) int64 {
	t.Helper()
	total := int64(0)
	for _, topic := range []string{categoryTopic, brandTopic} {
		_, left, err := lag(target{topic: topic, group: fanoutGroup})
		must(t, err)
		total += left
	}
	return total
}

// waitPassedOn waits until fanout has passed on every change that is in its topics.
func waitPassedOn(t *testing.T) {
	t.Helper()
	for _, topic := range []string{categoryTopic, brandTopic} {
		waitDrained(t, target{topic: topic, group: fanoutGroup})
	}
}

// ended reports whether the process has stopped, wanted or not.
func (p *process) ended() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (tg target) flags() []string {
	return []string{
		"-elasticsearch", elasticsearchURL, "-topic", tg.topic,
		"-index", tg.index, "-alias", tg.alias, "-group", tg.group,
	}
}

// programEnv makes a program find the stack and log in under its own name. The load generator
// stands for the application that owns the tables.
func programEnv(binary string) []string {
	name := filepath.Base(binary)
	if name == "loadgen" {
		name = "admin"
	}
	return slices.Concat(os.Environ(), []string{"DATABASE_URL=" + databaseURL, "KAFKA_BROKERS=" + strings.Join(brokers, ","),
		"ELASTICSEARCH_URL=" + elasticsearchURL}, access(name))
}

func launch(t *testing.T, binary string, args ...string) *process {
	t.Helper()
	p := &process{t: t, name: filepath.Base(binary), done: make(chan struct{})}
	p.cmd = exec.Command(binary, args...)
	p.cmd.Env = programEnv(binary)
	p.cmd.Stdout, p.cmd.Stderr = &p.output, &p.output
	must(t, p.cmd.Start())
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		p.kill()
		if t.Failed() {
			t.Logf("%s %d:\n%s", p.name, p.cmd.Process.Pid, p.output.String())
		}
	})
	return p
}

// mustRun fails the test if a process that should still run has ended.
func mustRun(t *testing.T, p *process) {
	t.Helper()
	if p.ended() {
		t.Fatalf("the %s ended: %v", p.name, p.err)
	}
}

// kill ends the process with SIGKILL, so it gets no chance to clean up.
func (p *process) kill() {
	_ = p.cmd.Process.Kill() // fails only if it has already ended
	<-p.done
}

// wait returns the process's output and exit error once it ends by itself.
func (p *process) wait() (string, error) {
	p.t.Helper()
	select {
	case <-p.done:
		return p.output.String(), p.err
	case <-time.After(patience):
		p.t.Fatalf("%s %d did not stop", p.name, p.cmd.Process.Pid)
		return "", nil
	}
}

// stop asks the process to end and returns the counts from its exit summary.
func (p *process) stop() map[string]int {
	p.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		p.t.Fatalf("%s %d ended early: %v", p.name, p.cmd.Process.Pid, err)
	}
	out, err := p.wait()
	if err != nil {
		p.t.Fatalf("%s %d after SIGTERM: %v", p.name, p.cmd.Process.Pid, err)
	}
	_, summary, found := strings.Cut(out, "stopped after")
	if !found {
		p.t.Fatalf("no exit summary in:\n%s", out)
	}
	counts := map[string]int{}
	for _, m := range regexp.MustCompile(`([a-z-]+)=(\d+)`).FindAllStringSubmatch(summary, -1) {
		counts[m[1]], _ = strconv.Atoi(m[2])
	}
	return counts
}

// metricsAddress waits until the indexer has said where its metrics are.
func metricsAddress(t *testing.T, p *process) string {
	t.Helper()
	var address string
	eventually(t, "metrics address", func() error {
		m := regexp.MustCompile(`metrics on (\S+)`).FindStringSubmatch(p.output.String())
		if m == nil {
			return fmt.Errorf("not in the output")
		}
		address = m[1]
		return nil
	})
	return address
}

// scrape returns the indexer's series with their labels, except the index.
func scrape(t *testing.T, address string) map[string]float64 {
	t.Helper()
	resp, err := web.Get(address)
	must(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	must(t, err)
	values := map[string]float64{}
	for line := range strings.Lines(string(body)) {
		if name, value, found := strings.Cut(strings.TrimSpace(line), "} "); found {
			name = regexp.MustCompile(`index="[^"]*",?`).ReplaceAllString(name+"}", "")
			values[strings.TrimSuffix(name, "{}")], err = strconv.ParseFloat(value, 64)
			must(t, err)
		}
	}
	return values
}

// lag returns how many events the group has committed and how many are left.
func lag(tg target) (committed, left int64, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// End offsets first: reading them last could only overstate the lag.
	ends, err := admin.ListEndOffsets(ctx, tg.topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return 0, 0, err
	}
	offsets, err := admin.FetchOffsets(ctx, tg.group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, 0, err
	}
	ends.Each(func(end kadm.ListedOffset) {
		at := int64(0)
		if o, ok := offsets.Lookup(tg.topic, end.Partition); ok {
			at = max(o.At, 0)
		}
		committed += at
		left += max(end.Offset-at, 0)
	})
	return committed, left, nil
}

// waitDrained waits until the group has consumed its whole topic. A long topic
// takes a while, so it gives up only when the group stops making progress.
func waitDrained(t *testing.T, tg target) {
	t.Helper()
	most := int64(-1)
	for left := int64(1); left > 0; {
		eventually(t, "progress of group "+tg.group, func() error {
			committed, l, err := lag(tg)
			if err == nil && l > 0 && committed <= most {
				err = fmt.Errorf("stuck at %d committed events, %d left", committed, l)
			}
			if err == nil {
				most, left = committed, l
			}
			return err
		})
	}
}

// The reconciler's documented exit codes.
const (
	inSync       = 0
	differences  = 1
	undetermined = 3
)

// verdict is what one run of the reconciler reported.
type verdict struct {
	code              int
	output            string
	found, unrepaired map[string][]string // listed documents by class
	repaired          int
}

func reconcile(t *testing.T, tg target, flags ...string) verdict {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*patience)
	defer cancel()
	args := append([]string{"-index", tg.index, "-group", tg.group, "-topic", tg.topic}, flags...)
	cmd := exec.CommandContext(ctx, reconcilerBinary, args...)
	cmd.Env = programEnv(reconcilerBinary)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	start := time.Now()
	if err := cmd.Run(); err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); !ok {
			t.Fatal(err)
		}
	}
	v := verdict{code: cmd.ProcessState.ExitCode(), output: stdout.String() + stderr.String(),
		found: map[string][]string{}, unrepaired: map[string][]string{}}
	t.Logf("reconciler %v took %s, exit code %d:\n%s", flags, time.Since(start).Round(time.Millisecond), v.code, v.output)

	section := map[string][]string{}
	counts := regexp.MustCompile(`([a-z-]+)=(\d+)`)
	for line := range strings.Lines(stdout.String()) {
		title, rest, _ := strings.Cut(strings.TrimRight(line, "\n"), ": ")
		switch {
		case title == "found" || title == "unrepaired":
			section = v.found
			if title == "unrepaired" {
				section = v.unrepaired
			}
			for _, m := range counts.FindAllStringSubmatch(rest, -1) {
				if m[2] != "0" {
					section[m[1]] = nil // the next lines must list them
				}
			}
		case title == "repaired":
			v.repaired, _ = strconv.Atoi(rest)
		case strings.HasPrefix(title, "  ") && rest != "":
			section[strings.TrimSpace(title)] = strings.Split(rest, ", ")
		}
	}
	return v
}

func (v verdict) expect(t *testing.T, code int, found map[string][]string) {
	t.Helper()
	if v.code != code || !reflect.DeepEqual(v.found, found) {
		t.Fatalf("exit code %d, found %v; want %d, %v", v.code, v.found, code, found)
	}
}

// lonely is the URL of a node that is cut off from the others, but not from its clients.
// It answers searches with what it has, so whoever wants to see the latest must not ask it.
var lonely atomic.Value

func currentNodes() []string {
	return slices.DeleteFunc(slices.Clone(elasticsearchNodes), func(node string) bool { return node == lonely.Load() })
}

// request asks the only node, or the first of several that answers. With several, a
// node may be away, and a request that needs it waits for up to half a minute.
func request(t *testing.T, method, path, body string) (int, []byte) {
	t.Helper()
	if len(elasticsearchNodes) == 1 {
		status, data, err := askNode(context.Background(), elasticsearchURL, method, path, body)
		must(t, err)
		return status, data
	}
	for deadline, attempt := time.Now().Add(2*patience), 0; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), patience/4)
		nodes := currentNodes()
		status, data, err := askNode(ctx, nodes[attempt%len(nodes)], method, path, body)
		cancel()
		if err == nil && status != http.StatusServiceUnavailable {
			return status, data
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %s: no node answers; the last one said %d %s %v", method, path, status, data, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func askNode(ctx context.Context, node, method, path, body string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, node+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := web.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

type document struct {
	Version int64
	SeqNo   int64
	Source  map[string]any
}

// documents returns everything in an index or alias, by id.
func documents(t *testing.T, name string) map[int64]document {
	t.Helper()
	return documentsFrom(t, name, "")
}

// documentsFrom reads the copies that the search parameters allow.
func documentsFrom(t *testing.T, name, parameters string) map[int64]document {
	t.Helper()
	var refreshed struct {
		Shards struct{ Failed int } `json:"_shards"`
	}
	status, body := request(t, http.MethodPost, "/"+name+"/_refresh", "")
	must(t, json.Unmarshal(body, &refreshed))
	if status != http.StatusOK || refreshed.Shards.Failed != 0 {
		t.Fatalf("refresh %s: %d %s", name, status, body)
	}
	docs := map[int64]document{}
	const size = 1000
	after := ""
	for {
		status, body := request(t, http.MethodPost, "/"+name+"/_search?allow_partial_search_results=false"+parameters,
			fmt.Sprintf(`{"size":%d,"sort":[{"id":"asc"}],"version":true,"seq_no_primary_term":true%s}`, size, after))
		if status != http.StatusOK {
			t.Fatalf("search %s: %d %s", name, status, body)
		}
		var page struct {
			Hits struct {
				Hits []struct {
					ID      string         `json:"_id"`
					Version int64          `json:"_version"`
					SeqNo   int64          `json:"_seq_no"`
					Source  map[string]any `json:"_source"`
				}
			}
		}
		d := json.NewDecoder(bytes.NewReader(body))
		d.UseNumber()
		must(t, d.Decode(&page))
		for _, h := range page.Hits.Hits {
			id, err := strconv.ParseInt(h.ID, 10, 64)
			must(t, err)
			docs[id] = document{h.Version, h.SeqNo, h.Source}
			after = fmt.Sprintf(`,"search_after":[%d]`, id)
		}
		if len(page.Hits.Hits) < size {
			return docs
		}
	}
}

// compareWithPostgres checks that the alias shows exactly the rows in Postgres,
// field by field, with the current details of its category and brand. It does not
// use the indexer's own code.
func compareWithPostgres(t *testing.T, alias string) error {
	t.Helper()
	if status, _ := request(t, http.MethodGet, "/_alias/"+alias, ""); status == http.StatusNotFound {
		return errors.New("there is no alias yet, the indexer creates it when it starts")
	}
	docs := documents(t, alias)
	rows, err := db.Query(t.Context(), `
		SELECT id, sku, p.name, p.description, category, brand, price::text, currency,
		       stock, attributes::text, active, created_at, p.updated_at,
		       c.name, c.description, b.name, b.description
		FROM products p JOIN categories c ON c.code = p.category JOIN brands b ON b.code = p.brand`)
	must(t, err)
	var problems []string
	matched := 0
	var (
		id                                                                int64
		sku, name, description, category, brand, price, currency, attrsJS string
		stock                                                             int
		active                                                            bool
		created, updated                                                  time.Time
		categoryName, categoryDescription, brandName, brandDescription    string
	)
	_, err = pgx.ForEachRow(rows, []any{&id, &sku, &name, &description, &category, &brand, &price, &currency,
		&stock, &attrsJS, &active, &created, &updated, &categoryName, &categoryDescription, &brandName, &brandDescription}, func() error {
		doc, found := docs[id]
		if !found {
			problems = append(problems, fmt.Sprintf("row %d is not in the index", id))
			return nil
		}
		matched++
		d := json.NewDecoder(strings.NewReader(attrsJS))
		d.UseNumber()
		var attributes any
		if err := d.Decode(&attributes); err != nil {
			return err
		}
		want := map[string]any{
			"id": json.Number(strconv.FormatInt(id, 10)), "sku": sku, "name": name, "description": description,
			"category": category, "brand": brand, "price": price, "currency": currency,
			"stock": json.Number(strconv.Itoa(stock)), "attributes": attributes, "active": active,
			"created_at": created.UnixMicro(), "updated_at": updated.UnixMicro(),
			"category_details": map[string]any{"name": categoryName, "description": categoryDescription},
			"brand_details":    map[string]any{"name": brandName, "description": brandDescription},
		}
		got := map[string]any{}
		for field, value := range doc.Source {
			if field == "created_at" || field == "updated_at" {
				at, err := time.Parse(time.RFC3339Nano, fmt.Sprint(value))
				if err != nil {
					return err
				}
				value = at.UnixMicro()
			}
			got[field] = value
		}
		if !reflect.DeepEqual(got, want) {
			problems = append(problems, fmt.Sprintf("document %d (version %d) differs\n got %.600v\nwant %.600v", id, doc.Version, got, want))
		}
		return nil
	})
	must(t, err)
	if extra := len(docs) - matched; extra > 0 {
		problems = append(problems, fmt.Sprintf("%d visible documents have no row", extra))
	}
	if len(problems) > 0 {
		return fmt.Errorf("%d differences, first: %s", len(problems), strings.Join(problems[:min(3, len(problems))], "\n"))
	}
	return nil
}

// maintained is the index that the containers write to, which a restore replaces.
func maintained(t *testing.T) target {
	t.Helper()
	settings, err := os.ReadFile("../deploy/.env")
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	index := pipeline.Index
	if m := regexp.MustCompile(`(?m)^INDEXER_INDEX=(\S+)$`).FindSubmatch(settings); m != nil {
		index = string(m[1])
	}
	return target{topic: topic, index: index, alias: pipeline.Alias, group: pipeline.Group(index)}
}

// fingerprint is the same only if every column of every row is.
func fingerprint(t *testing.T) (sum string) {
	t.Helper()
	must(t, db.QueryRow(t.Context(), `SELECT concat_ws(' ',
		(SELECT count(*) || ':' || md5(string_agg(p::text, '|' ORDER BY id)) FROM products p),
		(SELECT count(*) || ':' || md5(string_agg(c::text, '|' ORDER BY code)) FROM categories c),
		(SELECT count(*) || ':' || md5(string_agg(b::text, '|' ORDER BY code)) FROM brands b))`).Scan(&sum))
	return sum
}

func mustMake(t *testing.T, args ...string) {
	t.Helper()
	// Replacing every node of the cluster takes about 8 minutes.
	if _, err := commandWithin(t, 20*time.Minute, "make", append([]string{"-C", ".."}, args...)...); err != nil {
		t.Fatalf("make %v: %v", args, err)
	}
}

var stepLine = regexp.MustCompile(`^step (\d)/`)

// makeUntil runs a target of restore.sh and kills it some time after it has begun the step, 0 for
// never.
func makeUntil(t *testing.T, step int, args ...string) (finished bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", append([]string{"-C", ".."}, args...)...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	r, w := io.Pipe()
	cmd.Stdout, cmd.Stderr = w, w
	must(t, cmd.Start())
	kill := func() { syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	defer kill()
	var log strings.Builder
	read := make(chan struct{})
	go func() {
		defer close(read)
		for lines := bufio.NewScanner(r); lines.Scan(); {
			fmt.Fprintln(&log, lines.Text())
			if m := stepLine.FindStringSubmatch(lines.Text()); m != nil && m[1] == strconv.Itoa(step) {
				time.AfterFunc(time.Duration(rand.N(3000))*time.Millisecond, kill)
			}
		}
	}()
	err := cmd.Wait()
	w.Close()
	<-read
	t.Logf("%v, to be killed in step %d: %v", args, step, err)
	killed := cmd.ProcessState.Sys().(syscall.WaitStatus).Signaled()
	if err != nil && !killed {
		t.Fatalf("%v: %v\n%s", args, err, log.String())
	}
	return err == nil
}

// category is a category that only one test uses, with its products.
type category struct {
	t        *testing.T
	code     string
	products []int64
}

// newCategory adds a category with this name and n products.
func newCategory(t *testing.T, name string, n int) *category {
	t.Helper()
	c := &category{t: t, code: uniqueName("cat")}
	t.Cleanup(func() {
		for _, sql := range []string{`DELETE FROM products WHERE category = $1 OR sku LIKE $1 || '-%'`, `DELETE FROM categories WHERE code = $1`} {
			if _, err := db.Exec(context.Background(), sql, c.code); err != nil {
				t.Error(err)
			}
		}
	})
	_, err := db.Exec(t.Context(), `INSERT INTO categories (code, name) VALUES ($1, $2)`, c.code, name)
	must(t, err)
	rows, err := db.Query(t.Context(), `
		INSERT INTO products (id, sku, name, description, category, brand, price)
		SELECT $2 + n, $1 || '-' || n, 'n', 'd', $1, 'it', 1 FROM generate_series(1, $3::bigint) n
		RETURNING id`, c.code, int64(1)<<55+time.Now().UnixNano(), n)
	must(t, err)
	c.products, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	must(t, err)
	return c
}

func (c *category) rename(name string) {
	c.t.Helper()
	_, err := db.Exec(c.t.Context(), `UPDATE categories SET name = $2 WHERE code = $1`, c.code, name)
	must(c.t, err)
}

// named counts the category's products that a search finds under this name of it.
func (c *category) named(tg target, name string) int {
	c.t.Helper()
	request(c.t, http.MethodPost, "/"+tg.index+"/_refresh", "")
	query, err := json.Marshal(map[string]any{"query": map[string]any{"bool": map[string]any{"filter": []any{
		map[string]any{"term": map[string]any{"category": c.code}},
		map[string]any{"term": map[string]any{"category_details.name.keyword": name}},
	}}}})
	must(c.t, err)
	status, body := request(c.t, http.MethodPost, "/"+tg.index+"/_count", string(query))
	var answer struct{ Count int }
	must(c.t, json.Unmarshal(body, &answer))
	if status != http.StatusOK {
		c.t.Fatalf("%d %s", status, body)
	}
	return answer.Count
}

func (c *category) waitNamed(tg target, name string, n int) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("%d documents with category name %q", n, name), func() error {
		if found := c.named(tg, name); found != n {
			return fmt.Errorf("%d", found)
		}
		return nil
	})
}

// waitConverged waits until every event is consumed and the alias matches
// Postgres. Changes may still be on their way to Kafka when it is called.
func waitConverged(t *testing.T, tg target) {
	t.Helper()
	waitDrained(t, tg)
	eventually(t, "converge", func() error { return compareWithPostgres(t, tg.alias) })
}

// load changes rows of its own until stop is called. Its products are in
// categories and of brands of its own too, and move between them. All of it is
// removed when the test ends.
type load struct {
	cancel  context.CancelFunc
	outages bool // go on after an error, because Postgres itself may go away
	size    loadSize
	fanout  *process // passes the renames on, if the load has one of its own
	codes   []string // of the categories, and also of the brands
	wg      sync.WaitGroup
	mu      sync.Mutex
	changes int
	renames int
	deleted []int64 // ids that no longer exist
	err     error
}

// loadSize limits what a load does to the change topic, which keeps everything.
type loadSize struct {
	words int           // most words in a description
	rows  int           // most products of each of the three connections
	pause time.Duration // between two renames. Each makes an event for every fourth product
}

func startLoad(t *testing.T) *load { return newLoad(t, false, false, usualLoad) }

var (
	usualLoad = loadSize{words: 1000, rows: 1000, pause: 200 * time.Millisecond}

	// The fault tests last long, and a huge change topic slows down every later test
	// that reads all of it.
	longLoad = loadSize{words: 1000, rows: 1000, pause: time.Second}

	// The topic of the cluster is on one disk three times.
	clusterLoad = loadSize{words: 100, rows: 500, pause: 3 * time.Second}
)

// startRenamingLoad returns a load that also changes the details of its categories
// and brands. It needs a fanout.
func startRenamingLoad(t *testing.T) *load { return newLoad(t, true, false, usualLoad) }

// startToughLoad returns a renaming load that goes on after Postgres was away.
func startToughLoad(t *testing.T, size loadSize) *load { return newLoad(t, true, true, size) }

func newLoad(t *testing.T, renames, outages bool, size loadSize) *load {
	ctx, cancel := context.WithCancel(t.Context())
	prefix := uniqueName("IT")
	l := &load{cancel: cancel, outages: outages, size: size}
	for i := range 4 {
		l.codes = append(l.codes, fmt.Sprintf("%s-%d", prefix, i))
	}
	t.Cleanup(func() {
		l.stop()
		for _, sql := range []string{
			`DELETE FROM products WHERE sku LIKE $1 || '%'`,
			`DELETE FROM categories WHERE code LIKE $1 || '%'`,
			`DELETE FROM brands WHERE code LIKE $1 || '%'`,
		} {
			if _, err := db.Exec(context.Background(), sql, prefix); err != nil {
				t.Error(err)
			}
		}
	})
	for _, table := range []string{"categories", "brands"} {
		_, err := db.Exec(ctx, `INSERT INTO `+table+` (code, name) SELECT c, 'New ' || c FROM unnest($1::text[]) c`, l.codes)
		must(t, err)
	}
	run := func(work func() error) {
		l.wg.Go(func() {
			if err := work(); err != nil {
				l.mu.Lock()
				l.err = err
				l.mu.Unlock()
			}
		})
	}
	for worker := range 3 {
		run(func() error {
			return l.run(ctx, fmt.Sprintf("%s-%d", prefix, worker), rand.New(rand.NewPCG(1, uint64(worker))))
		})
	}
	if renames {
		run(func() error { return l.rename(ctx, rand.New(rand.NewPCG(2, 0))) })
	}
	return l
}

// rename changes the details of one category or brand after another.
func (l *load) rename(ctx context.Context, r *rand.Rand) error {
	for n := 0; ctx.Err() == nil; n++ {
		table := []string{"categories", "brands"}[r.IntN(2)]
		change := []string{
			`name = $2`,
			`description = $2`,
			`name = $2, description = 'Näme and "description" ' || $2`,
		}[r.IntN(3)]
		_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE `+table+` SET `+change+` WHERE code = $1`,
			l.codes[r.IntN(len(l.codes))], fmt.Sprintf("Renamed <%d>", n))
		if err != nil && !l.outages {
			return err
		}
		if err == nil {
			l.mu.Lock()
			l.renames++
			l.mu.Unlock()
		}
		time.Sleep(l.size.pause)
	}
	return nil
}

func (l *load) stop() {
	l.cancel()
	l.wg.Wait()
}

func (l *load) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.changes
}

// Values that a careless pipeline would alter.
var (
	prices     = []string{"0.00", "0.10", "10.10", "1234567890.05", "9999999999.99"}
	attributes = []string{
		`{}`,
		`{"n": 9007199254740993, "price": 1.10, "nested": {"tags": ["a", "b"], "none": null}}`,
		`{"dotted.key": "x", "text": "<b>\"quoted\" & é 日本\n</b>"}`,
	}
)

func (l *load) run(ctx context.Context, prefix string, r *rand.Rand) error {
	const insert = `INSERT INTO products (id, sku, name, description, category, brand, price, stock, attributes)
		VALUES ($1, $2, $3, $4, $8, $9, $5::text::numeric, $6, $7::text::jsonb)`
	// Above 2^53, where a float64 no longer holds every integer.
	next := int64(1)<<53 + r.Int64N(1<<20)*2 + time.Now().UnixNano()&^1 + 1
	var live []int64
	code := func() string { return l.codes[r.IntN(len(l.codes))] }

	for n := 0; ctx.Err() == nil; n++ {
		values := func(id int64) []any {
			return []any{id, fmt.Sprintf("%s-%d", prefix, id), fmt.Sprintf("Näme <%d>", n), strings.Repeat("text ", r.IntN(l.size.words)),
				prices[r.IntN(len(prices))], r.IntN(1000), attributes[r.IntN(len(attributes))], code(), code()}
		}
		// A started change always finishes, so live and deleted stay correct.
		err := pgx.BeginFunc(context.WithoutCancel(ctx), db, func(tx pgx.Tx) error {
			exec := func(sql string, args ...any) error {
				_, err := tx.Exec(context.Background(), sql, args...)
				return err
			}
			op := r.IntN(10)
			switch {
			case op < 4 && len(live) < l.size.rows || len(live) < 5: // or a long test would give fanout more and more to do
				next += 2
				live = append(live, next)
				return exec(insert, values(next)...)
			case op < 6: // two changes to one row in one transaction
				id := live[r.IntN(len(live))]
				if err := exec(`UPDATE products SET stock = 0 WHERE id = $1`, id); err != nil {
					return err
				}
				return exec(`UPDATE products SET price = $2::text::numeric, stock = $3, updated_at = clock_timestamp() WHERE id = $1`,
					id, prices[r.IntN(len(prices))], r.IntN(1000))
			case op < 7: // move to another category, or another brand, or both
				return exec(`UPDATE products SET category = $2, brand = $3 WHERE id = $1`, live[r.IntN(len(live))], code(), code())
			case op < 9: // delete, then insert the same id again
				id := live[r.IntN(len(live))]
				if err := exec(`DELETE FROM products WHERE id = $1`, id); err != nil {
					return err
				}
				return exec(insert, values(id)...)
			default:
				i := r.IntN(len(live))
				id := live[i]
				live = append(live[:i], live[i+1:]...)
				l.mu.Lock()
				l.deleted = append(l.deleted, id)
				l.mu.Unlock()
				return exec(`DELETE FROM products WHERE id = $1`, id)
			}
		})
		if err != nil && !l.outages {
			return err
		}
		if err != nil {
			// The change may be committed or not, so ask which rows there are.
			time.Sleep(500 * time.Millisecond)
			if rows, err := db.Query(context.Background(), `SELECT id FROM products WHERE sku LIKE $1 || '-%'`, prefix); err == nil {
				if ids, err := pgx.CollectRows(rows, pgx.RowTo[int64]); err == nil {
					live = ids
				}
			}
			continue
		}
		l.mu.Lock()
		l.changes++
		l.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	return nil
}

// wait lets the load make n more changes.
func (l *load) wait(t *testing.T, n int) {
	t.Helper()
	goal := l.count() + n
	eventually(t, "load", func() error {
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.err != nil {
			t.Fatalf("load: %v", l.err)
		}
		if l.changes < goal {
			return fmt.Errorf("%d of %d changes", l.changes, goal)
		}
		return nil
	})
}
