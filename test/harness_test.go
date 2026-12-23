//go:build integration || faults || bench

package test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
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
)

const patience = 60 * time.Second

var (
	elasticsearchURL = env("ELASTICSEARCH_URL", "http://127.0.0.1:9200")

	indexerBinary    string
	reconcilerBinary string
	reindexerBinary  string
	loadgenBinary    string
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
		if out, err := exec.Command("go", "build", "-o", dir, "../cmd/indexer", "../cmd/reconciler", "../cmd/reindexer", "../cmd/loadgen").CombinedOutput(); err != nil {
			log.Printf("build: %v\n%s", err, out)
			return 1
		}
		indexerBinary = filepath.Join(dir, "indexer")
		reconcilerBinary = filepath.Join(dir, "reconciler")
		reindexerBinary = filepath.Join(dir, "reindexer")
		loadgenBinary = filepath.Join(dir, "loadgen")
		if db, err = pgxpool.New(context.Background(), databaseURL); err != nil {
			log.Print(err)
			return 1
		}
		defer db.Close()
		if kafka, err = kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner())); err != nil {
			log.Print(err)
			return 1
		}
		defer kafka.Close()
		admin = kadm.NewClient(kafka)
		return m.Run()
	}())
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// eventually polls until check returns nil, and fails the test with its last
// error if that takes too long.
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	within(t, patience, what, check)
}

func within(t *testing.T, limit time.Duration, what string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: gave up after %s: %v", what, limit, err)
		}
		time.Sleep(200 * time.Millisecond)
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
	_, err := admin.CreateTopic(ctx, partitions, 1, nil, name)
	must(t, err)
	_, err = admin.CreateTopic(ctx, 1, 1, dlqConfig, name+".dlq")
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

func productRow(id int64, name string) map[string]any {
	return map[string]any{
		"id": id, "sku": fmt.Sprintf("IT-%d", id), "name": name, "description": "d", "category": "c",
		"brand": "b", "price": "1.50", "currency": "USD", "stock": 1, "attributes": `{"a":1}`, "active": true,
		"created_at": "2026-01-02T03:04:05Z", "updated_at": "2026-01-02T03:04:05Z",
	}
}

// readAll returns every record now in the topic.
func readAll(t *testing.T, topic string) []*kgo.Record {
	t.Helper()
	ends, err := admin.ListEndOffsets(t.Context(), topic)
	must(t, err)
	must(t, ends.Error())
	want := 0
	ends.Each(func(o kadm.ListedOffset) { want += int(o.Offset) })
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic),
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

func launch(t *testing.T, binary string, args ...string) *process {
	t.Helper()
	p := &process{t: t, name: filepath.Base(binary), done: make(chan struct{})}
	p.cmd = exec.Command(binary, args...)
	p.cmd.Env = append(os.Environ(), "DATABASE_URL="+databaseURL, "KAFKA_BROKERS="+strings.Join(brokers, ","))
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
		p.t.Fatalf("indexer %d ended early: %v", p.cmd.Process.Pid, err)
	}
	out, err := p.wait()
	if err != nil {
		p.t.Fatalf("indexer %d after SIGTERM: %v", p.cmd.Process.Pid, err)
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
	resp, err := http.Get(address)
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
	cmd.Env = append(os.Environ(), "DATABASE_URL="+databaseURL, "KAFKA_BROKERS="+strings.Join(brokers, ","),
		"ELASTICSEARCH_URL="+elasticsearchURL)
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

func request(t *testing.T, method, path, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, elasticsearchURL+path, strings.NewReader(body))
	must(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	must(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	must(t, err)
	return resp.StatusCode, data
}

type document struct {
	Version int64
	SeqNo   int64
	Source  map[string]any
}

// documents returns everything in an index or alias, by id.
func documents(t *testing.T, name string) map[int64]document {
	t.Helper()
	if status, body := request(t, http.MethodPost, "/"+name+"/_refresh", ""); status != http.StatusOK {
		t.Fatalf("refresh %s: %d %s", name, status, body)
	}
	docs := map[int64]document{}
	const size = 1000
	after := ""
	for {
		status, body := request(t, http.MethodPost, "/"+name+"/_search",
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
// field by field. It does not use the indexer's own code.
func compareWithPostgres(t *testing.T, alias string) error {
	t.Helper()
	docs := documents(t, alias)
	rows, err := db.Query(t.Context(), `
		SELECT id, sku, name, description, category, brand, price::text, currency,
		       stock, attributes::text, active, created_at, updated_at
		FROM products`)
	must(t, err)
	var problems []string
	matched := 0
	var (
		id                                                                int64
		sku, name, description, category, brand, price, currency, attrsJS string
		stock                                                             int
		active                                                            bool
		created, updated                                                  time.Time
	)
	_, err = pgx.ForEachRow(rows, []any{&id, &sku, &name, &description, &category, &brand, &price, &currency,
		&stock, &attrsJS, &active, &created, &updated}, func() error {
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

// waitConverged waits until every event is consumed and the alias matches
// Postgres. Changes may still be on their way to Kafka when it is called.
func waitConverged(t *testing.T, tg target) {
	t.Helper()
	waitDrained(t, tg)
	eventually(t, "converge", func() error { return compareWithPostgres(t, tg.alias) })
}

// load changes rows of its own until stop is called. The rows are removed when
// the test ends.
type load struct {
	cancel  context.CancelFunc
	outages bool // go on after an error, because Postgres itself may go away
	wg      sync.WaitGroup
	mu      sync.Mutex
	changes int
	deleted []int64 // ids that no longer exist
	err     error
}

func startLoad(t *testing.T) *load { return newLoad(t, false) }

// startToughLoad returns a load that goes on after Postgres was away.
func startToughLoad(t *testing.T) *load { return newLoad(t, true) }

func newLoad(t *testing.T, outages bool) *load {
	ctx, cancel := context.WithCancel(t.Context())
	l := &load{cancel: cancel, outages: outages}
	prefix := uniqueName("IT")
	t.Cleanup(func() {
		l.stop()
		if _, err := db.Exec(context.Background(), `DELETE FROM products WHERE sku LIKE $1 || '%'`, prefix); err != nil {
			t.Error(err)
		}
	})
	for worker := range 3 {
		l.wg.Go(func() {
			err := l.run(ctx, fmt.Sprintf("%s-%d", prefix, worker), rand.New(rand.NewPCG(1, uint64(worker))))
			if err != nil {
				l.mu.Lock()
				l.err = err
				l.mu.Unlock()
			}
		})
	}
	return l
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
		VALUES ($1, $2, $3, $4, 'it', 'it', $5::text::numeric, $6, $7::text::jsonb)`
	// Above 2^53, where a float64 no longer holds every integer.
	next := int64(1)<<53 + r.Int64N(1<<20)*2 + time.Now().UnixNano()&^1 + 1
	var live []int64

	for n := 0; ctx.Err() == nil; n++ {
		values := func(id int64) []any {
			return []any{id, fmt.Sprintf("%s-%d", prefix, id), fmt.Sprintf("Näme <%d>", n), strings.Repeat("text ", r.IntN(1000)),
				prices[r.IntN(len(prices))], r.IntN(1000), attributes[r.IntN(len(attributes))]}
		}
		// A started change always finishes, so live and deleted stay correct.
		err := pgx.BeginFunc(context.WithoutCancel(ctx), db, func(tx pgx.Tx) error {
			exec := func(sql string, args ...any) error {
				_, err := tx.Exec(context.Background(), sql, args...)
				return err
			}
			op := r.IntN(10)
			switch {
			case op < 4 || len(live) < 5:
				next += 2
				live = append(live, next)
				return exec(insert, values(next)...)
			case op < 7: // two changes to one row in one transaction
				id := live[r.IntN(len(live))]
				if err := exec(`UPDATE products SET stock = 0 WHERE id = $1`, id); err != nil {
					return err
				}
				return exec(`UPDATE products SET price = $2::text::numeric, stock = $3, updated_at = clock_timestamp() WHERE id = $1`,
					id, prices[r.IntN(len(prices))], r.IntN(1000))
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
