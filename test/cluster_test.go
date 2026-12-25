//go:build cluster

// These tests take nodes of the cluster away, so none of them is parallel, and nothing
// else may use the stack meanwhile. A "machine" is one Kafka and one Elasticsearch node
// that go away together.

package test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"elastic-proj/internal/pipeline"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func init() { needNodes = 3 }

type machine int

var machines = []machine{1, 2, 3}

func (m machine) node(kind string) string {
	if m == 1 {
		return kind
	}
	return fmt.Sprintf("%s-%d", kind, m)
}

func (m machine) kafka() string         { return m.node("kafka") }
func (m machine) elasticsearch() string { return m.node("elasticsearch") }
func (m machine) both() []string        { return []string{m.kafka(), m.elasticsearch()} }

func machineOf(t *testing.T, node string) machine {
	t.Helper()
	for _, m := range machines {
		if slices.Contains(m.both(), node) {
			return m
		}
	}
	t.Fatalf("no machine has a node %q", node)
	return 0
}

// others returns the machines except these.
func others(except ...machine) []machine {
	return slices.DeleteFunc(slices.Clone(machines), func(m machine) bool { return slices.Contains(except, m) })
}

// goOnWithin is how soon after a fault a new change must be searchable, with the machine
// still away. Nothing resets the connections to a machine that is frozen or cut off:
// Elasticsearch gives such a node up after 30 seconds, and writes wait for that. Then the
// indexer may have to find another coordinator for its group.
//
// If the frozen node was the master, the others first choose a new one, which waits half a
// minute for its answer, and gives it up half a minute later.
const goOnWithoutMaster = 150 * time.Second

var goOnWithin = map[string]time.Duration{
	"stop": 45 * time.Second,
	"kill": 45 * time.Second,
	// Shorter than the 90 seconds after which the indexer would give up any request.
	"pause": 60 * time.Second,
	"cut":   60 * time.Second,
	// The node still answers clients, so they do not leave it. The indexer waits for a
	// write to it as long as for any other, which is 90 seconds.
	"isolate": 150 * time.Second,
}

func docker(args ...string) (string, error) {
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		err = fmt.Errorf("docker %v: %w: %s", args, err, out)
	}
	return strings.TrimSpace(string(out)), err
}

// container is what Docker says about one.
type container struct {
	ID    string `json:"Id"`
	State struct {
		Status string
	}
	NetworkSettings struct {
		Networks map[string]struct{ IPAddress string }
	}
	Mounts []struct{ Type, Name string }
}

func inspect(service string) (c container, err error) {
	id, err := composeCommand(context.Background(), "ps", "-aq", service).Output()
	if err != nil || len(bytes.TrimSpace(id)) == 0 {
		return c, fmt.Errorf("no container of %s: %w", service, err)
	}
	out, err := docker("inspect", "-f", "{{json .}}", string(bytes.TrimSpace(id)))
	if err != nil {
		return c, err
	}
	return c, json.Unmarshal([]byte(out), &c)
}

func (c container) running() bool { return c.State.Status == "running" }
func (c container) in(network string) bool {
	return c.NetworkSettings.Networks[network].IPAddress != ""
}

// network returns the name of the stack's network. Postgres is never cut off from it.
func network() (string, error) {
	c, err := inspect("postgres")
	if err != nil {
		return "", err
	}
	for name := range c.NetworkSettings.Networks {
		return name, nil
	}
	return "", errors.New("the stack has no network")
}

// elsewhere is a network of its own. Docker publishes the ports of a container that is in
// any network, so clients reach a node there, but the other nodes do not.
func elsewhere(network string) string { return network + "-elsewhere" }

// lost is a set of nodes that went away.
type lost struct {
	how       string
	services  []string
	hadMaster bool
	since     time.Time
}

// lose takes nodes away. Whatever happens to the test, the whole cluster comes back
// before the test's other cleanups, which need it.
func lose(t *testing.T, how string, services ...string) *lost {
	t.Helper()
	l := &lost{how: how, services: services}
	if slices.ContainsFunc(services, func(s string) bool { return strings.HasPrefix(s, "elasticsearch") }) && sees(len(machines)) == nil {
		l.hadMaster = slices.Contains(services, master(t).elasticsearch())
	}
	t.Cleanup(func() { restore(t) })
	if how == "cut" || how == "isolate" {
		name, err := network()
		must(t, err)
		if how == "isolate" {
			_, err = docker("network", "create", elsewhere(name))
			must(t, err)
			for _, m := range machines {
				if slices.Contains(services, m.elasticsearch()) {
					lonely.Store(elasticsearchNodes[m-1])
				}
			}
		}
		for _, s := range services {
			c, err := inspect(s)
			must(t, err)
			if how == "isolate" {
				_, err = docker("network", "connect", elsewhere(name), c.ID)
				must(t, err)
			}
			_, err = docker("network", "disconnect", name, c.ID)
			must(t, err)
		}
	} else {
		compose(t, append([]string{how}, services...)...)
	}
	l.since = time.Now()
	l.mustBeAway(t)
	t.Logf("%s %v", how, services)
	return l
}

func (l *lost) mustBeAway(t *testing.T) {
	t.Helper()
	name, err := network()
	must(t, err)
	for _, s := range l.services {
		c, err := inspect(s)
		must(t, err)
		away := map[string]bool{
			"stop": c.State.Status == "exited", "kill": c.State.Status == "exited",
			"pause": c.State.Status == "paused", "cut": c.running() && !c.in(name) && !c.in(elsewhere(name)),
			"isolate": c.running() && !c.in(name) && c.in(elsewhere(name)),
		}[l.how]
		if !away {
			t.Fatalf("%s is not away after %q: %s, networks %v", s, l.how, c.State.Status, c.NetworkSettings.Networks)
		}
	}
}

// giveBack lets the nodes return, as they went, and does not wait for them.
func (l *lost) giveBack(t *testing.T) {
	t.Helper()
	defer lonely.Store("")
	l.mustBeAway(t)
	t.Logf("%v come back after %s", l.services, time.Since(l.since).Round(time.Second))
	switch l.how {
	case "pause":
		compose(t, append([]string{"unpause"}, l.services...)...)
	case "cut", "isolate":
		for _, s := range l.services {
			must(t, connect(s))
		}
	default:
		compose(t, append([]string{"start"}, l.services...)...)
	}
}

// addresses are the ones that the Compose file gives to the nodes.
var addresses = sync.OnceValues(func() (map[string]string, error) {
	out, err := composeCommand(context.Background(), "config", "--format", "json").Output()
	if err != nil {
		return nil, err
	}
	var config struct {
		Services map[string]struct {
			Networks map[string]struct {
				Address string `json:"ipv4_address"`
			}
		}
	}
	err = json.Unmarshal(out, &config)
	found := map[string]string{}
	for name, s := range config.Services {
		found[name] = s.Networks["default"].Address
	}
	return found, err
})

func connect(service string) error {
	all, err := addresses()
	if err != nil {
		return err
	}
	name, err := network()
	if err != nil {
		return err
	}
	c, err := inspect(service)
	if err != nil {
		return err
	}
	if _, err := docker("network", "connect", "--ip", all[service], "--alias", service, name, c.ID); err != nil {
		return err
	}
	if c.in(elsewhere(name)) {
		_, err = docker("network", "disconnect", elsewhere(name), c.ID)
	}
	return err
}

// restore makes the cluster whole from any state that a test can leave behind.
func restore(t *testing.T) {
	t.Helper()
	name, err := network()
	must(t, err)
	var services []string
	for _, m := range machines {
		for _, s := range m.both() {
			services = append(services, s)
			c, err := inspect(s)
			if err != nil {
				t.Logf("restore: %v", err) // "up" below makes a new one
				continue
			}
			if c.State.Status == "paused" {
				if _, err := docker("unpause", c.ID); err != nil {
					t.Errorf("restore: %v", err)
				}
			}
			if c.running() && !c.in(name) {
				if err := connect(s); err != nil {
					t.Errorf("restore: %v", err)
				}
			}
		}
	}
	if out, err := composeCommand(context.Background(), append([]string{"up", "-d", "--no-deps", "--no-recreate"}, services...)...).CombinedOutput(); err != nil {
		t.Errorf("restore: %v\n%s", err, out)
	}
	docker("network", "rm", elsewhere(name)) // which exists only after "isolate"
	lonely.Store("")
	waitWhole(t)
}

// waitWhole waits until every node is there and has every copy that it should.
func waitWhole(t *testing.T) {
	t.Helper()
	started := time.Now()
	last := started
	within(t, 5*time.Minute, "the cluster is whole", func() error {
		err := whole()
		if err != nil && time.Since(last) > 15*time.Second {
			last = time.Now()
			t.Logf("not whole after %s: %v", time.Since(started).Round(time.Second), err)
		}
		return err
	})
	if took := time.Since(started); took > 5*time.Second {
		t.Logf("whole after %s", took.Round(time.Second))
	}
}

func whole() error {
	name, err := network()
	if err != nil {
		return err
	}
	all, err := addresses()
	if err != nil {
		return err
	}
	for _, m := range machines {
		for _, s := range m.both() {
			// Not whether Docker calls it healthy, which it finds out only once a minute.
			c, err := inspect(s)
			if err != nil || !c.running() || !c.in(name) {
				return fmt.Errorf("%s is %s, networks %v, %v", s, c.State.Status, c.NetworkSettings.Networks, err)
			}
			if now := c.NetworkSettings.Networks[name].IPAddress; now != all[s] {
				return fmt.Errorf("%s has the address %s, want %q", s, now, all[s])
			}
		}
	}
	if err := sees(len(machines)); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Each broker for itself, because one that lost touch with the others goes on giving the
	// answers that were right before.
	var first *kmsg.MetadataResponse
	for _, m := range machines {
		answer, err := kafka.Broker(int(m)).Request(ctx, kmsg.NewPtrMetadataRequest())
		if err != nil {
			return fmt.Errorf("%s: %w", m.kafka(), err)
		}
		now := answer.(*kmsg.MetadataResponse)
		slices.SortFunc(now.Topics, func(a, b kmsg.MetadataResponseTopic) int { return cmp.Compare(*a.Topic, *b.Topic) })
		for _, topic := range now.Topics {
			if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
				return fmt.Errorf("%s: topic %s: %w", m.kafka(), *topic.Topic, err)
			}
			slices.SortFunc(topic.Partitions, func(a, b kmsg.MetadataResponseTopicPartition) int {
				return cmp.Compare(a.Partition, b.Partition)
			})
			for i, p := range topic.Partitions {
				slices.Sort(p.ISR)
				slices.Sort(p.OfflineReplicas)
				if replicas := slices.Compact(slices.Sorted(slices.Values(p.Replicas))); len(replicas) != 3 || len(p.ISR) != 3 {
					return fmt.Errorf("partition %d of %s has copies on %v, in sync on %v, says %s", p.Partition, *topic.Topic, p.Replicas, p.ISR, m.kafka())
				}
				topic.Partitions[i] = p
			}
		}
		if first == nil {
			first = now
		} else if !reflect.DeepEqual(first.Topics, now.Topics) {
			return fmt.Errorf("%s and %s do not agree on the topics", machines[0].kafka(), m.kafka())
		}
	}
	return nil
}

type clusterHealth struct {
	Status       string
	Nodes        int `json:"number_of_nodes"`
	Relocating   int `json:"relocating_shards"`
	Initializing int `json:"initializing_shards"`
}

// health asks the nodes one after another.
func health(path string) (h clusterHealth, err error) {
	for _, node := range elasticsearchNodes {
		var body []byte
		var status int
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		status, body, err = askNode(ctx, node, http.MethodGet, "/_cluster/health"+path+"?master_timeout=2s", "")
		cancel()
		if err == nil && status != http.StatusOK {
			err = fmt.Errorf("%d %s", status, body)
		}
		if err == nil {
			return h, json.Unmarshal(body, &h)
		}
	}
	return h, err
}

// sees returns an error unless both clusters have n nodes, and all copies that they can
// have with so many.
func sees(n int) error {
	h, err := health("")
	if err != nil {
		return err
	}
	if h.Nodes != n || n == len(machines) && (h.Status != "green" || h.Relocating+h.Initializing > 0) {
		return fmt.Errorf("elasticsearch: %+v", h)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kafkas, err := admin.ListBrokers(ctx)
	if err == nil && len(kafkas) != n {
		err = fmt.Errorf("%d Kafka brokers", len(kafkas))
	}
	return err
}

// shardCopy is one copy of an index.
type shardCopy struct{ Prirep, State, Node, ID string }

// copiesOf returns the copies of the index, which has one shard, the primary first.
func copiesOf(t *testing.T, index string) []shardCopy {
	t.Helper()
	status, body := request(t, http.MethodGet, "/_cat/shards/"+index+"?format=json&h=prirep,state,node,id", "")
	var copies []shardCopy
	if err := json.Unmarshal(body, &copies); status != http.StatusOK || err != nil || len(copies) == 0 {
		t.Fatalf("copies of %s: %d %s", index, status, body)
	}
	slices.SortFunc(copies, func(a, b shardCopy) int { return cmp.Compare(a.Prirep, b.Prirep) }) // "p", "r"
	return copies
}

func primaryOf(t *testing.T, index string) machine {
	t.Helper()
	first := copiesOf(t, index)[0]
	if first.Prirep != "p" || first.State != "STARTED" {
		t.Fatalf("index %s has no primary: %+v", index, first)
	}
	return machineOf(t, first.Node)
}

// controller returns the machine whose Kafka node leads the controllers. The metadata
// that clients get names any broker, so this asks for the state of the quorum.
func controller(t *testing.T) machine {
	t.Helper()
	ask := kmsg.NewPtrDescribeQuorumRequest()
	topic := kmsg.NewDescribeQuorumRequestTopic()
	topic.Topic = "__cluster_metadata"
	topic.Partitions = []kmsg.DescribeQuorumRequestTopicPartition{{Partition: 0}}
	ask.Topics = append(ask.Topics, topic)
	answer, err := ask.RequestWith(t.Context(), kafka)
	must(t, err)
	if len(answer.Topics) != 1 || len(answer.Topics[0].Partitions) != 1 || answer.Topics[0].Partitions[0].LeaderID < 1 {
		t.Fatalf("no leader of the controllers: %+v", answer)
	}
	return machine(answer.Topics[0].Partitions[0].LeaderID)
}

func master(t *testing.T) machine {
	t.Helper()
	status, body := request(t, http.MethodGet, "/_cat/master?h=node", "")
	if status != http.StatusOK {
		t.Fatalf("master: %d %s", status, body)
	}
	return machineOf(t, strings.TrimSpace(string(body)))
}

// ledger counts the stock of a few rows up by one, one commit at a time. The final state
// alone would hide a lost change that a later one covers. Here every value must be in
// the change topic.
type ledger struct {
	t      *testing.T
	ids    []int64
	from   map[int32]int64
	cancel context.CancelFunc
	done   chan struct{}
	err    error

	mu     chan struct{} // guards stocks
	stocks []int64       // as committed, by position in ids
}

// The ids are fixed, and enough to have some in every partition.
const (
	ledgerRows  = 24
	firstLedger = int64(1) << 56
)

func startLedger(t *testing.T) *ledger {
	t.Helper()
	l := &ledger{t: t, from: map[int32]int64{}, done: make(chan struct{}), mu: make(chan struct{}, 1), stocks: make([]int64, ledgerRows)}
	for i := range int64(ledgerRows) {
		l.ids = append(l.ids, firstLedger+i)
	}
	remove := func(ctx context.Context) {
		if _, err := db.Exec(ctx, `DELETE FROM products WHERE id = ANY($1)`, l.ids); err != nil {
			t.Error(err)
		}
	}
	remove(t.Context()) // an interrupted test may have left them behind
	ends, err := admin.ListEndOffsets(t.Context(), topic)
	must(t, err)
	must(t, ends.Error())
	for partition, end := range ends[topic] {
		l.from[partition] = end.Offset
	}
	_, err = db.Exec(t.Context(), `
		INSERT INTO products (id, sku, name, description, category, brand, price, stock)
		SELECT id, 'LEDGER-' || id, 'Ledger', 'd', 'it', 'it', 1, 0 FROM unnest($1::bigint[]) id`, l.ids)
	must(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	l.cancel = cancel
	go l.run(ctx)
	t.Cleanup(func() {
		l.stop()
		remove(context.Background())
	})
	return l
}

func (l *ledger) run(ctx context.Context) {
	defer close(l.done)
	for n := 0; ctx.Err() == nil; n++ {
		i := n % len(l.ids)
		var stock int64
		// A started change always finishes, so stocks is what Postgres has.
		if l.err = db.QueryRow(context.WithoutCancel(ctx), `UPDATE products SET stock = stock + 1 WHERE id = $1 RETURNING stock`, l.ids[i]).Scan(&stock); l.err != nil {
			return
		}
		l.mu <- struct{}{}
		l.stocks[i] = stock
		<-l.mu
		time.Sleep(20 * time.Millisecond)
	}
}

func (l *ledger) stop() {
	l.cancel()
	<-l.done
}

func (l *ledger) committed() map[int64]int64 {
	l.mu <- struct{}{}
	defer func() { <-l.mu }()
	stocks := map[int64]int64{}
	for i, id := range l.ids {
		stocks[id] = l.stocks[i]
	}
	return stocks
}

// check reads the topic and requires every value of every row, in order. Values may
// come again, when Debezium resumes, but then what follows them must come again too.
func (l *ledger) check() {
	t := l.t
	t.Helper()
	l.stop()
	must(t, l.err)
	ends, err := admin.ListEndOffsets(t.Context(), topic)
	must(t, err)
	must(t, ends.Error())
	offsets := map[int32]kgo.Offset{}
	left := map[int32]bool{}
	for partition, from := range l.from {
		offsets[partition] = kgo.NewOffset().At(from)
		left[partition] = from < ends[topic][partition].Offset
	}
	maps.DeleteFunc(left, func(_ int32, any bool) bool { return !any })
	consumer, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: offsets}))
	must(t, err)
	defer consumer.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*patience)
	defer cancel()
	last, seen := map[int64]int64{}, map[int64]bool{}
	partitions := map[int32]bool{}
	repeated := 0
	for len(left) > 0 {
		fetches := consumer.PollFetches(ctx)
		must(t, fetches.Err())
		fetches.EachRecord(func(r *kgo.Record) {
			if r.Offset+1 >= ends[topic][r.Partition].Offset {
				delete(left, r.Partition)
			}
			var key struct{ ID int64 }
			var event struct{ After *struct{ Stock int64 } }
			if json.Unmarshal(r.Key, &key) != nil || !slices.Contains(l.ids, key.ID) || len(r.Value) == 0 {
				return
			}
			must(t, json.Unmarshal(r.Value, &event))
			if event.After == nil {
				return // the rows of an earlier test go
			}
			stock := event.After.Stock
			switch {
			case !seen[key.ID] && stock != 0:
				t.Errorf("row %d begins at %d", key.ID, stock)
			case stock > last[key.ID]+1:
				t.Errorf("row %d: the values %d to %d are missing before offset %d of partition %d", key.ID, last[key.ID]+1, stock-1, r.Offset, r.Partition)
			case seen[key.ID] && stock <= last[key.ID]:
				repeated++
			}
			last[key.ID], seen[key.ID], partitions[r.Partition] = stock, true, true
		})
	}
	total := int64(0)
	for id, stock := range l.committed() {
		if last[id] != stock {
			t.Errorf("row %d ends at %d in the topic and at %d in Postgres", id, last[id], stock)
		}
		total += stock
	}
	if len(partitions) != len(l.from) || total < 100 {
		t.Errorf("%d values in %d of %d partitions prove too little", total, len(partitions), len(l.from))
	}
	t.Logf("ledger: all %d values are in the topic, in order; %d came again", total, repeated)
}

// watcher searches for the rows of the ledger all the time. It is a client as an
// application should have one: after an error or 3 seconds, it asks the next node.
type watcher struct {
	cancel context.CancelFunc
	done   chan struct{}

	mu      chan struct{} // guards the rest
	stocks  map[int64]int64
	last    time.Time
	longest time.Duration
	broken  error
}

func startWatcher(t *testing.T, alias string, ids []int64) *watcher {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	w := &watcher{cancel: cancel, done: make(chan struct{}), mu: make(chan struct{}, 1), last: time.Now()}
	query, err := json.Marshal(map[string]any{"size": len(ids), "_source": []string{"id", "stock"}, "query": map[string]any{"terms": map[string]any{"id": ids}}})
	must(t, err)
	go func() {
		defer close(w.done)
		for node := 0; ctx.Err() == nil; {
			nodes := currentNodes()
			stocks, err := searchStocks(ctx, nodes[node%len(nodes)], alias, string(query))
			if err != nil {
				node++
				time.Sleep(20 * time.Millisecond)
				continue
			}
			w.mu <- struct{}{}
			if len(stocks) != len(ids) && w.broken == nil {
				w.broken = fmt.Errorf("a search found %d of %d rows", len(stocks), len(ids))
			}
			w.longest = max(w.longest, time.Since(w.last))
			w.last, w.stocks = time.Now(), stocks
			<-w.mu
			time.Sleep(50 * time.Millisecond)
		}
	}()
	t.Cleanup(w.stop)
	return w
}

func searchStocks(ctx context.Context, node, alias, query string) (map[int64]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	status, body, err := askNode(ctx, node, http.MethodPost, "/"+alias+"/_search?allow_partial_search_results=false", query)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("%d %s", status, body)
	}
	var answer struct {
		Hits struct {
			Hits []struct {
				Source struct{ ID, Stock int64 } `json:"_source"`
			}
		}
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, err
	}
	stocks := map[int64]int64{}
	for _, h := range answer.Hits.Hits {
		stocks[h.Source.ID] = h.Source.Stock
	}
	return stocks, nil
}

func (w *watcher) stop() {
	w.cancel()
	<-w.done
}

// shows returns an error unless the last search found at least these values.
func (w *watcher) shows(want map[int64]int64) error {
	w.mu <- struct{}{}
	defer func() { <-w.mu }()
	behind := 0
	for id, stock := range want {
		if w.stocks[id] < stock {
			behind++
		}
	}
	if behind > 0 {
		return fmt.Errorf("%d of %d rows are not up to date in the search", behind, len(want))
	}
	return nil
}

// longestGap returns the longest time without a successful search, up to now, and
// begins anew.
func (w *watcher) longestGap(t *testing.T) time.Duration {
	t.Helper()
	w.mu <- struct{}{}
	defer func() { <-w.mu }()
	if w.broken != nil {
		t.Error(w.broken)
	}
	longest := max(w.longest, time.Since(w.last))
	w.longest = 0
	return longest
}

// auditor runs one reconciler after another. Each may say that it cannot tell, but none
// may report a difference: it would have believed a copy that lags behind.
type auditor struct {
	cancel  context.CancelFunc
	done    chan struct{}
	agreed  atomic.Int64
	unclear []string // what those said that could not tell
	wrong   string
}

func startAuditor(t *testing.T, tg target, nodes []string) *auditor {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	a := &auditor{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		for ctx.Err() == nil {
			started := time.Now()
			out, err := exec.CommandContext(ctx, reconcilerBinary, "-elasticsearch", strings.Join(nodes, ","), "-dsn", databaseURL,
				"-brokers", strings.Join(brokers, ","), "-index", tg.index, "-group", tg.group, "-topic", tg.topic).CombinedOutput()
			code := 0
			if exit, ok := errors.AsType[*exec.ExitError](err); ok {
				code = exit.ExitCode()
			} else if err != nil {
				code = -1
			}
			if ctx.Err() != nil {
				return // it was killed
			}
			switch {
			case code == inSync:
				a.agreed.Add(1)
			case code == undetermined:
				a.unclear = append(a.unclear, fmt.Sprintf("%s, after %s:\n%s", time.Now().Format(time.TimeOnly), time.Since(started).Round(time.Second), out))
			case a.wrong == "":
				a.wrong = fmt.Sprintf("exit code %d, %v:\n%s", code, err, out)
			}
			time.Sleep(time.Second)
		}
	}()
	t.Cleanup(func() {
		a.stop()
		if t.Failed() {
			for _, why := range a.unclear {
				t.Logf("a reconciler could not tell at %s", why)
			}
		}
	})
	return a
}

func (a *auditor) stop() {
	a.cancel()
	<-a.done
}

// check requires that one more reconciler finds everything in sync, now that the cluster
// can answer, and that none was wrong before.
// check is for when nothing changes any more. Until then a reconciler may never be able to
// tell: the ledger changes each row twice a second, and a change can take longer to arrive.
func (a *auditor) check(t *testing.T) {
	t.Helper()
	before := a.agreed.Load()
	within(t, 3*time.Minute, "a reconciler comes to a conclusion", func() error {
		if a.agreed.Load() == before {
			return errors.New("none yet")
		}
		return nil
	})
	a.stop()
	if a.wrong != "" {
		t.Errorf("a reconciler was wrong: %s", a.wrong)
	}
	t.Logf("reconcilers all along: %d found all in sync, %d could not tell", a.agreed.Load(), len(a.unclear))
}

// scene is everything that runs while a fault happens.
type scene struct {
	t       *testing.T
	tg      target
	changes *load
	ledger  *ledger
	watcher *watcher
	auditor *auditor
	indexer *process
	letters int64
}

// newScene builds the index and starts everything except the indexer.
func newScene(t *testing.T) *scene {
	t.Helper()
	waitWhole(t)
	s := &scene{t: t, tg: newTarget(t, topic), letters: deadLetters(t)}
	s.changes = startToughLoad(t, clusterLoad)
	s.changes.fanout = startFanout(t)
	s.ledger = startLedger(t)
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, s.tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	return s
}

// begin starts an indexer that uses the Elasticsearch node of this machine for as long
// as it can, and waits until all is well.
func (s *scene) begin(first machine) {
	t := s.t
	t.Helper()
	i := int(first) - 1
	nodes := slices.Concat(elasticsearchNodes[i:], elasticsearchNodes[:i])
	s.indexer = startVisible(t, s.tg, "-elasticsearch", strings.Join(nodes, ","))
	waitDrained(t, s.tg)
	s.changes.wait(t, 100)
	waitDrained(t, s.tg)
	waitWhole(t) // the new index has both copies
	s.watcher = startWatcher(t, s.tg.alias, s.ledger.ids)
	s.goesOn(patience)
	if gap := s.watcher.longestGap(t); gap > 5*time.Second {
		t.Fatalf("no search for %s before the fault", gap)
	}
	s.auditor = startAuditor(t, s.tg, nodes)
	mustRun(t, s.changes.fanout) // or the fault would get the blame
	mustRun(t, s.indexer)
}

func deadLetters(t *testing.T) int64 {
	t.Helper()
	return endsOfTopic(t, topic+".dlq")
}

func endsOfTopic(t *testing.T, name string) (total int64) {
	t.Helper()
	ends, err := admin.ListEndOffsets(t.Context(), name)
	must(t, err)
	must(t, ends.Error())
	for _, end := range ends[name] {
		total += end.Offset
	}
	return total
}

// goesOn requires that what is committed now becomes searchable within the limit, and
// returns how long that took.
func (s *scene) goesOn(limit time.Duration) time.Duration {
	s.t.Helper()
	started := time.Now()
	time.Sleep(time.Second) // every row changes in that time
	want := s.ledger.committed()
	within(s.t, limit, "changes made since are searchable", func() error { return s.watcher.shows(want) })
	took := time.Since(started)
	s.t.Logf("changes were searchable after %s, at most %s", took.Round(100*time.Millisecond), limit.Round(time.Second))
	return took
}

// catchesUp is for an outage during which nothing could be written. What was committed
// meanwhile comes first, and may take no longer than the outage did.
func (s *scene) catchesUp(l *lost) {
	s.t.Helper()
	waitWhole(s.t)
	s.goesOn(time.Since(l.since))
}

// goesOnWithout requires the same of an outage: that direct changes and passed-on ones
// go through while the nodes are away, and keep doing so once the cluster has noticed.
func (s *scene) goesOnWithout(l *lost, n int) {
	t := s.t
	t.Helper()
	limit := goOnWithin[l.how]
	if l.hadMaster && l.how != "stop" && l.how != "kill" {
		limit = max(limit, goOnWithoutMaster)
	}
	took := s.goesOn(limit)
	l.mustBeAway(t)
	t.Logf("changes made after the fault were searchable %s after it", time.Since(l.since).Round(100*time.Millisecond))

	// The index can be written to again, and everything else has to follow within a minute.
	c := newCategory(t, "old", 5)
	c.waitNamed(s.tg, "old", 5)
	c.rename("new")
	renamed := time.Now()
	c.waitNamed(s.tg, "new", 5)
	t.Logf("a new name was passed on in %s", time.Since(renamed).Round(100*time.Millisecond))

	within(t, limit, fmt.Sprintf("both clusters have %d nodes", n), func() error { return sees(n) })
	time.Sleep(time.Until(l.since.Add(45 * time.Second)))
	steady := s.goesOn(20 * time.Second)
	gap := s.watcher.longestGap(t)
	l.mustBeAway(t)
	t.Logf("away for %s: first changes after %s, later ones after %s; longest time without a search %s",
		time.Since(l.since).Round(time.Second), took.Round(100*time.Millisecond), steady.Round(100*time.Millisecond), gap.Round(100*time.Millisecond))
	if gap > limit {
		t.Errorf("no search succeeded for %s", gap)
	}
	mustRun(t, s.indexer)
}

// finish requires that nothing was lost and that all copies are equal.
func (s *scene) finish() {
	t := s.t
	t.Helper()
	waitWhole(t)
	s.goesOn(patience)
	s.watcher.longestGap(t)
	s.watcher.stop()
	s.ledger.stop()
	finish(t, s.tg, s.changes)
	s.auditor.check(t)
	mustRun(t, s.indexer)
	s.ledger.check()
	waitWhole(t)
	compareCopies(t, s.tg.index)
	if n := deadLetters(t); n != s.letters {
		t.Errorf("%d events became dead letters", n-s.letters)
	}
	connectorRuns(t)
}

// compareCopies reads both copies of an index, each for itself, and requires that they
// are equal once nobody writes to it.
func compareCopies(t *testing.T, index string) {
	t.Helper()
	copies := copiesOf(t, index)
	if len(copies) != 2 || copies[0].State != "STARTED" || copies[1].State != "STARTED" || copies[0].Node == copies[1].Node {
		t.Fatalf("index %s has the copies %+v, want two on two nodes", index, copies)
	}
	read := func(c shardCopy) map[int64]document {
		return documentsFrom(t, index, "&preference=_only_nodes:"+c.ID)
	}
	first := read(copies[0])
	var second map[int64]document
	// fanout may still touch rows whose documents are right already, so only what did not
	// change meanwhile says something about the copies.
	eventually(t, "nobody writes to the index", func() error {
		before := first
		second = read(copies[1])
		if first = read(copies[0]); !reflect.DeepEqual(before, first) {
			return errors.New("it changed between two reads")
		}
		return nil
	})
	differ := 0
	for id, d := range first {
		if other := second[id]; !reflect.DeepEqual(d, other) {
			if differ++; differ <= 3 {
				a, _ := json.Marshal(d)
				b, _ := json.Marshal(other)
				t.Errorf("document %d is on %s\n%s\nand on %s\n%s", id, copies[0].Node, a, copies[1].Node, b)
			}
		}
	}
	if differ > 0 || len(first) != len(second) || len(first) < ledgerRows {
		t.Errorf("%d documents on %s, %d on %s, %d differ", len(first), copies[0].Node, len(second), copies[1].Node, differ)
	}
	t.Logf("both copies hold the same %d documents", len(first))
}

func connectorRuns(t *testing.T) {
	t.Helper()
	resp, err := web.Get("http://127.0.0.1:" + env("CONNECT_PORT", "8083") + "/connectors?expand=status")
	must(t, err)
	defer resp.Body.Close()
	var connectors map[string]struct {
		Status struct {
			Connector struct{ State string }
			Tasks     []struct{ State, Trace string }
		}
	}
	must(t, json.NewDecoder(resp.Body).Decode(&connectors))
	if len(connectors) != 1 {
		t.Fatalf("%d connectors", len(connectors))
	}
	for name, c := range connectors {
		if c.Status.Connector.State != "RUNNING" || len(c.Status.Tasks) != 1 || c.Status.Tasks[0].State != "RUNNING" {
			t.Errorf("connector %s: %+v", name, c.Status)
		}
	}
}

// A typing error in an environment variable would go unnoticed until a node is lost.
func TestReplicationSettings(t *testing.T) {
	newTopic(t, 6, nil) // one that is made with the defaults, as all are
	tg := newTarget(t, topic)
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	waitWhole(t) // which reads the number of copies of every partition

	topics, err := admin.ListTopicsWithInternal(t.Context())
	must(t, err)
	for _, name := range []string{topic, topic + ".dlq", categoryTopic, brandTopic, "connect-configs", "connect-offsets", "connect-status", "__consumer_offsets"} {
		if !topics.Has(name) {
			t.Errorf("no topic %s", name)
		}
	}
	configs, err := admin.DescribeTopicConfigs(t.Context(), topics.Names()...)
	must(t, err)
	for _, c := range configs {
		must(t, c.Err)
		got := map[string]string{}
		for _, entry := range c.Configs {
			got[entry.Key] = entry.MaybeValue()
		}
		if got["min.insync.replicas"] != "2" || got["unclean.leader.election.enable"] != "false" {
			t.Errorf("topic %s: min.insync.replicas=%s unclean.leader.election.enable=%s, want 2 and false",
				c.Name, got["min.insync.replicas"], got["unclean.leader.election.enable"])
		}
	}
	t.Logf("%d topics have 3 copies, of which 2 must have a write", len(configs))

	copies := copiesOf(t, tg.index)
	if len(copies) != 2 || copies[1].State != "STARTED" || copies[0].Node == copies[1].Node {
		t.Errorf("index %s has the copies %+v, want two on two nodes", tg.index, copies)
	}

	// Connect prints the settings of every producer that it starts.
	acks := map[string]int{}
	inProducer := false
	for line := range strings.Lines(compose(t, "logs", "--no-color", "--no-log-prefix", "connect")) {
		if strings.Contains(line, "Config values:") {
			inProducer = strings.Contains(line, "ProducerConfig values:")
		}
		if m := regexp.MustCompile(`^\s+acks = (\S+)`).FindStringSubmatch(line); m != nil && inProducer {
			acks[m[1]]++
		}
	}
	// One for the changes, and one for each of Connect's own three topics.
	if len(acks) != 1 || acks["-1"] < 4 {
		t.Errorf("Connect's producers have acks %v, want at least 4 with -1 and none with another value", acks)
	}
}

func TestOneMachineLost(t *testing.T) {
	for _, how := range []string{"stop", "kill", "pause", "cut", "isolate"} {
		roles := []string{"primary", "controller"}
		if how != "stop" && how != "kill" {
			// Elasticsearch needs longest for this, and has nobody meanwhile who can
			// make another copy the primary. TestMachinesLostInTurn kills every master.
			roles = append(roles, "master")
		}
		if how == "pause" || how == "cut" {
			// The broker that keeps the offsets of the indexer. It closes no connection.
			roles = append(roles, "coordinator")
		}
		for _, role := range roles {
			t.Run(how+"/"+role, func(t *testing.T) {
				s := newScene(t)
				pick := func() machine {
					m := primaryOf(t, s.tg.index)
					switch role {
					case "master":
						return master(t)
					case "coordinator":
						return coordinator(t, s.tg.group)
					case "controller":
						return controller(t)
					}
					return m
				}
				m := pick()
				s.begin(m)
				if now := pick(); now != m {
					t.Fatalf("the %s moved from machine %d to %d before the fault", role, m, now)
				}
				t.Logf("machine %d goes; the primary is on %d, the controller on %d, the master on %d, the coordinator on %d",
					m, primaryOf(t, s.tg.index), controller(t), master(t), coordinator(t, s.tg.group))
				l := lose(t, how, m.both()...)
				s.goesOnWithout(l, 2)
				if role == "primary" && primaryOf(t, s.tg.index) == m {
					t.Errorf("machine %d is away and still has the primary", m)
				}
				l.giveBack(t)
				s.finish()
				if how == "pause" {
					// It wrote to that node, and may not wait until the other nodes give it up.
					s.indexer.stop()
					if !strings.Contains(s.indexer.output.String(), "the node does not answer") {
						t.Error("the indexer did not leave the frozen node by itself")
					}
				}
			})
		}
	}
}

// With both nodes of a machine frozen, everybody waits for Elasticsearch, which hides how
// long Debezium and the indexer take to leave a broker.
func TestFrozenBrokers(t *testing.T) {
	s := newScene(t)
	s.begin(1)
	for _, m := range machines {
		l := lose(t, "pause", m.kafka())
		took := s.goesOn(45 * time.Second)
		t.Logf("without broker %d, changes were searchable after %s", m, took.Round(100*time.Millisecond))
		// Debezium also has to tell Postgres that it may forget them.
		var position string
		must(t, db.QueryRow(t.Context(), `SELECT pg_current_wal_lsn()::text`).Scan(&position))
		started := time.Now()
		within(t, 45*time.Second, "Debezium confirms the changes", func() error {
			var confirmed bool
			err := db.QueryRow(t.Context(), `SELECT confirmed_flush_lsn > $1::text::pg_lsn FROM pg_replication_slots
				WHERE slot_name = 'debezium_products'`, position).Scan(&confirmed)
			if err == nil && !confirmed {
				err = errors.New("not yet")
			}
			return err
		})
		t.Logf("Debezium confirmed later ones after %s", time.Since(started).Round(100*time.Millisecond))
		l.mustBeAway(t)
		l.giveBack(t)
		waitWhole(t)
	}
	s.finish()
}

// The pipeline has one indexer, which may have luck. A client that asked the frozen broker
// for the new leaders read nothing until that broker was back, in one of ten tries. So
// here are many clients.
func TestClientsLeaveFrozenBroker(t *testing.T) {
	const partitions, limit = 6, 35 * time.Second
	waitWhole(t)
	name := newTopic(t, partitions, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var running sync.WaitGroup
	defer running.Wait()
	defer cancel()

	// The value of a record is when it was written.
	running.Go(func() {
		for ctx.Err() == nil {
			for p := range int32(partitions) {
				value := strconv.AppendInt(nil, time.Now().UnixNano(), 10)
				kafka.TryProduce(ctx, &kgo.Record{Topic: name, Partition: p, Value: value}, nil)
			}
			time.Sleep(50 * time.Millisecond)
		}
	})
	type reader struct {
		newest [partitions]atomic.Int64
		failed atomic.Pointer[error]
	}
	readers := make([]*reader, 15)
	for i := range readers {
		r, group := &reader{}, fmt.Sprintf("%s-%d", name, i)
		readers[i] = r
		deleteGroupAfter(t, group)
		consumer, err := pipeline.NewConsumer(brokers, group, name+".dlq", []string{name})
		must(t, err)
		running.Go(func() {
			defer consumer.Close()
			err := consumer.Run(ctx, 500, func(ctx context.Context, records []*kgo.Record) error {
				for _, record := range records {
					written, err := strconv.ParseInt(string(record.Value), 10, 64)
					if err != nil {
						return err
					}
					r.newest[record.Partition].Store(written)
				}
				return consumer.Finish(ctx, records, nil)
			})
			if err != nil {
				r.failed.Store(&err)
			}
		})
	}
	allRead := func(since time.Time) error {
		late := 0
		for _, r := range readers {
			if err := r.failed.Load(); err != nil {
				t.Fatal(*err)
			}
			for p := range r.newest {
				if r.newest[p].Load() <= since.UnixNano() {
					late++
				}
			}
		}
		if late > 0 {
			return fmt.Errorf("nothing new from %d of %d partitions", late, len(readers)*partitions)
		}
		return nil
	}
	within(t, patience, "all read before the fault", func() error { return allRead(time.Now().Add(-2 * time.Second)) })
	for range 2 {
		for _, m := range machines {
			l := lose(t, "pause", m.kafka())
			within(t, limit, "all read what was written since", func() error { return allRead(l.since) })
			t.Logf("without broker %d, all read again after %s", m, time.Since(l.since).Round(100*time.Millisecond))
			l.mustBeAway(t)
			l.giveBack(t)
			waitWhole(t)
		}
	}
}

func TestMachinesLostInTurn(t *testing.T) {
	s := newScene(t)
	s.begin(1)
	for _, m := range machines {
		l := lose(t, "kill", m.both()...)
		s.goesOnWithout(l, 2)
		l.giveBack(t)
		waitWhole(t)
	}
	s.finish()
}

// The machine comes back with empty disks. The next one is lost once the first has all
// its copies again, which shows that they are good. The alerts tell when that is.
func TestDiskLost(t *testing.T) {
	const missing = `ALERTS{alertstate="firing", alertname=~"KafkaCopiesMissing|ElasticsearchNodeMissing"}`
	s := newScene(t)
	m := primaryOf(t, s.tg.index)
	s.begin(m)
	waitMetric(t, `absent(`+missing+`)`)
	l := lose(t, "kill", m.both()...)
	s.goesOnWithout(l, 2)
	for _, alert := range []string{"KafkaCopiesMissing", "ElasticsearchNodeMissing"} {
		waitAlert(t, "firing", fmt.Sprintf(`alertname=%q`, alert))
	}
	for _, service := range m.both() {
		c, err := inspect(service)
		must(t, err)
		var volumes []string
		for _, mount := range c.Mounts {
			if mount.Type == "volume" && strings.HasSuffix(mount.Name, service+"-data") {
				volumes = append(volumes, mount.Name)
			}
		}
		if len(volumes) != 1 {
			t.Fatalf("%s keeps its data in %+v", service, c.Mounts)
		}
		compose(t, "rm", "-f", "-v", service)
		_, err = docker("volume", "rm", volumes[0])
		must(t, err)
		t.Logf("deleted %s", volumes[0])
	}
	compose(t, append([]string{"up", "-d", "--no-deps"}, m.both()...)...)
	waitWhole(t)
	waitMetric(t, `absent(`+missing+`)`)

	next := primaryOf(t, s.tg.index)
	if next == m {
		next = others(m)[0]
	}
	l = lose(t, "kill", next.both()...)
	s.goesOnWithout(l, 2)
	l.giveBack(t)
	s.finish()
}

// acknowledged tries to write to a partition as every producer here does, and returns
// whether Kafka took it.
func acknowledged(t *testing.T, topic string, seeds ...string) bool {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		// So that it may give up while it does not know what became of the record.
		kgo.DisableIdempotentWrite(), kgo.RecordDeliveryTimeout(15*time.Second))
	must(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	err = client.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("x")}).FirstErr()
	t.Logf("a write to %s: %v", topic, err)
	return err == nil
}

// A node is cut off while the reconciler waits for the indexer. It would then compare new rows
// with the old copy that this node still has.
func TestReconcilerLeavesIsolatedNode(t *testing.T) {
	waitWhole(t)
	tg := newTarget(t, topic)
	category := newCategory(t, "old", 1)
	if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
		t.Fatalf("build the index: %v\n%s", err, out)
	}
	startFanout(t)
	indexer := start(t, tg)
	waitConverged(t, tg)
	indexer.stop()
	_, err := db.Exec(t.Context(), `UPDATE products SET name = 'changed' WHERE id = $1`, category.products[0])
	must(t, err)

	m := primaryOf(t, tg.index)
	var nodes []string
	for _, other := range others(m) {
		nodes = append(nodes, elasticsearchNodes[other-1])
	}
	reconciler := launch(t, reconcilerBinary, "-elasticsearch", elasticsearchNodes[m-1]+","+strings.Join(nodes, ","),
		"-index", tg.index, "-group", tg.group, "-topic", tg.topic, "-settle-timeout", "3m")
	time.Sleep(10 * time.Second) // it has seen the difference, and waits
	mustRun(t, reconciler)
	l := lose(t, "isolate", m.elasticsearch())
	start(t, tg, "-elasticsearch", strings.Join(nodes, ","))
	within(t, 3*time.Minute, "the reconciler ends", func() error {
		if !reconciler.ended() {
			return errors.New("still running")
		}
		return nil
	})
	l.mustBeAway(t)
	if out, err := reconciler.wait(); err != nil || !strings.Contains(out, "result: in sync") {
		t.Errorf("%v:\n%s", err, out)
	}
	// Or the test shows nothing.
	// Its own copy, as it could also ask the other one, which it cannot reach.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	status, body, err := askNode(ctx, elasticsearchNodes[m-1], http.MethodGet, fmt.Sprintf("/%s/_doc/%d?preference=_local", tg.index, category.products[0]), "")
	must(t, err)
	var old struct {
		Source struct{ Name string } `json:"_source"`
	}
	must(t, json.Unmarshal(body, &old))
	if status != http.StatusOK || old.Source.Name == "changed" {
		t.Errorf("the isolated node says %q with status %d, and should have the old name", old.Source.Name, status)
	}
	l.giveBack(t)
	waitWhole(t)
	waitConverged(t, tg)
}

func coordinator(t *testing.T, group string) machine {
	t.Helper()
	found := admin.FindGroupCoordinators(t.Context(), group)
	must(t, found.Error())
	return machine(found[group].NodeID)
}

func leaderOf(t *testing.T, name string) machine {
	t.Helper()
	topics, err := admin.ListTopics(t.Context(), name)
	must(t, err)
	must(t, topics.Error())
	return machine(topics[name].Partitions[0].Leader)
}

func TestTwoOfThreeLost(t *testing.T) {
	t.Run("kafka", func(t *testing.T) {
		s := newScene(t)
		probe := newTopic(t, 1, nil)
		s.begin(1)
		left := leaderOf(t, probe)
		if !acknowledged(t, probe, brokers...) {
			t.Fatal("no write is possible before the fault")
		}
		gone := others(left)
		first, l := lose(t, "kill", gone[0].kafka()), lose(t, "kill", gone[1].kafka())
		var position string
		must(t, db.QueryRow(t.Context(), `SELECT pg_current_wal_lsn()::text`).Scan(&position))
		s.changes.wait(t, 100)
		if acknowledged(t, probe, brokers[left-1]) {
			t.Error("the last node acknowledged a write that only it has")
		}
		time.Sleep(time.Until(l.since.Add(45 * time.Second)))
		// Debezium tells Postgres that it may forget what Kafka has for good.
		var forgot bool
		var confirmed string
		must(t, db.QueryRow(t.Context(), `SELECT confirmed_flush_lsn > $1::text::pg_lsn, confirmed_flush_lsn::text
			FROM pg_replication_slots WHERE slot_name = 'debezium_products'`, position).Scan(&forgot, &confirmed))
		if forgot {
			t.Errorf("Debezium confirmed %s, although two nodes went at %s", confirmed, position)
		}
		mustRun(t, s.indexer)
		first.giveBack(t)
		s.goesOn(2 * time.Minute) // two are enough
		l.giveBack(t)
		s.finish()
	})
	t.Run("elasticsearch", func(t *testing.T) {
		s := newScene(t)
		s.begin(1)
		copies := copiesOf(t, s.tg.index)
		first, l := lose(t, "kill", copies[0].Node), lose(t, "kill", copies[1].Node)
		s.changes.wait(t, 100)
		time.Sleep(3 * time.Second)
		before, early, err := lag(s.tg)
		must(t, err)
		time.Sleep(time.Until(l.since.Add(45 * time.Second)))
		after, late, err := lag(s.tg)
		must(t, err)
		if after != before || late <= early {
			t.Errorf("%d events were committed while nothing could be written; %d waited at first and %d at the end", after-before, early, late)
		}
		// The first one to go may miss a change that only the other one has.
		mustRun(t, s.indexer)
		l.giveBack(t)
		within(t, 5*time.Minute, "the index has a copy again", func() error {
			h, err := health("/" + s.tg.index)
			if err == nil && h.Status == "red" {
				err = fmt.Errorf("%+v", h)
			}
			return err
		})
		s.goesOn(time.Since(l.since)) // as in catchesUp, but one node is still away
		first.giveBack(t)
		s.finish()
	})
	// The computer that all of them share loses its power, or Docker crashes.
	t.Run("all", func(t *testing.T) {
		s := newScene(t)
		s.begin(1)
		var all []string
		for _, m := range machines {
			all = append(all, m.both()...)
		}
		l := lose(t, "kill", all...)
		s.changes.wait(t, 100)
		l.giveBack(t)
		s.catchesUp(l)
		s.finish()
	})
}

// Kafka does not notice when it talks to another broker than it means to. One that did would
// stay on the state of that moment and count as whole, until the next fault stops everything.
func TestNodesKeepTheirAddresses(t *testing.T) {
	waitWhole(t)
	for _, services := range [][]string{{"kafka-2", "kafka-3"}, {"elasticsearch-2", "elasticsearch-3"}} {
		lose(t, "kill", services...)
		for _, s := range slices.Backward(services) {
			compose(t, "start", s)
		}
		waitWhole(t)
	}
}

// With two nodes gone, nothing at all can be decided. Here two nodes run and can decide that
// one copy is all there is, so only min.insync.replicas keeps a write from being confirmed.
// The topic has two copies, because the third node would take over at once.
func TestOneCopyIsNotEnough(t *testing.T) {
	waitWhole(t)
	name := uniqueName("cdc")
	left, gone := machine(1), machine(2)
	created := kmsg.NewCreateTopicsRequestTopic()
	created.Topic, created.NumPartitions, created.ReplicationFactor = name, -1, -1
	copies := kmsg.NewCreateTopicsRequestTopicReplicaAssignment()
	copies.Replicas = []int32{int32(left), int32(gone)}
	created.ReplicaAssignment = append(created.ReplicaAssignment, copies)
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = append(create.Topics, created)
	answer, err := create.RequestWith(t.Context(), kafka)
	must(t, err)
	must(t, kerr.ErrorForCode(answer.Topics[0].ErrorCode))

	inSync := func(want ...int32) error {
		var one kmsg.MetadataRequestTopic
		one.Topic = &name
		metadata, err := (&kmsg.MetadataRequest{Topics: []kmsg.MetadataRequestTopic{one}}).RequestWith(t.Context(), kafka)
		if err != nil {
			return err
		}
		if err := kerr.ErrorForCode(metadata.Topics[0].ErrorCode); err != nil {
			return err
		}
		if got := slices.Sorted(slices.Values(metadata.Topics[0].Partitions[0].ISR)); !slices.Equal(got, want) {
			return fmt.Errorf("in sync are %v, want %v", got, want)
		}
		return nil
	}
	l := lose(t, "kill", gone.kafka())
	remove := sync.OnceFunc(func() { // before the cluster can be whole again
		if _, err := admin.DeleteTopic(context.Background(), name); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(remove)
	within(t, time.Minute, "one copy is left in sync", func() error { return inSync(int32(left)) })
	if leader := leaderOf(t, name); leader != left {
		t.Fatalf("node %d leads, want %d", leader, left)
	}
	if acknowledged(t, name, brokers[left-1]) {
		t.Error("a write was confirmed that only one node has")
	}
	must(t, inSync(int32(left)))

	compose(t, "start", gone.kafka())
	within(t, 2*time.Minute, "both copies are in sync", func() error { return inSync(int32(left), int32(gone)) })
	if !acknowledged(t, name, brokers[left-1]) {
		t.Error("two copies take no write")
	}
	remove()
	t.Logf("%v were away for %s", l.services, time.Since(l.since).Round(time.Second))
	waitWhole(t)
}

// A node misses changes and then comes back when those that have them are gone. It has
// to wait for one of them, however long that takes.
func TestOldCopyDoesNotTakeOver(t *testing.T) {
	t.Run("elasticsearch", func(t *testing.T) {
		s := newScene(t)
		old := primaryOf(t, s.tg.index)
		s.begin(old)
		stale := lose(t, "kill", old.elasticsearch())
		s.goesOn(goOnWithin["kill"])
		// Elasticsearch waits a minute before it makes another copy on the third node.
		copies := copiesOf(t, s.tg.index)
		current := primaryOf(t, s.tg.index)
		if current == old || len(copies) != 2 || copies[1].State != "UNASSIGNED" {
			t.Fatalf("%s is not the only current copy: %+v", current.elasticsearch(), copies)
		}
		last := lose(t, "kill", current.elasticsearch())
		stale.giveBack(t)
		present := others(current)
		within(t, 2*time.Minute, "two nodes form a cluster", func() error {
			h, err := health("")
			if err == nil && h.Nodes != 2 {
				err = fmt.Errorf("%+v", h)
			}
			return err
		})
		tries := 0
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(500 * time.Millisecond) {
			for _, m := range present {
				node := elasticsearchNodes[m-1]
				for _, r := range []struct{ method, path, body string }{
					{http.MethodPost, "/" + s.tg.alias + "/_search?allow_partial_search_results=false", ""},
					{http.MethodPost, "/" + s.tg.alias + "/_search?allow_partial_search_results=false&preference=_local", ""},
					{http.MethodGet, "/" + s.tg.index + "/_doc/" + strconv.FormatInt(s.ledger.ids[0], 10), ""},
					{http.MethodPut, "/" + s.tg.index + "/_doc/1?timeout=100ms", `{"id": 1}`},
				} {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					status, body, err := askNode(ctx, node, r.method, r.path, r.body)
					cancel()
					if err == nil && status < 300 {
						t.Fatalf("%s took %s %s although no current copy is there: %.300s", m.elasticsearch(), r.method, r.path, body)
					}
					tries++
				}
			}
		}
		h, err := health("/" + s.tg.index)
		must(t, err)
		if h.Status != "red" {
			t.Errorf("the index is %s, want red", h.Status)
		}
		if copies := copiesOf(t, s.tg.index); slices.ContainsFunc(copies, func(c shardCopy) bool { return c.State != "UNASSIGNED" }) {
			t.Errorf("a copy is in use: %+v", copies)
		}
		t.Logf("%d requests refused", tries)
		last.giveBack(t)
		s.catchesUp(last)
		s.finish()
	})
	t.Run("kafka", func(t *testing.T) {
		s := newScene(t)
		probe := newTopic(t, 1, nil)
		s.begin(1)
		old := leaderOf(t, probe)
		stale := lose(t, "kill", old.kafka())
		s.goesOn(goOnWithin["kill"])
		if !acknowledged(t, probe, brokers...) {
			t.Fatal("two nodes take no write")
		}
		rest := others(old)
		second, third := lose(t, "kill", rest[0].kafka()), lose(t, "kill", rest[1].kafka())
		stale.giveBack(t)
		time.Sleep(30 * time.Second) // it needs about 10 to start with the others there
		if acknowledged(t, probe, brokers[old-1]) {
			t.Error("a node that misses changes took a write on its own")
		}
		// Two are a majority again. But Kafka does not trust the second to have everything
		// either, because it crashed, and the third did so later and may have more.
		second.giveBack(t)
		time.Sleep(30 * time.Second)
		if acknowledged(t, probe, brokers...) {
			t.Error("a write was taken while the only node that surely has everything is away")
		}
		third.mustBeAway(t)
		third.giveBack(t)
		s.catchesUp(third)
		s.finish()
		if n := endsOfTopic(t, probe); n < 1 {
			t.Error("the write that two nodes had is gone")
		}
	})
}

// A machine goes while another index is being built, and is away while the alias moves.
func TestReindexWhileMachineLost(t *testing.T) {
	for _, how := range []string{"kill", "pause"} {
		t.Run(how, func(t *testing.T) {
			newCategory(t, "many", 20000)
			s := newScene(t)
			s.begin(1)
			next := newTarget(t, topic)
			next.alias = s.tg.alias
			build := launch(t, reindexerBinary, append([]string{"build"}, next.flags()...)...)
			eventually(t, "the new index has documents", func() error {
				status, body := request(t, http.MethodGet, "/"+next.index+"/_stats/indexing?filter_path=_all.primaries.indexing.index_total", "")
				if status != http.StatusOK || !regexp.MustCompile(`:[1-9]`).Match(body) {
					return fmt.Errorf("%d %s", status, body)
				}
				return nil
			})
			l := lose(t, how, primaryOf(t, next.index).both()...)
			if build.ended() {
				t.Fatal("the index was complete before the machine went away")
			}
			mustSucceed(t, build)
			t.Logf("built %s after the fault", time.Since(l.since).Round(time.Second))
			second := startVisible(t, next)
			within(t, goOnWithin[how], "the new indexer joins its group", func() error {
				groups, err := admin.DescribeGroups(t.Context(), next.group)
				if err == nil && len(groups[next.group].Members) == 0 {
					err = errors.New("no members")
				}
				return err
			})
			move := launch(t, reindexerBinary, append([]string{"switch"}, next.flags()...)...)
			mustSucceed(t, move)
			expectOnly(t, s.tg.alias, next.index)
			l.mustBeAway(t)
			l.giveBack(t)

			// The old index stays right for as long as its indexer runs.
			old, first, auditor := s.tg, s.indexer, s.auditor
			s.tg, s.indexer, s.auditor = next, second, startAuditor(t, next, elasticsearchNodes)
			s.finish()
			waitConverged(t, old)
			auditor.check(t)
			mustRun(t, first)
		})
	}
}

// mustSucceed waits longer than wait, because a frozen node is given up only after half
// a minute, and that can happen to several requests of one command.
func mustSucceed(t *testing.T, p *process) {
	t.Helper()
	within(t, 5*time.Minute, p.name+" ends", func() error {
		if !p.ended() {
			return errors.New("still running")
		}
		return nil
	})
	if p.err != nil {
		t.Fatalf("%v: %v\n%s", p.cmd.Args, p.err, p.output.String())
	}
}

func expectOnly(t *testing.T, alias, index string) {
	t.Helper()
	status, body := request(t, http.MethodGet, "/_alias/"+alias, "")
	var found map[string]any
	must(t, json.Unmarshal(body, &found))
	if len(found) != 1 || found[index] == nil {
		t.Errorf("%s stands for %d %s, want %s only", alias, status, body, index)
	}
}

// A node that is cut off still says that the alias points to the old index. A switch back to
// that one must not believe it and do nothing.
func TestSwitchLeavesIsolatedNode(t *testing.T) {
	waitWhole(t)
	a := newTarget(t, newTopic(t, 1, nil))
	b := newTarget(t, a.topic)
	b.alias = a.alias
	for _, tg := range []target{a, b} {
		if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
			t.Fatalf("build: %v\n%s", err, out)
		}
	}
	const m = machine(1)
	alone, rest := elasticsearchNodes[m-1], strings.Join(elasticsearchNodes[m:], ",")
	move := func(tg target, nodes string) {
		t.Helper()
		mustSucceed(t, launch(t, reindexerBinary, append([]string{"switch", "-force", "-elasticsearch", nodes}, tg.flags()...)...))
		expectOnly(t, a.alias, tg.index)
	}
	move(a, rest)
	l := lose(t, "isolate", m.elasticsearch())
	within(t, 3*time.Minute, "the node knows that it is alone, and the others have a master", func() error {
		// The node passes this on to the master. Until it knows that the master is gone, there
		// is no answer, and for what was asked until then none for many minutes.
		once, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		status, _, err := askNode(once, alone, http.MethodGet, "/_cluster/health?master_timeout=1s", "")
		if err != nil || status != http.StatusServiceUnavailable {
			return fmt.Errorf("status %d, %v", status, err)
		}
		h, err := health("")
		if err == nil && h.Nodes != len(machines)-1 {
			err = fmt.Errorf("%+v", h)
		}
		return err
	})
	move(b, rest)
	status, body, err := askNode(t.Context(), alone, http.MethodGet, "/_alias/"+a.alias, "")
	if err != nil || status != http.StatusOK || !bytes.Contains(body, []byte(a.index)) {
		t.Errorf("the isolated node says %d %s, %v, and should have the old index, or the test shows nothing", status, body, err)
	}
	move(a, alone+","+rest)
	l.mustBeAway(t)
	l.giveBack(t)
	waitWhole(t)
	expectOnly(t, a.alias, a.index)
}

// watchAlias asks all nodes all the time what the alias stands for. The function that it
// returns ends that, and requires that every answer was one of these indices. The alias
// must be there already.
func watchAlias(t *testing.T, alias string, indices ...string) func(*testing.T) {
	t.Helper()
	if status, _ := request(t, http.MethodGet, "/_alias/"+alias, ""); status != http.StatusOK {
		t.Fatalf("alias %s: status %d; create it before watching it", alias, status)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	var answers atomic.Int64
	wrong := make(chan string, len(elasticsearchNodes))
	var all sync.WaitGroup
	for _, node := range elasticsearchNodes {
		all.Go(func() {
			for ; ctx.Err() == nil; time.Sleep(5 * time.Millisecond) {
				once, stop := context.WithTimeout(ctx, 3*time.Second)
				status, body, err := askNode(once, node, http.MethodGet, "/_alias/"+alias, "")
				stop()
				if err != nil || status >= 500 {
					continue // the node is away, or has just come back
				}
				var found map[string]any
				if json.Unmarshal(body, &found); status == http.StatusOK && len(found) == 1 && slices.ContainsFunc(indices, func(i string) bool { return found[i] != nil }) {
					answers.Add(1)
					continue
				}
				wrong <- fmt.Sprintf("%s: %d %s", node, status, body)
				return
			}
		})
	}
	return func(t *testing.T) {
		t.Helper()
		cancel()
		all.Wait()
		close(wrong)
		for w := range wrong {
			t.Errorf("the alias did not stand for one index: %s", w)
		}
		if answers.Load() < 100 {
			t.Errorf("only %d answers about the alias", answers.Load())
		}
		t.Logf("%d answers, each with one index", answers.Load())
	}
}

// The master carries out the move of an alias. It goes at any point of that.
func TestAliasMovesWhileMasterLost(t *testing.T) {
	for _, how := range []string{"kill", "pause"} {
		t.Run(how, func(t *testing.T) {
			waitWhole(t)
			a := newTarget(t, newTopic(t, 1, nil))
			b := newTarget(t, a.topic)
			b.alias = a.alias
			for _, tg := range []target{a, b} {
				if out, err := launch(t, reindexerBinary, append([]string{"build"}, tg.flags()...)...).wait(); err != nil {
					t.Fatalf("build: %v\n%s", err, out)
				}
			}
			t.Cleanup(func() { restore(t) })
			move := func(n int) time.Duration {
				t.Helper()
				tg, started := []target{a, b}[n%2], time.Now()
				mustSucceed(t, launch(t, reindexerBinary, append([]string{"switch", "-force"}, tg.flags()...)...))
				expectOnly(t, a.alias, tg.index)
				return time.Since(started)
			}
			move(0) // creates the alias
			watch := watchAlias(t, a.alias, a.index, b.index)
			n := 1
			for ; n < 5; n++ {
				move(n)
			}
			service := master(t).elasticsearch()
			gone := &lost{how: how, services: []string{service}, since: time.Now()}
			left := make(chan error, 1)
			go func() { left <- composeCommand(context.Background(), how, service).Run() }()
			// One move after the other, so that one of them is under way when the master goes.
			during, after, longest := 0, 0, time.Duration(0)
			for ; after < 6; n++ {
				longest = max(longest, move(n))
				if after > 0 {
					after++
					continue
				}
				during++
				select {
				case err := <-left:
					must(t, err)
					gone.mustBeAway(t)
					after = 1
				default:
				}
			}
			t.Logf("%d moves until the master was gone, then %d more; the longest took %s", during, after-1, longest.Round(100*time.Millisecond))
			gone.giveBack(t)
			waitWhole(t)
			time.Sleep(10 * time.Second) // the node may still carry out what it was asked before
			watch(t)
		})
	}
}
