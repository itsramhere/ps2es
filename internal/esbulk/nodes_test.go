package esbulk

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// cluster is a set of fake nodes that note the order of the requests they get.
type cluster struct {
	*Client
	urls   []string
	mu     sync.Mutex
	served []int // the node of each request, probes excluded
	probes []string
}

// serveNodes starts a node for each handler. A nil handler accepts connections and never
// answers, like a machine that is frozen.
func serveNodes(t *testing.T, handlers ...http.HandlerFunc) *cluster {
	t.Helper()
	c := &cluster{}
	for i, handle := range handlers {
		if handle == nil {
			frozen, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { frozen.Close() })
			c.urls = append(c.urls, "http://"+frozen.Addr().String())
			continue
		}
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			c.mu.Lock()
			if r.URL.Path == "/" {
				c.probes = append(c.probes, r.RemoteAddr)
			} else {
				c.served = append(c.served, i)
			}
			c.mu.Unlock()
			handle(w, r)
		}))
		t.Cleanup(s.Close)
		c.urls = append(c.urls, s.URL)
	}
	c.Client = New(Cluster{Nodes: c.urls}, 1<<20)
	c.minBackoff, c.maxBackoff = time.Millisecond, 5*time.Millisecond
	c.probePause, c.probeTimeout = 20*time.Millisecond, 100*time.Millisecond
	return c
}

func (c *cluster) log() (served []int, probes []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int(nil), c.served...), append([]string(nil), c.probes...)
}

func answer(r reply) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(r.status)
		io.WriteString(w, r.body)
	}
}

func TestEveryRetryGoesToTheNextNode(t *testing.T) {
	first := true
	c := serveNodes(t,
		answer(reply{503, "no master"}),
		func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		func(w http.ResponseWriter, r *http.Request) {
			if first { // it answers, but its answer is about a copy it cannot reach
				first = false
				answer(ok(failed(503, "unavailable_shards_exception")))(w, r)
				return
			}
			answer(ok(done(201)))(w, r)
		})
	for range 2 {
		if results, err := write(t, c.Client, op("a", 1)); err != nil || !reflect.DeepEqual(outcomes(results), []Outcome{Indexed}) {
			t.Fatalf("outcomes %v, %v", outcomes(results), err)
		}
	}
	// The second write starts at the node that worked.
	if served, _ := c.log(); !reflect.DeepEqual(served, []int{0, 1, 2, 0, 1, 2, 2}) {
		t.Errorf("requests went to the nodes %v", served)
	}
	if n := c.Retries(); n != 5 {
		t.Errorf("counted %d retries, want 5", n)
	}
}

func TestFrozenNodeIsLeft(t *testing.T) {
	c := serveNodes(t, nil, answer(ok(done(201))))
	started := time.Now()
	if _, err := write(t, c.Client, op("a", 1)); err != nil {
		t.Fatal(err)
	}
	// Two pauses and two timeouts of the probe.
	if took := time.Since(started); took < 200*time.Millisecond || took > 2*time.Second {
		t.Errorf("left the node after %s, want about 240ms", took)
	}
	started = time.Now()
	if _, err := write(t, c.Client, op("a", 2)); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(started); took > 100*time.Millisecond {
		t.Errorf("the next write took %s, so it went to the frozen node first", took)
	}
}

// Nothing answers the first packet to an unplugged machine, so not even a connection
// comes about.
func TestUnpluggedNodeIsLeft(t *testing.T) {
	c := serveNodes(t, answer(ok(done(201))), answer(ok(done(201))))
	gone := strings.TrimPrefix(c.urls[0], "http://")
	dial := func(ctx context.Context, network, address string) (net.Conn, error) {
		if address == gone {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		var d net.Dialer
		return d.DialContext(ctx, network, address)
	}
	c.http.Transport = &http.Transport{DialContext: dial}
	c.probe.Transport = &http.Transport{DialContext: dial, DisableKeepAlives: true}
	if _, err := write(t, c.Client, op("a", 1)); err != nil {
		t.Fatal(err)
	}
	if served, _ := c.log(); !reflect.DeepEqual(served, []int{1}) {
		t.Errorf("requests went to the nodes %v", served)
	}
}

// An overloaded node must not get its work again and again, nor pass it to the others.
func TestSlowNodeKeepsItsRequest(t *testing.T) {
	c := serveNodes(t,
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/" {
				w.WriteHeader(http.StatusTooManyRequests) // any answer shows that it lives
				return
			}
			time.Sleep(time.Second)
			answer(ok(done(201)))(w, r)
		},
		answer(ok(done(201))))
	if _, err := write(t, c.Client, op("a", 1)); err != nil {
		t.Fatal(err)
	}
	served, probes := c.log()
	if !reflect.DeepEqual(served, []int{0}) || c.Retries() != 0 {
		t.Errorf("requests went to the nodes %v with %d retries, want one to the slow node", served, c.Retries())
	}
	if len(probes) < 5 {
		t.Fatalf("%d probes in a second", len(probes))
	}
	seen := map[string]bool{}
	for _, from := range probes {
		if seen[from] {
			t.Fatal("two probes used the same connection, which says nothing about new ones")
		}
		seen[from] = true
	}
}

func TestOneSilentProbeIsNotEnough(t *testing.T) {
	var probes atomic.Int64
	c := serveNodes(t,
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/" {
				time.Sleep(time.Second)
				answer(ok(done(201)))(w, r)
			} else if probes.Add(1)%2 == 1 {
				time.Sleep(150 * time.Millisecond) // longer than the probe waits
			}
		},
		answer(ok(done(201))))
	if _, err := write(t, c.Client, op("a", 1)); err != nil {
		t.Fatal(err)
	}
	if served, _ := c.log(); !reflect.DeepEqual(served, []int{0}) {
		t.Errorf("requests went to the nodes %v", served)
	}
}

func TestSingleNodeIsNotProbed(t *testing.T) {
	c := serveNodes(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		answer(ok(done(201)))(w, r)
	})
	if _, err := write(t, c.Client, op("a", 1)); err != nil {
		t.Fatal(err)
	}
	if served, probes := c.log(); len(served) != 1 || len(probes) != 0 {
		t.Errorf("%d requests and %d probes", len(served), len(probes))
	}
}

func TestNodesAreSharedByConcurrentWriters(t *testing.T) {
	c := serveNodes(t, nil, answer(reply{503, ""}), answer(ok(done(201))))
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 5 {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				if _, err := c.Write(ctx, "products", []Op{op("a", 1)}); err != nil {
					t.Error(err)
				}
				cancel()
			}
		})
	}
	wg.Wait()
}

// A node that is cut off may never have heard of the index.
func TestMissingIndexIsNotBelievedFromLonelyNode(t *testing.T) {
	for name, failure := range map[string]string{"index": "index_not_found_exception", "copy": "shard_not_found_exception"} {
		t.Run(name, func(t *testing.T) {
			node := func(lonely bool) string {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch {
					case r.URL.Path == "/": // the sign of life
					case r.URL.Path == "/_cluster/health" && lonely:
						w.WriteHeader(http.StatusServiceUnavailable)
					case r.Method == http.MethodHead && lonely:
						w.WriteHeader(http.StatusNotFound)
					case r.Method == http.MethodPost && lonely:
						io.WriteString(w, ok(failed(404, failure)).body)
					case r.Method == http.MethodPost:
						io.WriteString(w, ok(done(201)).body)
					}
				}))
				t.Cleanup(s.Close)
				return s.URL
			}
			c := New(Cluster{Nodes: []string{node(true), node(false)}}, 1<<20)
			c.minBackoff = time.Millisecond
			results, err := write(t, c, op("a", 1))
			if err != nil || !reflect.DeepEqual(outcomes(results), []Outcome{Indexed}) {
				t.Errorf("results %v, err %v, want it indexed by the other node", results, err)
			}
		})
	}
}
