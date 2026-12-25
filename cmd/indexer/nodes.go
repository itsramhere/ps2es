package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sync/atomic"
	"time"

	"elastic-proj/internal/esbulk"
)

const nodesInterval = 5 * time.Second

// asker sends the requests that measure. It has its own connections, so nothing that
// happens to it holds up indexing. It must not be used concurrently.
type asker struct {
	esbulk.Cluster
	node int // moves on at least after every failure
	http http.Client
}

func newAsker(cluster esbulk.Cluster, timeout time.Duration) asker {
	return asker{Cluster: cluster, http: http.Client{Transport: cluster.Transport(), Timeout: timeout}}
}

// ask tries one node and decodes its answer.
func (a *asker) ask(ctx context.Context, method, path string, body []byte, answer any) (err error) {
	defer func() {
		if err != nil {
			a.leave()
		}
	}()
	req, err := a.Request(ctx, method, a.Nodes[a.node]+path, body)
	if err != nil {
		return err
	}
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(answer)
}

// leave makes the next request go to the next node.
func (a *asker) leave() { a.node = (a.node + 1) % len(a.Nodes) }

// nodeCounter knows how many nodes the Elasticsearch cluster has. The cluster's own
// status does not tell for long: it makes new copies on the nodes that are left, and
// is green again.
type nodeCounter struct {
	asker
	seen atomic.Int64 // -1 until the first answer or failure
}

func newNodeCounter(cluster esbulk.Cluster) *nodeCounter {
	n := &nodeCounter{asker: newAsker(cluster, 5*time.Second)}
	n.seen.Store(-1)
	return n
}

// count returns 0 if no node knows, because none answers or there is no master.
func (n *nodeCounter) count() float64 {
	if seen := n.seen.Load(); seen >= 0 {
		return float64(seen)
	}
	return math.NaN()
}

// run counts until ctx ends.
func (n *nodeCounter) run(ctx context.Context) {
	for {
		n.look(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(nodesInterval):
		}
	}
}

func (n *nodeCounter) look(ctx context.Context) {
	var health struct {
		Nodes int64 `json:"number_of_nodes"`
	}
	for range n.Nodes {
		// A node without a master would otherwise wait for one for 30 seconds.
		if err := n.ask(ctx, http.MethodGet, "/_cluster/health?master_timeout=3s", nil, &health); err == nil {
			break
		}
	}
	n.seen.Store(health.Nodes)
}
