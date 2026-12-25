// Package esbulk writes versioned documents to Elasticsearch.
package esbulk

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
	"strings"
	"sync/atomic"
	"time"
)

const (
	// requestTimeout is longer than the minute Elasticsearch itself waits for an
	// unavailable shard, so its own answer normally arrives first.
	requestTimeout = 90 * time.Second

	// A node is given up after silentProbes probes in a row without an answer. The
	// first one starts probePause after the request.
	probePause   = 2 * time.Second
	probeTimeout = 5 * time.Second
	silentProbes = 2
)

var errSilent = errors.New("the node does not answer")

// Client talks to one Elasticsearch cluster, through one node at a time.
type Client struct {
	nodes    []string
	node     atomic.Int64 // index of the one that answered last
	maxBytes int
	http     http.Client
	probe    http.Client

	minBackoff, maxBackoff   time.Duration
	probePause, probeTimeout time.Duration

	retries atomic.Int64
}

// Retries returns how many requests were sent again, in whole or in part, since
// the client was created. It may be called at any time.
func (c *Client) Retries() int64 { return c.retries.Load() }

// Nodes splits a comma-separated list of the URLs of a cluster's nodes.
func Nodes(urls string) []string {
	nodes := strings.Split(urls, ",")
	for i, node := range nodes {
		nodes[i] = strings.TrimRight(strings.TrimSpace(node), "/")
	}
	return nodes
}

// New returns a client for the cluster whose nodes are at urls, separated by commas. A
// bulk request holds at most maxBytes, unless a single document is larger than that.
func New(urls string, maxBytes int) *Client {
	// Following a redirect could turn a write into a GET.
	stay := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	// A connection that was open before a node froze would say nothing about new ones.
	fresh := http.DefaultTransport.(*http.Transport).Clone()
	fresh.DisableKeepAlives = true
	return &Client{
		nodes:        Nodes(urls),
		maxBytes:     maxBytes,
		http:         http.Client{Timeout: requestTimeout, CheckRedirect: stay},
		probe:        http.Client{Transport: fresh, CheckRedirect: stay},
		minBackoff:   100 * time.Millisecond,
		maxBackoff:   10 * time.Second,
		probePause:   probePause,
		probeTimeout: probeTimeout,
	}
}

// Op stores Source as document ID, unless the index already holds that document
// at the same or a higher version.
type Op struct {
	ID      string
	Version int64
	Source  []byte
}

// Outcome is what finally happened to an Op.
type Outcome int

const (
	Indexed    Outcome = iota + 1
	Superseded         // the index already held this version or a newer one
	Rejected           // Elasticsearch can never accept this document
)

// Result is the final state of one Op.
type Result struct {
	Outcome Outcome
	Reason  string // why the document was rejected
}

// Write resolves every op and returns the results in the same order. It retries
// overload and outages until ctx ends. An error means that some ops may not be
// resolved and that the cause is not the documents: a missing index, refused
// access, or the end of ctx.
func (c *Client) Write(ctx context.Context, index string, ops []Op) ([]Result, error) {
	results := make([]Result, len(ops))
	var body bytes.Buffer
	var pending []int // the ops in body
	flush := func() error {
		err := c.writeChunk(ctx, index, ops, pending, body.Bytes(), results)
		body.Reset()
		pending = pending[:0]
		return err
	}
	for i, op := range ops {
		line := encode(op)
		if body.Len() > 0 && body.Len()+len(line) > c.maxBytes {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		body.Write(line)
		pending = append(pending, i)
	}
	if len(pending) > 0 {
		if err := flush(); err != nil {
			return nil, err
		}
	}
	return results, nil
}

func encode(op Op) []byte {
	id, _ := json.Marshal(op.ID) // a string always encodes
	line := make([]byte, 0, len(op.Source)+len(id)+80)
	line = fmt.Appendf(line, `{"index":{"_id":%s,"version":%d,"version_type":"external"}}`, id, op.Version)
	line = append(line, '\n')
	line = append(line, op.Source...)
	return append(line, '\n')
}

// writeChunk sends body, which holds the pending ops, then resends only the
// items that failed for a passing reason until none are left.
func (c *Client) writeChunk(ctx context.Context, index string, ops []Op, pending []int, body []byte, results []Result) error {
	node := c.node.Load()
	for attempt := 0; ; attempt++ {
		items, err := c.bulk(ctx, &node, index, body)
		if err != nil {
			return err
		}
		if len(items) != len(pending) {
			return fmt.Errorf("bulk response has %d items for %d operations", len(items), len(pending))
		}
		refusing := node
		var retry []int
		var retryReason string
		for n, item := range items {
			i := pending[n]
			switch {
			case item.Status >= 200 && item.Status < 300:
				results[i] = Result{Outcome: Indexed}
			case item.Status == http.StatusConflict:
				results[i] = Result{Outcome: Superseded}
			case retryable(item.Status):
				retry = append(retry, i)
				retryReason = item.String()
			case item.Status == http.StatusNotFound:
				// Elasticsearch also says so if a node has not opened its copy yet, or
				// has closed it because it lost the master.
				exists, err := c.exists(ctx, &node, index)
				if err != nil {
					return err
				}
				if !exists {
					return fmt.Errorf("write to index %s: %s", index, item)
				}
				retry = append(retry, i)
				retryReason = item.String()
			case item.Status == http.StatusBadRequest && !systemic[item.Error.Type]:
				results[i] = Result{Outcome: Rejected, Reason: item.String()}
			default:
				return fmt.Errorf("write to index %s: %s", index, item)
			}
		}
		if len(retry) == 0 {
			return nil
		}
		log.Printf("elasticsearch refused %d of %d documents, retrying: %s", len(retry), len(pending), retryReason)
		if err := c.sleep(ctx, attempt); err != nil {
			return err
		}
		if node == refusing { // the look for the index may have found another one
			node++
		}
		pending = retry
		body = nil
		for _, i := range pending {
			body = append(body, encode(ops[i])...)
		}
	}
}

// systemic lists the errors that Elasticsearch reports with status 400 although
// the index is at fault. Documents have a fixed set of fields, so an unmapped
// one means that the index has the wrong mapping.
var systemic = map[string]bool{
	"index_closed_exception":           true,
	"strict_dynamic_mapping_exception": true,
}

type item struct {
	Status int `json:"status"`
	Error  struct {
		Type     string `json:"type"`
		Reason   string `json:"reason"`
		CausedBy struct {
			Reason string `json:"reason"`
		} `json:"caused_by"`
	} `json:"error"`
}

func (i item) String() string {
	s := fmt.Sprintf("%d %s: %s", i.Status, i.Error.Type, i.Error.Reason)
	if i.Error.CausedBy.Reason != "" {
		s += ": " + i.Error.CausedBy.Reason
	}
	return s
}

func (c *Client) bulk(ctx context.Context, node *int64, index string, body []byte) ([]item, error) {
	path := "/" + index + "/_bulk?filter_path=error,items.*.status,items.*.error"
	status, response, err := c.do(ctx, node, http.MethodPost, path, body)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("bulk request to index %s: status %d: %s", index, status, Snippet(response))
	}
	var decoded struct {
		Items []struct {
			Index item `json:"index"`
		} `json:"items"`
	}
	if err := json.Unmarshal(response, &decoded); err != nil {
		return nil, fmt.Errorf("decode bulk response: %w", err)
	}
	items := make([]item, len(decoded.Items))
	for i := range decoded.Items {
		items[i] = decoded.Items[i].Index
	}
	return items, nil
}

func (c *Client) exists(ctx context.Context, node *int64, index string) (bool, error) {
	// Only a node that is in touch with the master knows. Another one refuses this, and
	// the next one is asked.
	if _, _, err := c.do(ctx, node, http.MethodGet, "/_cluster/health?master_timeout=5s", nil); err != nil {
		return false, err
	}
	status, _, err := c.do(ctx, node, http.MethodHead, "/"+index, nil)
	if err == nil && status != http.StatusOK && status != http.StatusNotFound {
		err = fmt.Errorf("HEAD /%s: status %d", index, status)
	}
	return status == http.StatusOK, err
}

// Do sends one request and returns the response, whatever its status, except
// that it retries network errors, overload and server errors until ctx ends,
// each time on the next node. Every request must therefore be safe to repeat.
func (c *Client) Do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	node := c.node.Load()
	return c.do(ctx, &node, method, path, body)
}

// do starts at node, and leaves in it the one that answered.
func (c *Client) do(ctx context.Context, node *int64, method, path string, body []byte) (int, []byte, error) {
	for attempt := 0; ; attempt++ {
		*node %= int64(len(c.nodes))
		status, response, err := c.send(ctx, c.nodes[*node], method, path, body)
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		if err == nil && !retryable(status) {
			c.node.Store(*node)
			return status, response, nil
		}
		if err == nil {
			err = fmt.Errorf("status %d: %s", status, Snippet(response))
		}
		if len(c.nodes) > 1 {
			err = fmt.Errorf("%s: %w", c.nodes[*node], err)
		}
		log.Printf("elasticsearch unavailable, retrying: %v", err)
		if err := c.sleep(ctx, attempt); err != nil {
			return 0, nil, err
		}
		*node++
	}
}

func (c *Client) send(ctx context.Context, node, method, path string, body []byte) (int, []byte, error) {
	if len(c.nodes) > 1 {
		var abandon context.CancelCauseFunc
		ctx, abandon = context.WithCancelCause(ctx)
		defer abandon(nil)
		go c.watch(ctx, node, abandon)
	}
	status, response, err := c.exchange(ctx, node, method, path, body)
	if err != nil && context.Cause(ctx) == errSilent {
		// The other connections to the node are no better.
		c.http.CloseIdleConnections()
		err = errSilent
	}
	return status, response, err
}

func (c *Client) exchange(ctx context.Context, node, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, node+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(resp.Body)
	return resp.StatusCode, response, err
}

// watch abandons a request, which ends ctx, once its node answers nothing at all. A
// machine that is frozen or unplugged neither refuses nor resets a connection, so only
// the silence tells. A node that is slow and answers the probes keeps its request:
// under overload, sending it again elsewhere would add to the load and might never end.
func (c *Client) watch(ctx context.Context, node string, abandon context.CancelCauseFunc) {
	for silent := 0; silent < silentProbes; {
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.probePause):
		}
		if c.answers(ctx, node) {
			silent = 0
		} else {
			silent++
		}
	}
	abandon(errSilent)
}

// answers reports whether the node answers a request that needs no other node,
// whatever the answer.
func (c *Client) answers(ctx context.Context, node string) bool {
	ctx, cancel := context.WithTimeout(ctx, c.probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, node+"/", nil)
	if err != nil {
		return false
	}
	resp, err := c.probe.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return true
}

func retryable(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusRequestTimeout || status >= 500
}

// sleep comes before every retry. It waits between half and all of an
// exponentially growing delay.
func (c *Client) sleep(ctx context.Context, attempt int) error {
	c.retries.Add(1)
	d := c.maxBackoff
	if attempt < 20 { // beyond that the shift could overflow
		d = min(d, c.minBackoff<<attempt)
	}
	d = d/2 + rand.N(d/2+1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// Snippet shortens a response body for an error message.
func Snippet(body []byte) string {
	const limit = 500
	if len(body) > limit {
		return string(body[:limit]) + "..."
	}
	return string(body)
}
