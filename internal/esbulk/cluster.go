package esbulk

import (
	"bytes"
	"context"
	"crypto/tls"
	"net/http"
)

// Cluster says how to reach an Elasticsearch cluster.
type Cluster struct {
	Nodes    []string    // their URLs, without a slash at the end
	TLS      *tls.Config // nil for the usual one
	User     string      // empty to send no login
	Password string
}

// Transport returns connections of their own, for requests made with Request.
func (c Cluster) Transport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.TLSClientConfig = c.TLS.Clone()
	return t
}

// Request returns a request with the cluster's login.
func (c Cluster) Request(ctx context.Context, method, url string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.User != "" {
		req.SetBasicAuth(c.User, c.Password)
	}
	return req, nil
}
