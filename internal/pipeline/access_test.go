package pipeline

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"elastic-proj/internal/esbulk"
)

// authority issues certificates for 127.0.0.1, and keeps them in files.
type authority struct {
	t    *testing.T
	dir  string
	key  *ecdsa.PrivateKey
	cert *x509.Certificate
}

func newAuthority(t *testing.T) *authority {
	a := &authority{t: t, dir: t.TempDir()}
	a.cert, a.key = a.issue("ca", time.Now().Add(time.Hour))
	return a
}

func (a *authority) file(name string) string { return filepath.Join(a.dir, name) }

func (a *authority) issue(name string, end time.Time) (*x509.Certificate, *ecdsa.PrivateKey) {
	a.t.Helper()
	check := func(err error) {
		if err != nil {
			a.t.Fatal(err)
		}
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	check(err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: end, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	issuer, issuerKey := a.cert, a.key
	if issuer == nil {
		template.IsCA, template.BasicConstraintsValid, template.KeyUsage = true, true, x509.KeyUsageCertSign
		issuer, issuerKey = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, &key.PublicKey, issuerKey)
	check(err)
	cert, err := x509.ParseCertificate(der)
	check(err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	check(err)
	check(os.WriteFile(a.file(name+".crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	check(os.WriteFile(a.file(name+".key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	return cert, key
}

// server returns the settings of a server that asks for certificates of the authority.
func (a *authority) server(name string) *tls.Config {
	a.t.Helper()
	pair, err := tls.LoadX509KeyPair(a.file(name+".crt"), a.file(name+".key"))
	if err != nil {
		a.t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(a.cert)
	return &tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: pool}
}

func environment(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

func TestElasticsearchLoginAndTrust(t *testing.T) {
	ours, theirs := newAuthority(t), newAuthority(t)
	end := time.Now().Add(20 * time.Minute).Truncate(time.Second)
	ours.issue("server", end)
	if err := os.WriteFile(ours.file("password"), []byte("geheim\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	asked := 0
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		if user, password, _ := r.BasicAuth(); user != "indexer" || password != "geheim" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	s.TLS = ours.server("server")
	s.Config.ErrorLog = nil
	s.StartTLS()
	defer s.Close()

	status := func(values map[string]string) (int, error) {
		t.Helper()
		cluster, err := ElasticsearchFrom(s.URL, environment(values))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		status, _, err := esbulk.New(cluster, 1000).Do(ctx, http.MethodGet, "/", nil)
		return status, err
	}
	login := map[string]string{
		"ELASTICSEARCH_USER": "indexer", "ELASTICSEARCH_PASSWORD_FILE": ours.file("password"), "ELASTICSEARCH_CA_FILE": ours.file("ca.crt"),
	}
	if got, err := status(login); got != http.StatusOK || err != nil {
		t.Errorf("with the login: %d %v", got, err)
	}
	if got := CertificateExpiries()["server"]; !got.Equal(end) {
		t.Errorf("the certificate ends %v, want %v", got, end)
	}
	if got, err := status(map[string]string{"ELASTICSEARCH_CA_FILE": ours.file("ca.crt")}); got != http.StatusUnauthorized || err != nil {
		t.Errorf("without the login: %d %v, want 401 at once", got, err)
	}
	asked = 0
	login["ELASTICSEARCH_CA_FILE"] = theirs.file("ca.crt")
	if _, err := status(login); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("a server of another authority: %v, want an error about its certificate at once", err)
	}
	if asked != 0 {
		t.Error("a server that is not to be trusted got the request")
	}
}

func TestBadAccessIsRefused(t *testing.T) {
	a := newAuthority(t)
	a.issue("client", time.Now().Add(time.Hour))
	a.issue("other", time.Now().Add(time.Hour))
	if err := os.WriteFile(a.file("password"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		urls   string
		values map[string]string
	}{
		{"https://indexer:geheim@a:9200", nil},
		{"https://b:9200,https://indexer:geheim@a:%zz", nil},
		{"a:9200", nil},
		{"http://a:9200,", nil},
		{"https://a:9200", map[string]string{"ELASTICSEARCH_USER": "indexer"}},
		{"https://a:9200", map[string]string{"ELASTICSEARCH_PASSWORD_FILE": a.file("password")}},
		{"https://a:9200", map[string]string{"ELASTICSEARCH_USER": "indexer", "ELASTICSEARCH_PASSWORD_FILE": a.file("none")}},
		{"http://a:9200", map[string]string{"ELASTICSEARCH_USER": "indexer", "ELASTICSEARCH_PASSWORD_FILE": a.file("password")}},
		{"https://a:9200", map[string]string{"ELASTICSEARCH_CA_FILE": a.file("client.key")}},
	} {
		if _, err := ElasticsearchFrom(c.urls, environment(c.values)); err == nil {
			t.Errorf("%s %v: want an error", c.urls, c.values)
		} else if strings.Contains(err.Error(), "geheim") {
			t.Errorf("the message shows the password: %v", err)
		}
	}
	for _, values := range []map[string]string{
		{"KAFKA_CA_FILE": a.file("ca.crt")},
		{"KAFKA_CERT_FILE": a.file("client.crt"), "KAFKA_KEY_FILE": a.file("client.key")},
		{"KAFKA_CA_FILE": a.file("ca.crt"), "KAFKA_CERT_FILE": a.file("client.crt"), "KAFKA_KEY_FILE": a.file("other.key")},
	} {
		if _, err := KafkaFrom("a:1", environment(values)); err == nil {
			t.Errorf("%v: want an error", values)
		}
	}
}

func TestBrokersKnowTheClient(t *testing.T) {
	a := newAuthority(t)
	a.issue("broker", time.Now().Add(time.Hour))
	a.issue("client", time.Now().Add(time.Hour))
	kafka, err := KafkaFrom("a:1", environment(map[string]string{
		"KAFKA_CA_FILE": a.file("ca.crt"), "KAFKA_CERT_FILE": a.file("client.crt"), "KAFKA_KEY_FILE": a.file("client.key"),
	}))
	if err != nil {
		t.Fatal(err)
	}
	server := a.server("broker")
	server.ClientAuth = tls.RequireAndVerifyClientCert
	address := listen(t, func(conn net.Conn) {
		secure := tls.Server(conn, server)
		if err := secure.Handshake(); err != nil {
			t.Error(err)
			return
		}
		io.WriteString(secure, secure.ConnectionState().PeerCertificates[0].Subject.CommonName+"\n")
	})
	conn, err := brokerDialer(kafka.TLS)(t.Context(), "tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if name := make([]byte, 6); true {
		if _, err := io.ReadFull(conn, name); err != nil || string(name) != "client" {
			t.Errorf("the broker sees %q, %v", name, err)
		}
	}
}

// A frozen broker accepts connections and never answers the greeting.
func TestSilentBrokerIsGivenUpDuringHandshake(t *testing.T) {
	address := listen(t, func(net.Conn) {})
	started := time.Now()
	if _, err := brokerDialer(&tls.Config{})(t.Context(), "tcp", address); err == nil {
		t.Error("want an error")
	}
	if took := time.Since(started); took > brokerPatience+time.Second {
		t.Errorf("waited %s for a silent broker", took)
	}
}
