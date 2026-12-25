package pipeline

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"elastic-proj/internal/esbulk"
)

// KafkaFrom takes comma-separated brokers. The environment variables KAFKA_CA_FILE,
// KAFKA_CERT_FILE and KAFKA_KEY_FILE, which go together, turn on encryption and name this
// program to the brokers.
func KafkaFrom(brokers string, getenv func(string) string) (Kafka, error) {
	k := Kafka{Brokers: strings.Split(brokers, ",")}
	ca, cert, key := getenv("KAFKA_CA_FILE"), getenv("KAFKA_CERT_FILE"), getenv("KAFKA_KEY_FILE")
	if ca == "" && cert == "" && key == "" {
		return k, nil
	}
	if ca == "" || cert == "" || key == "" {
		return Kafka{}, errors.New("kafka: KAFKA_CA_FILE, KAFKA_CERT_FILE and KAFKA_KEY_FILE must be set together")
	}
	var err error
	if k.TLS, err = trust(ca); err != nil {
		return Kafka{}, fmt.Errorf("kafka: %w", err)
	}
	own, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return Kafka{}, fmt.Errorf("kafka: %w", err)
	}
	k.TLS.Certificates = []tls.Certificate{own}
	expiries.Store("this program", own.Leaf.NotAfter)
	return k, nil
}

// ElasticsearchFrom takes the comma-separated URLs of a cluster's nodes. The login is in the
// environment variables ELASTICSEARCH_USER and ELASTICSEARCH_PASSWORD_FILE, and
// ELASTICSEARCH_CA_FILE names the authority whose certificates to trust.
func ElasticsearchFrom(urls string, getenv func(string) string) (esbulk.Cluster, error) {
	c := esbulk.Cluster{User: getenv("ELASTICSEARCH_USER")}
	for raw := range strings.SplitSeq(urls, ",") {
		u, err := url.Parse(strings.TrimSpace(raw))
		// No message quotes the URL before this is ruled out.
		if err != nil || u.User != nil {
			return esbulk.Cluster{}, errors.New("elasticsearch: a URL is malformed or holds a login, which belongs in ELASTICSEARCH_USER and ELASTICSEARCH_PASSWORD_FILE")
		}
		if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
			return esbulk.Cluster{}, fmt.Errorf("elasticsearch: %q is not an http or https URL", raw)
		}
		if u.Scheme == "http" && c.User != "" {
			return esbulk.Cluster{}, fmt.Errorf("elasticsearch: the password would go to %s without encryption", u)
		}
		c.Nodes = append(c.Nodes, strings.TrimRight(u.String(), "/"))
	}
	file := getenv("ELASTICSEARCH_PASSWORD_FILE")
	if (c.User == "") != (file == "") {
		return esbulk.Cluster{}, errors.New("elasticsearch: ELASTICSEARCH_USER and ELASTICSEARCH_PASSWORD_FILE must be set together")
	}
	if file != "" {
		password, err := os.ReadFile(file)
		if err != nil {
			return esbulk.Cluster{}, fmt.Errorf("elasticsearch: %w", err)
		}
		c.Password = strings.TrimSpace(string(password))
	}
	if ca := getenv("ELASTICSEARCH_CA_FILE"); ca != "" {
		var err error
		if c.TLS, err = trust(ca); err != nil {
			return esbulk.Cluster{}, fmt.Errorf("elasticsearch: %w", err)
		}
	}
	return c, nil
}

// trust returns settings that accept only certificates of the authorities in file.
func trust(file string) (*tls.Config, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	authorities := x509.NewCertPool()
	if !authorities.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", file)
	}
	config := &tls.Config{RootCAs: authorities, MinVersion: tls.VersionTLS12}
	noteExpiry(config)
	return config, nil
}

// expiries holds, as a time.Time, when the certificate ends that each server showed last.
var expiries sync.Map

// CertificateExpiries returns when the certificates end that this program uses or has seen,
// by the names in them.
func CertificateExpiries() map[string]time.Time {
	found := map[string]time.Time{}
	expiries.Range(func(name, end any) bool {
		found[name.(string)] = end.(time.Time)
		return true
	})
	return found
}

func noteExpiry(config *tls.Config) {
	config.VerifyConnection = func(state tls.ConnectionState) error {
		shown := state.PeerCertificates[0]
		expiries.Store(shown.Subject.CommonName, shown.NotAfter)
		return nil
	}
}
