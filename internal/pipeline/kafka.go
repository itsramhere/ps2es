package pipeline

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const (
	// When a broker dies, the others still send clients to it for about 10 seconds.
	failoverTime = 20 * time.Second

	// The client leaves a broker once another one no longer names it, and asks for that
	// every 5 minutes by default. It needs to: a frozen broker still accepts connections, and
	// one that is cut off from the others only goes on as the leader of its partitions and
	// never has news.
	metadataMaxAge = 10 * time.Second

	// Any broker that runs answers a small question within brokerPatience.
	brokerPatience = 3 * time.Second
	brokerInterval = 5 * time.Second
)

// Failover repeats a request to one certain broker, such as the coordinator of a group
// or the leader of a partition, until another one has taken over. Without that, a
// command that somebody starts just after a broker died would fail.
func Failover(ctx context.Context, ask func() error) error {
	for started := time.Now(); ; {
		err := ask()
		if err == nil || !unanswered(err) || time.Since(started) > failoverTime {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// unanswered reports whether another broker, or the same one later, may do better.
func unanswered(err error) bool {
	failed, ok := errors.AsType[*net.OpError](err)
	return ok && failed.Op == "dial" || kgo.IsRetryableBrokerErr(err) || kerr.IsRetriable(err)
}

// Kafka says how to reach a Kafka cluster.
type Kafka struct {
	Brokers []string
	TLS     *tls.Config // nil for connections without encryption
}

// NewKafkaClient returns a client that also leaves a broker that is silent or cut off.
func NewKafkaClient(kafka Kafka, options ...kgo.Opt) (*kgo.Client, error) {
	options = append(options, kgo.SeedBrokers(kafka.Brokers...))
	cluster := len(kafka.Brokers) > 1
	if cluster {
		options = append(options, kgo.MetadataMaxAge(metadataMaxAge), kgo.Dialer(brokerDialer(kafka.TLS)))
	} else if kafka.TLS != nil {
		options = append(options, kgo.DialTLSConfig(kafka.TLS))
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	if cluster {
		go dropSilentBrokers(client)
	}
	return client, nil
}

// dropSilentBrokers asks all the time which brokers there are, until the client is
// closed. The client gives up everything it wants from a broker once an answer no longer
// names it.
//
// The client asks by itself too, but it may ask the frozen broker. That question waits
// behind all others to the same broker, and each of them tries to connect for 20 seconds.
// Heartbeats arrive faster than that. So the client could miss the new leaders of its
// partitions for as long as the broker was frozen, and read nothing.
func dropSilentBrokers(client *kgo.Client) {
	for {
		pause := brokerInterval
		ctx, cancel := context.WithTimeout(client.Context(), brokerPatience)
		question := kmsg.NewPtrMetadataRequest()
		question.Topics = []kmsg.MetadataRequestTopic{} // none, only the brokers
		if _, err := question.RequestWith(ctx, client); err != nil {
			pause = 100 * time.Millisecond // the next question goes to another broker
		}
		cancel()
		select {
		case <-client.Context().Done():
			return
		case <-time.After(pause):
		}
	}
}

// brokerDialer returns a function that connects, and also agrees on the encryption if there
// is any, within brokerPatience.
func brokerDialer(config *tls.Config) func(ctx context.Context, network, address string) (net.Conn, error) {
	dial := (&net.Dialer{}).DialContext
	if config != nil {
		dial = (&tls.Dialer{Config: config}).DialContext
	}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, brokerPatience)
		defer cancel()
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &brokerConn{Conn: conn}, nil
	}
}

// brokerConn is a connection to a broker that has to answer the first question soon. A
// frozen broker accepts connections and stays silent. Later questions, such as for new
// events, may take their time.
type brokerConn struct {
	net.Conn
	answered atomic.Bool
}

func (c *brokerConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.answered.Store(true)
	}
	return n, err
}

func (c *brokerConn) SetReadDeadline(t time.Time) error {
	if soon := time.Now().Add(brokerPatience); !c.answered.Load() && (t.IsZero() || t.After(soon)) {
		t = soon
	}
	return c.Conn.SetReadDeadline(t)
}
