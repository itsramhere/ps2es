package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// With one broker there is no other one to turn to.
func TestOnlyClusterClientsLeaveBrokers(t *testing.T) {
	for _, brokers := range [][]string{{"a:1"}, {"a:1", "b:1", "c:1"}} {
		client, err := NewKafkaClient(Kafka{Brokers: brokers})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if often := client.OptValue(kgo.MetadataMaxAge) == metadataMaxAge; often != (len(brokers) > 1) {
			t.Errorf("%d brokers: asks which ones there are every %s", len(brokers), client.OptValue(kgo.MetadataMaxAge))
		}
	}
}

func TestDeadLettersNeedAllCopies(t *testing.T) {
	consumer, err := NewConsumer(Kafka{Brokers: []string{"a:1", "b:1", "c:1"}}, "group", "dlq", []string{"topic"})
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	if acks := consumer.kafka.OptValue(kgo.RequiredAcks); !reflect.DeepEqual(acks, kgo.AllISRAcks()) {
		t.Errorf("acks are %v, want those of all copies in sync", acks)
	}
}

func TestFailoverWaitsForAnotherBroker(t *testing.T) {
	gone := fmt.Errorf("read offsets: %w", &net.OpError{Op: "dial", Err: errors.New("connection refused")})
	for _, tt := range []struct {
		name  string
		first error
		asked int
	}{
		{"broker is gone", gone, 2},
		{"coordinator has moved", &kadm.ShardErrors{Errs: []kadm.ShardError{{Err: kerr.NotCoordinator}}}, 2},
		{"refused", kerr.GroupAuthorizationFailed, 1},
	} {
		asked := 0
		err := Failover(t.Context(), func() error {
			if asked++; asked == 1 {
				return tt.first
			}
			return nil
		})
		if asked != tt.asked || (err == nil) != (tt.asked == 2) {
			t.Errorf("%s: asked %d times, want %d; %v", tt.name, asked, tt.asked, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := Failover(ctx, func() error { return gone }); !errors.Is(err, gone) {
		t.Errorf("%v, want the reason and not only that time was up", err)
	}
}

// listen accepts connections and gives them to handle.
func listen(t *testing.T, handle func(net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go handle(conn)
		}
	}()
	return listener.Addr().String()
}

func TestSilentBrokerIsGivenUpSoon(t *testing.T) {
	address := listen(t, func(net.Conn) {})
	conn, err := brokerDialer(nil)(t.Context(), "tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, deadline := range []time.Time{{}, time.Now().Add(time.Minute)} {
		started := time.Now()
		if err := conn.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		_, err := conn.Read(make([]byte, 1))
		if failed, ok := errors.AsType[net.Error](err); !ok || !failed.Timeout() {
			t.Fatalf("%v, want a timeout", err)
		}
		if took := time.Since(started); took > brokerPatience+time.Second {
			t.Errorf("waited %s for a silent broker", took)
		}
	}
}

func TestSlowAnswersAreNotCutOff(t *testing.T) {
	address := listen(t, func(conn net.Conn) {
		conn.Write([]byte("a"))
		time.Sleep(brokerPatience + time.Second)
		conn.Write([]byte("b"))
	})
	conn, err := brokerDialer(nil)(t.Context(), "tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for range 2 {
		if err := conn.SetReadDeadline(time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			t.Error(err)
		}
	}
}
