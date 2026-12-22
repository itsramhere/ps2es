package main

import (
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRefused(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{kerr.GroupAuthorizationFailed, true},
		{fmt.Errorf("partition 3: %w", kerr.OffsetMetadataTooLarge), true},
		{kerr.CoordinatorNotAvailable, false},
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, false},
		{io.EOF, false},
	} {
		if got := refused(tt.err); got != tt.want {
			t.Errorf("%v: refused=%t, want %t", tt.err, got, tt.want)
		}
	}
}

// A broker that goes down or comes up can accept a connection and close it at
// once. By default the client takes that for wrong TLS settings, and a consumer
// ends with every error that it does not consider retryable.
func TestBrokerThatHangsUpIsRetryable(t *testing.T) {
	broker, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	go func() {
		for {
			conn, err := broker.Accept()
			if err != nil {
				return
			}
			// Closed with a request unread, the connection would be reset, which
			// the client takes for something else.
			conn.Read(make([]byte, 4096))
			conn.Close()
		}
	}()

	cfg, err := parseConfig([]string{"-brokers", broker.Addr().String()}, func(string) string { return "" }, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	client, err := newKafka(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseAllowingRebalance()
	_, err = kadm.NewClient(client).BrokerMetadata(t.Context())
	if _, ok := errors.AsType[*kgo.ErrFirstReadEOF](err); !ok {
		t.Fatalf("got %v, want the error of a connection closed at once", err)
	}
	if !kgo.IsRetryableBrokerErr(err) {
		t.Errorf("not retryable: %v", err)
	}
}
