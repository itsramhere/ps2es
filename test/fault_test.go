//go:build faults

// These tests stop and kill the containers of the stack, so none of them is
// parallel, and nothing else may use the stack meanwhile. "make faults" also
// starts the monitoring, because they ask Prometheus what an operator would see.

package test

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var outageLength = flag.Duration("outage", 30*time.Second, "how long Elasticsearch, Debezium and Kafka are away")

func init() { needNodes = 1 }

// The two ways a service goes away: with and without the chance to clean up.
var ways = []string{"stop", "kill"}

// takeDown makes a service go away. Whatever happens to the test, it comes back
// before the test's other cleanups, which need it.
func takeDown(t *testing.T, how, service string) {
	t.Helper()
	t.Cleanup(func() { bring(t, service) })
	t.Logf("%s %s", how, service)
	compose(t, how, service)
}

// beforeBulk returns the URL of a proxy to Elasticsearch that calls do before it
// passes on a bulk request with this body.
func beforeBulk(t *testing.T, do func(body string)) string {
	u, err := url.Parse(elasticsearchNodes[0])
	must(t, err)
	proxy := httputil.NewSingleHostReverseProxy(u)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/_bulk") {
			// The server notices a lost client only once the body is read.
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			do(string(body))
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	return s.URL
}

// Every kill hits a batch of new changes that Elasticsearch has not seen. Changes
// from a replay would not do: most of them have been overtaken since, so nobody
// would miss them.
func TestIndexersKilledRepeatedly(t *testing.T) {
	tg, changes, first := underLoad(t)
	type victim struct {
		*process
		writing chan struct{}
	}
	launchVictim := func() victim {
		writing := make(chan struct{}, 1)
		es := beforeBulk(t, func(string) {
			select {
			case writing <- struct{}{}:
			default:
			}
			time.Sleep(300 * time.Millisecond)
		})
		return victim{startVisible(t, tg, "-elasticsearch", es), writing}
	}
	running := []victim{launchVictim(), launchVictim()}
	first.stop()
	const kills = 10
	for i := range kills {
		changes.wait(t, 50+20*i) // never at the same point of the group's life
		v := running[0]
		select { // forget a request that has already ended
		case <-v.writing:
		default:
		}
		select {
		case <-v.writing:
		case <-time.After(patience):
			t.Fatalf("indexer %d writes nothing", i)
		}
		v.kill()
		running = append(running[1:], launchVictim())
	}
	t.Logf("%d indexers killed while they were writing", kills)
	finish(t, tg, changes)
	for _, v := range running {
		mustRun(t, v.process)
	}
}

func TestIndexersComeAndGo(t *testing.T) {
	tg, changes, first := underLoad(t)
	members := func(n int) {
		t.Helper()
		eventually(t, fmt.Sprintf("%d indexers", n), func() error {
			groups, err := admin.DescribeGroups(t.Context(), tg.group)
			if err == nil && (len(groups[tg.group].Members) != n || groups[tg.group].State != "Stable") {
				err = fmt.Errorf("%d members, %s", len(groups[tg.group].Members), groups[tg.group].State)
			}
			return err
		})
		changes.wait(t, 100)
	}
	running := []*process{first}
	for range 3 { // up to 4, down to 1, and again
		for n := 2; n <= 4; n++ {
			running = append(running, startVisible(t, tg))
			members(n)
		}
		for n := 3; n >= 1; n-- {
			if counts := running[0].stop(); counts["events"] == 0 {
				t.Error("an indexer left without having done anything")
			}
			running = running[1:]
			members(n)
		}
	}
	finish(t, tg, changes)
}

func TestElasticsearchOutage(t *testing.T) {
	for _, how := range ways {
		t.Run(how, func(t *testing.T) {
			tg, changes, p := underLoad(t)
			// The second time, one of two indexers dies during the outage. What it
			// holds then is not written, and must not be lost with it. The other one
			// cannot join the new round of the group before its batch is done, so
			// Kafka drops it.
			alert, doomed := "IndexerNotCatchingUp", (*process)(nil)
			if how == "kill" {
				alert, doomed = "NoIndexerRunning", startVisible(t, tg)
				waitDrained(t, tg)
			}

			down := time.Now()
			takeDown(t, how, "elasticsearch")
			changes.wait(t, 50)
			committed, early, err := lag(tg)
			must(t, err)
			if doomed != nil {
				doomed.kill()
			}
			waitMetric(t, fmt.Sprintf(`indexer_elasticsearch_retries_total{index=%q} > 0`, tg.index))
			time.Sleep(max(*outageLength-time.Since(down), 0))
			after, late, err := lag(tg)
			must(t, err)
			if early == 0 || late <= early {
				t.Errorf("%d events waited at first and %d at the end, want more and more", early, late)
			}
			if after != committed {
				t.Errorf("%d events were committed while nothing could be written", after-committed)
			}
			if *outageLength >= 4*time.Minute {
				waitAlert(t, "firing", fmt.Sprintf(`alertname=%q, consumergroup=%q`, alert, tg.group))
			}
			away := time.Since(down)
			back := time.Now()
			bring(t, "elasticsearch")
			waitDrained(t, tg)
			t.Logf("away for %s with %d events waiting; drained %s after the start", away.Round(time.Second), late, time.Since(back).Round(time.Second))
			finish(t, tg, changes)
			mustRun(t, p)
		})
	}
}

func TestDebeziumOutage(t *testing.T) {
	const kept = `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name = 'debezium_products'`
	for _, how := range ways {
		t.Run(how, func(t *testing.T) {
			tg, changes, p := underLoad(t)
			down := time.Now()
			takeDown(t, how, "connect")
			eventually(t, "the slot is inactive", func() error {
				if slotActive(t) == nil {
					return fmt.Errorf("still active")
				}
				return nil
			})
			var before, after int64
			must(t, db.QueryRow(t.Context(), kept).Scan(&before))
			waitAlert(t, "firing", `alertname="DebeziumNotReading"`)
			time.Sleep(max(*outageLength-time.Since(down), 0))
			must(t, db.QueryRow(t.Context(), kept).Scan(&after))
			if after <= before {
				t.Errorf("the slot kept %d bytes at first and %d later, want more and more", before, after)
			}
			t.Logf("the slot kept %d kB, then %d kB", before>>10, after>>10)
			bring(t, "connect")
			eventually(t, "Debezium reads again", func() error { return slotActive(t) })
			waitMetric(t, `absent(ALERTS{alertname="DebeziumNotReading"})`)
			finish(t, tg, changes)
			mustRun(t, p)
		})
	}
}

func TestKafkaRestart(t *testing.T) {
	for _, how := range ways {
		t.Run(how, func(t *testing.T) {
			tg, changes, p := underLoad(t)
			takeDown(t, how, "kafka")
			time.Sleep(*outageLength)
			mustRun(t, p)
			changes.wait(t, 100)
			bring(t, "kafka")
			finish(t, tg, changes)
			mustRun(t, p)
		})
	}
}

// Kafka goes away while a batch is being written. The indexer then still has
// offsets to commit, and in one case a dead letter to send first. That one waits
// for Kafka by itself, so only the other case meets an absent broker when it
// commits.
func TestKafkaLostWithinBatch(t *testing.T) {
	for _, tt := range []struct {
		name       string
		deadLetter bool
	}{{"offsets", false}, {"dead letter", true}} {
		t.Run(tt.name, func(t *testing.T) {
			held, release := make(chan struct{}), make(chan struct{})
			id := time.Now().UnixNano()
			es := beforeBulk(t, func(body string) {
				if strings.Contains(body, strconv.FormatInt(id, 10)) {
					held <- struct{}{}
					<-release
				}
			})
			tg, changes, p := underLoad(t, "-elasticsearch", es)
			// The delete of a row that never existed marks the batch. A malformed
			// event sent together with it arrives in the same batch.
			key := fmt.Sprintf(`{"id":%d}`, id)
			records := []*kgo.Record{event(topic, id, 1000, nil)}
			if tt.deadLetter {
				records = append(records, &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(`{oops`)})
			}
			send(t, records...)
			select {
			case <-held:
			case <-time.After(patience):
				t.Fatal("no bulk request")
			}
			takeDown(t, "kill", "kafka")
			close(release)
			time.Sleep(*outageLength)
			mustRun(t, p)
			bring(t, "kafka")
			finish(t, tg, changes)
			mustRun(t, p)
			found := slices.ContainsFunc(readAll(t, topic+".dlq"), func(r *kgo.Record) bool { return string(r.Key) == key })
			if found != tt.deadLetter {
				t.Errorf("dead letter found: %t, want %t", found, tt.deadLetter)
			}
		})
	}
}

func TestPostgresRestart(t *testing.T) {
	for _, how := range ways {
		t.Run(how, func(t *testing.T) {
			tg, changes, p := underLoad(t)
			takeDown(t, how, "postgres")
			time.Sleep(5 * time.Second)
			bring(t, "postgres")
			eventually(t, "Debezium reads again", func() error { return slotActive(t) })
			// Its connection for heartbeats is another one, and must be new too.
			var restarted time.Time
			must(t, db.QueryRow(t.Context(), `SELECT now()`).Scan(&restarted))
			eventually(t, "a heartbeat", func() error {
				var beat time.Time
				if err := db.QueryRow(t.Context(), `SELECT beat_at FROM debezium_heartbeat`).Scan(&beat); err != nil {
					return err
				}
				if beat.Before(restarted) {
					return fmt.Errorf("the last one was at %s", beat)
				}
				return nil
			})
			finish(t, tg, changes)
			mustRun(t, p)
		})
	}
}

func TestPostgresRestartDuringFanout(t *testing.T) {
	const size = 3000
	for _, how := range ways {
		t.Run(how, func(t *testing.T) {
			tg, changes, p := underLoad(t)
			c := newCategory(t, "old", size)
			c.waitNamed(tg, "old", size)
			c.rename("new")
			eventually(t, "the fan-out", func() error {
				if n := c.named(tg, "new"); n < size/10 {
					return fmt.Errorf("%d documents", n)
				}
				return nil
			})
			takeDown(t, how, "postgres")
			time.Sleep(5 * time.Second)
			if n := c.named(tg, "new"); n == size {
				t.Fatal("the fan-out was over before Postgres went away")
			} else {
				t.Logf("Postgres went away with %d of %d documents renamed", n, size)
			}
			bring(t, "postgres")
			c.waitNamed(tg, "new", size)
			finish(t, tg, changes)
			mustRun(t, p)
		})
	}
}

func TestFanoutsKilledRepeatedly(t *testing.T) {
	tg, changes, p := underLoad(t)
	for range 5 {
		// It gets partitions once Kafka has noticed that the last one is dead.
		eventually(t, "fanout works", func() error {
			if !strings.Contains(changes.fanout.output.String(), " products in ") {
				return errors.New("nothing is passed on")
			}
			return nil
		})
		time.Sleep(rand.N(time.Second)) // never at the same point of its work
		changes.fanout.kill()
		changes.fanout = startFanout(t)
	}
	finish(t, tg, changes)
	mustRun(t, p)
}

func TestMalformedEvent(t *testing.T) {
	tg, changes, p := underLoad(t)
	letters := len(readAll(t, topic+".dlq"))
	events := waitMetric(t, fmt.Sprintf(`indexer_events_total{index=%q, outcome="indexed"}`, tg.index))
	const value = `{"op":"u","after":{"id":`
	send(t, &kgo.Record{Topic: topic, Partition: 0, Key: []byte(`{"id":1}`), Value: []byte(value)})

	eventually(t, "the dead letter", func() error {
		for _, r := range readAll(t, topic+".dlq")[letters:] {
			if string(r.Value) == value {
				return nil
			}
		}
		return fmt.Errorf("not there yet")
	})
	waitMetric(t, fmt.Sprintf(`indexer_events_total{index=%q, outcome="dead_lettered"} > 0`, tg.index))
	waitAlert(t, "firing", `alertname="NewDeadLetter"`)
	waitMetric(t, fmt.Sprintf(`indexer_events_total{index=%q, outcome="indexed"} > %f`, tg.index, events+100))
	finish(t, tg, changes)
	mustRun(t, p)
}
