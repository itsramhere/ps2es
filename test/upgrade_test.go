//go:build upgrade

// "make upgrade-test" starts a stack of its own with older versions, for these tests to replace.
package test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

// versions returns the image of every service that runs.
func versions(t *testing.T) map[string]string {
	t.Helper()
	found := map[string]string{}
	for line := range strings.Lines(compose(t, "ps", "--format", "{{.Service}} {{.Image}}")) {
		service, image, _ := strings.Cut(strings.TrimSpace(line), " ")
		found[service] = image
	}
	return found
}

// wanted returns the image of every service in the Compose files.
func wanted(t *testing.T) map[string]string {
	t.Helper()
	var config struct {
		Services map[string]struct{ Image string }
	}
	must(t, json.Unmarshal([]byte(compose(t, "config", "--format", "json")), &config))
	found := map[string]string{}
	for name, s := range config.Services {
		found[name] = s.Image
	}
	return found
}

func requirePresent(t *testing.T, services ...string) {
	t.Helper()
	running, want := versions(t), wanted(t)
	for _, s := range services {
		if running[s] == "" || running[s] != want[s] {
			t.Errorf("%s runs %q, want %q", s, running[s], want[s])
		}
	}
}

// keepSettings puts deploy/.env back, because other stacks use it as well.
func keepSettings(t *testing.T) {
	const file = "../deploy/.env"
	before, err := os.ReadFile(file)
	t.Cleanup(func() {
		if errors.Is(err, os.ErrNotExist) {
			os.Remove(file)
		} else if err := os.WriteFile(file, before, 0o600); err != nil {
			t.Error(err)
		}
	})
}

// searchAllTheTime counts searches that no node answered within the usual patience of a caller,
// and the longest time without an answer.
func searchAllTheTime(t *testing.T, alias string) (stop func() (answered int, longest time.Duration)) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	answered, longest, last := 0, time.Duration(0), time.Now()
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			for _, node := range elasticsearchNodes {
				one, cancelOne := context.WithTimeout(ctx, 3*time.Second)
				status, _, err := askNode(one, node, http.MethodGet, "/"+alias+"/_search?size=1", "")
				cancelOne()
				if err == nil && status == http.StatusOK {
					answered++
					longest = max(longest, time.Since(last))
					last = time.Now()
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	t.Cleanup(cancel)
	return func() (int, time.Duration) {
		cancel()
		<-done
		return answered, longest
	}
}

func finishUpgrade(t *testing.T, changes *load) {
	t.Helper()
	changes.wait(t, 100)
	changes.stop()
	waitPassedOn(t)
	waitConverged(t, maintained(t))
	mustMake(t, "reconcile", "ARGS=")
}

func TestEveryPartIsReplaced(t *testing.T) {
	if len(elasticsearchNodes) == 1 {
		t.Skip("needs CLUSTER=1")
	}
	services := []string{"kafka", "kafka-2", "kafka-3", "elasticsearch", "elasticsearch-2", "elasticsearch-3", "postgres", "connect"}
	old, want := versions(t), wanted(t)
	for _, s := range services {
		if old[s] == want[s] {
			t.Fatalf("%s has the present version already", s)
		}
	}
	changes := startToughLoad(t, clusterLoad)
	changes.wait(t, 200)
	stop := searchAllTheTime(t, maintained(t).alias)
	mustMake(t, "roll")
	answered, longest := stop()
	t.Logf("%d searches, the longest time without an answer was %s", answered, longest.Round(time.Millisecond))
	if longest > 10*time.Second {
		t.Errorf("searches paused for %s", longest)
	}
	requirePresent(t, services...)
	_, release, _ := strings.Cut(want["kafka"], ":")
	release = release[:strings.LastIndex(release, ".")]
	compose(t, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-features.sh", "--bootstrap-server", "localhost:19092",
		"--command-config", "/etc/kafka/client.properties", "upgrade", "--release-version", release)
	finishUpgrade(t, changes)
}

func TestPostgresGetsNewBigVersion(t *testing.T) {
	if len(elasticsearchNodes) > 1 {
		t.Skip("needs the small stack")
	}
	keepSettings(t)
	changes := startToughLoad(t, longLoad)
	changes.wait(t, 300)
	changes.stop()
	before := fingerprint(t)

	// The new version must not begin with empty tables.
	compose(t, "up", "-d", "--no-deps", "postgres")
	eventually(t, "a refusal", func() error {
		if out := compose(t, "logs", "--tail", "40", "postgres"); !strings.Contains(out, "there appears to be PostgreSQL data in") {
			return errors.New(out)
		}
		return nil
	})

	stop := searchAllTheTime(t, maintained(t).alias)
	for range 3 {
		if makeUntil(t, 2, "upgrade-postgres", "YES=1") {
			t.Fatal("the upgrade ended before it was killed")
		}
	}
	mustMake(t, "upgrade-postgres", "YES=1")
	answered, longest := stop()
	t.Logf("%d searches, the longest time without an answer was %s", answered, longest.Round(time.Millisecond))
	requirePresent(t, "postgres")
	if after := fingerprint(t); after != before {
		t.Errorf("the tables are %s, want %s", after, before)
	}
	if !slices.Contains(strings.Fields(compose(t, "exec", "-T", "postgres", "ls", "/var/lib/postgresql/old")), "17") {
		t.Error("the old data is gone")
	}
	more := startToughLoad(t, longLoad)
	more.wait(t, 200)
	finishUpgrade(t, more)
	mustMake(t, "roll") // also works with one node of each kind
	mustMake(t, "reconcile", "ARGS=")
}
