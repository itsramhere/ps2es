//go:build apps

// These tests need the programs in containers, from "make up APPS=1" or "make up SECURE=1".
// They kill every part of the stack and require that Docker brings it back.
package test

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"elastic-proj/internal/pipeline"
)

// real is the index that the containers maintain.
var (
	index = env("INDEXER_INDEX", pipeline.Index)
	real  = target{topic: topic, index: index, alias: pipeline.Alias, group: pipeline.Group(index)}
)

// once are the services that do something at the start and end.
var once = []string{"secrets", "backup-dir", "kafka-rules"}

// Every server and program gets a new certificate while rows change.
func TestCertificatesAreRenewed(t *testing.T) {
	if secrets == "" {
		t.Skip("needs SECURE=1")
	}
	serial := func(address string) string {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 10 * time.Second}, "tcp", address, &tls.Config{InsecureSkipVerify: true})
		must(t, err)
		defer conn.Close()
		return conn.ConnectionState().PeerCertificates[0].SerialNumber.String()
	}
	nodes := map[string]string{}
	for _, address := range append(strings.Split(env("KAFKA_BROKERS", pipeline.Brokers), ","), elasticsearchNodes...) {
		address = strings.TrimPrefix(address, "https://")
		nodes[address] = serial(address)
	}
	started := map[string]string{}
	for _, c := range containers(t, "indexer", "fanout") {
		started[c.Name] = c.ID
	}
	changes := startToughLoad(t, clusterLoad)
	changes.wait(t, 200)
	if out, err := command(t, "../deploy/make-secrets.sh", "--renew"); err != nil {
		t.Fatal(out)
	}
	mustMake(t, "roll")
	for address, old := range nodes {
		if serial(address) == old {
			t.Errorf("%s still shows its old certificate", address)
		}
	}
	for _, c := range containers(t, "indexer", "fanout") {
		if started[c.Name] == c.ID {
			t.Errorf("%s was not replaced, so it still has its old certificate", c.Name)
		}
	}
	changes.wait(t, 200)
	changes.stop()
	waitPassedOn(t)
	waitConverged(t, real)
	mustMake(t, "reconcile", "ARGS=")
}

type container struct {
	ID           string `json:"Id"`
	Name         string
	RestartCount int
	State        struct {
		Pid    int
		Status string
		Health *struct{ Status string }
	}
	HostConfig struct {
		Memory        int64
		RestartPolicy struct{ Name string }
		LogConfig     struct{ Config map[string]string }
	}
	Config struct{ Labels map[string]string }
}

func (c container) service() string { return c.Config.Labels["com.docker.compose.service"] }

func containers(t *testing.T, services ...string) []container {
	t.Helper()
	ids := strings.Fields(compose(t, append([]string{"--profile", "*", "ps", "-aq"}, services...)...))
	if len(ids) == 0 {
		t.Fatalf("no containers of %v", services)
	}
	return inspectAll(t, ids...)
}

func inspectAll(t *testing.T, ids ...string) []container {
	t.Helper()
	out, err := exec.Command("docker", append([]string{"inspect"}, ids...)...).Output()
	must(t, err)
	var found []container
	must(t, json.Unmarshal(out, &found))
	return found
}

func TestContainersAreLimited(t *testing.T) {
	for _, c := range containers(t) {
		if c.HostConfig.Memory == 0 || c.HostConfig.LogConfig.Config["max-size"] == "" || c.HostConfig.LogConfig.Config["max-file"] == "" {
			t.Errorf("%s: memory %d, logs %v; want limits", c.Name, c.HostConfig.Memory, c.HostConfig.LogConfig.Config)
		}
		if !slices.Contains(once, c.service()) && c.HostConfig.RestartPolicy.Name != "unless-stopped" {
			t.Errorf("%s: restart %q", c.Name, c.HostConfig.RestartPolicy.Name)
		}
	}
}

func TestEverythingComesBack(t *testing.T) {
	changes := startToughLoad(t, longLoad)
	changes.wait(t, 200)
	image := strings.Fields(compose(t, "config", "--images", "postgres"))[0]
	for _, victim := range containers(t) {
		if slices.Contains(once, victim.service()) {
			continue
		}
		// "docker kill" would count as a wish to stop it.
		out, err := exec.Command("docker", "run", "--rm", "--privileged", "--pid=host", "--entrypoint", "bash", image,
			"-c", fmt.Sprintf("kill -9 %d", victim.State.Pid)).CombinedOutput()
		if err != nil {
			t.Fatalf("kill %s: %v %s", victim.Name, err, out)
		}
		started := time.Now()
		within(t, 3*time.Minute, victim.Name+" comes back", func() error {
			c := inspectAll(t, victim.Name)[0]
			if c.RestartCount == victim.RestartCount || c.State.Status != "running" || c.State.Health != nil && c.State.Health.Status != "healthy" {
				return fmt.Errorf("%d restarts, %+v", c.RestartCount, c.State)
			}
			return nil
		})
		t.Logf("%s is back after %s", victim.Name, time.Since(started).Round(time.Second))
		changes.wait(t, 100)
	}
	finishReal(t, changes)
}

// finishReal ends the load and requires that no change was lost.
func finishReal(t *testing.T, changes *load) {
	t.Helper()
	changes.stop()
	waitPassedOn(t)
	waitConverged(t, real)
	if out, err := command(t, "make", "-C", "..", "reconcile", "ARGS="); err != nil {
		t.Errorf("make reconcile: %v\n%s", err, out)
	}
}

func TestNextIndex(t *testing.T) {
	makeRuns := func(args ...string) {
		t.Helper()
		if _, err := command(t, "make", append([]string{"-C", ".."}, args...)...); err != nil {
			t.Fatalf("make %v: %v", args, err)
		}
	}
	runs := func(service string, want int) {
		t.Helper()
		ids := strings.Fields(compose(t, "--profile", "*", "ps", "-q", service))
		if len(ids) != want {
			t.Errorf("%d containers of %s, want %d", len(ids), service, want)
		}
	}
	next := newTarget(t, topic)
	next.alias = pipeline.Alias
	changes := startToughLoad(t, longLoad)
	t.Cleanup(func() {
		makeRuns("apps", "INDEXER_NEXT_INDEX=", "INDEXER_INDEX="+real.index)
		waitDrained(t, real)
		makeRuns("reindex", "ARGS=switch -index "+real.index)
	})

	makeRuns("reindex", "ARGS=build -index "+next.index+" -mapping deploy/mappings/name-prefix.json")
	makeRuns("apps", "INDEXER_NEXT_INDEX="+next.index)
	runs("indexer-next", 2)
	changes.wait(t, 100)
	makeRuns("reindex", "ARGS=switch -index "+next.index)
	changes.wait(t, 100)
	makeRuns("apps", "INDEXER_INDEX="+next.index, "INDEXER_NEXT_INDEX=")
	runs("indexer-next", 0)
	runs("indexer", 2)
	changes.wait(t, 100)
	changes.stop()
	waitPassedOn(t)
	waitConverged(t, next)
	if _, err := command(t, "make", "-C", "..", "reconcile", "ARGS=", "INDEXER_INDEX="+next.index); err != nil {
		t.Errorf("make reconcile: %v", err)
	}
}

func TestPrometheusFindsTheContainers(t *testing.T) {
	for promql, want := range map[string]float64{
		`count(up{job="indexer"} == 1)`:                                  float64(len(containers(t, "indexer"))),
		`count(up{job=~"kafka|postgres"} == 1)`:                          2,
		`count(pg_up == 1)`:                                              1,
		`count(kafka_consumergroup_members{consumergroup="fanout"} > 0)`: 1,
	} {
		eventually(t, promql, func() error {
			if value, _ := query(t, promql); value != want {
				return fmt.Errorf("%v, want %v", value, want)
			}
			return nil
		})
	}
}
