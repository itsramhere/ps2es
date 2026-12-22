package reconcile

import (
	"strings"
	"testing"
)

func TestReportIsBounded(t *testing.T) {
	var r Report
	for range 1000 {
		r.Found = append(r.Found, Finding{ID: "123456789", Class: Stale, Fields: []string{"name"}})
		r.Unsettled = append(r.Unsettled, 987654321)
	}
	r.Remaining = r.Found
	var out strings.Builder
	r.Print(&out, false)
	for id, title := range map[string]string{"123456789": "stale=1000", "987654321": "unsettled: 1000"} {
		if n := strings.Count(out.String(), id); n == 0 || n > 20 || !strings.Contains(out.String(), title) {
			t.Errorf("id %s is listed %d times, want a sample and the full count:\n%s", id, n, out.String())
		}
	}
}
