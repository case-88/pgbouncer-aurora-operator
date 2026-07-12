// Tests for fact collection: assembly completeness, bounded RDS outcomes,
// and identity-carrying discovery results.
package observe

import (
	"reflect"
	"testing"
	"time"
)

func TestInstanceDomainDerivation(t *testing.T) {
	cases := []struct {
		endpoint string
		want     string
	}{
		{"mycluster.cluster-abc123.ap-northeast-2.rds.amazonaws.com", "abc123.ap-northeast-2.rds.amazonaws.com"},
		{"pg-poc.cluster-xyz.eu-west-1.rds.amazonaws.com", "xyz.eu-west-1.rds.amazonaws.com"},
		{"plainhost", ""},
	}
	for _, tc := range cases {
		if got := instanceDomain(tc.endpoint); got != tc.want {
			t.Fatalf("instanceDomain(%q) = %q, want %q", tc.endpoint, got, tc.want)
		}
	}
}

func TestParseReplicaRowsSplitsWriterAndReaders(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID, LastUpdate: now},
		{ServerID: "db-0", SessionID: "session-a", LastUpdate: now},
		{ServerID: "db-2", SessionID: "session-b", LastUpdate: now},
	}
	got := parseReplicaRows(rows, "abc.region.rds.amazonaws.com", 5432, now)
	if got.Writer != "db-1" {
		t.Fatalf("writer = %q", got.Writer)
	}
	if !reflect.DeepEqual(got.Readers, []string{"db-0", "db-2"}) {
		t.Fatalf("readers = %v", got.Readers)
	}
	if got.Endpoints["db-1"] != "db-1.abc.region.rds.amazonaws.com" {
		t.Fatalf("endpoint = %q", got.Endpoints["db-1"])
	}
	if got.Port != 5432 {
		t.Fatalf("port = %d", got.Port)
	}
}

// A failed-over old writer lingers in aurora_replica_status() with a
// stale last_update_timestamp: it must be dropped, not reported.
func TestParseReplicaRowsDropsStaleRows(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID, LastUpdate: now},
		{ServerID: "db-old", SessionID: "session-x", LastUpdate: now.Add(-2 * time.Minute)},
	}
	got := parseReplicaRows(rows, "abc.example", 5432, now)
	if len(got.Readers) != 0 {
		t.Fatalf("stale row must be dropped: %v", got.Readers)
	}
	if _, exists := got.Endpoints["db-old"]; exists {
		t.Fatalf("stale row must not expose an endpoint")
	}
}

func TestParseReplicaRowsWithoutFreshTimestampKeepsRow(t *testing.T) {
	got := parseReplicaRows([]replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID},
	}, "abc.example", 5432, time.Unix(1752300000, 0))
	if got.Writer != "db-1" {
		t.Fatalf("a row without a timestamp must be kept: %+v", got)
	}
}
