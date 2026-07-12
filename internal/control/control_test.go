// Table-driven pure tests for every scenario state machine and the
// priority merge. Each known defect gets its reproduction here first.
package control

import (
	"reflect"
	"sort"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func snapshotWith(mutate func(*observe.Snapshot)) observe.Snapshot {
	s := observe.Snapshot{
		Discovery: observe.DiscoveryObservation{
			Ran:     true,
			Writer:  "db-1",
			Readers: []string{"db-0", "db-2"},
		},
		Monitor: observe.MonitorObservation{
			Ran: true,
			Hosts: map[string]observe.HostCheck{
				"db-1": {Reachable: true},
				"db-0": {Reachable: true, ReadOnly: true},
				"db-2": {Reachable: true, ReadOnly: true},
			},
		},
		RDS: observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Writer:  "db-1",
		},
	}
	if mutate != nil {
		mutate(&s)
	}
	return s
}

func TestDecideEvidence(t *testing.T) {
	cases := []struct {
		name           string
		mutate         func(*observe.Snapshot)
		wantConfidence string
		wantWriter     string
	}{
		{
			name:           "sql rds and monitor agree",
			mutate:         nil,
			wantConfidence: ConfidenceConfirmed,
			wantWriter:     "db-1",
		},
		{
			name: "sql alone without monitor support is probable",
			mutate: func(s *observe.Snapshot) {
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceProbable,
			wantWriter:     "db-1",
		},
		{
			name: "sql plus writable monitor check confirms without rds",
			mutate: func(s *observe.Snapshot) {
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeBusy}
			},
			wantConfidence: ConfidenceConfirmed,
			wantWriter:     "db-1",
		},
		{
			name: "rds stands in when sql failed",
			mutate: func(s *observe.Snapshot) {
				s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "connect timeout"}
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceProbable,
			wantWriter:     "db-1",
		},
		{
			name: "sql and rds disagree is a conflict",
			mutate: func(s *observe.Snapshot) {
				s.RDS.Writer = "db-2"
			},
			wantConfidence: ConfidenceConflict,
			wantWriter:     "",
		},
		{
			name: "monitor vetoes a read-only claimed writer",
			mutate: func(s *observe.Snapshot) {
				s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
			},
			wantConfidence: ConfidenceConflict,
			wantWriter:     "",
		},
		{
			name: "nothing answered is unknown",
			mutate: func(s *observe.Snapshot) {
				s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "down"}
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeFailed}
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceUnknown,
			wantWriter:     "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := DecideEvidence(snapshotWith(tc.mutate))
			if got.Confidence != tc.wantConfidence {
				t.Fatalf("confidence = %s (%+v), want %s", got.Confidence, got, tc.wantConfidence)
			}
			if got.Writer != tc.wantWriter {
				t.Fatalf("writer = %q, want %q", got.Writer, tc.wantWriter)
			}
			if got.Confidence == ConfidenceConflict && len(got.Conflicts) == 0 {
				t.Fatalf("a conflict verdict must name its conflicts")
			}
		})
	}
}

func TestDecideEvidenceReadersExcludeWriterAndKeepUnreachable(t *testing.T) {
	got := DecideEvidence(snapshotWith(func(s *observe.Snapshot) {
		// db-2 is unreachable this pass: it stays in the evidence view;
		// removal timing belongs to the reader scenario's thresholds.
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
	}))
	sort.Strings(got.Readers)
	if !reflect.DeepEqual(got.Readers, []string{"db-0", "db-2"}) {
		t.Fatalf("readers = %v", got.Readers)
	}
}
