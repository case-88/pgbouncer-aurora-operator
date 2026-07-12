// Table-driven pure tests for every scenario state machine and the
// priority merge. Each known defect gets its reproduction here first.
package control

import (
	"reflect"
	"sort"
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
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

func readerSnapshot(mutate func(*observe.Snapshot)) observe.Snapshot {
	s := snapshotWith(nil)
	s.Resource = &v1alpha1.PgBouncerAurora{}
	s.Published = observe.PublishedObservation{
		Reader: observe.RolePublished{
			Exists: true,
			Desired: contract.Desired{
				ContractVersion:   1,
				DesiredGeneration: 1,
				Role:              contract.RoleReader,
				BackendHosts:      []string{"db-0.abc.example", "db-2.abc.example"},
				BackendPort:       5432,
				ApplyMode:         contract.ApplyModeReload,
			},
		},
	}
	s.Discovery.Endpoints = map[string]string{
		"db-0": "db-0.abc.example",
		"db-1": "db-1.abc.example",
		"db-2": "db-2.abc.example",
		"db-3": "db-3.abc.example",
	}
	s.Discovery.Port = 5432
	if mutate != nil {
		mutate(&s)
	}
	return s
}

func decideReadersOn(s observe.Snapshot) ReaderVerdict {
	evidence := DecideEvidence(s)
	writer := DecideWriter(s, evidence)
	return DecideReaders(s, evidence, writer.Target)
}

func TestReadersNewReaderJoinsOnlyAfterThreshold(t *testing.T) {
	s := readerSnapshot(func(s *observe.Snapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})

	first := decideReadersOn(s)
	if len(first.Added) != 0 {
		t.Fatalf("first sighting must not add: %+v", first)
	}
	if first.Streaks.ReaderJoining["db-3"] != 1 {
		t.Fatalf("joining streak = %+v", first.Streaks)
	}

	s.Resource.Status.Topology.Streaks = first.Streaks
	second := decideReadersOn(s)
	if len(second.Added) != 1 || second.Added[0] != "db-3" {
		t.Fatalf("second consecutive sighting must add: %+v", second)
	}
	want := []string{"db-0.abc.example", "db-2.abc.example", "db-3.abc.example"}
	if !reflect.DeepEqual(second.Target.Desired.BackendHosts, want) {
		t.Fatalf("hosts = %v", second.Target.Desired.BackendHosts)
	}
}

func TestReadersUnconfirmedCandidateNeverCounts(t *testing.T) {
	s := readerSnapshot(func(s *observe.Snapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		// db-3 shows in topology but the monitor cannot reach it.
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: false}
	})
	verdict := decideReadersOn(s)
	if verdict.Streaks.ReaderJoining["db-3"] != 0 {
		t.Fatalf("unconfirmed candidate must not count: %+v", verdict.Streaks)
	}
}

func TestReadersMissingRemovedAfterThresholdAndResetOnReturn(t *testing.T) {
	gone := func(s *observe.Snapshot) {
		s.Discovery.Readers = []string{"db-0"}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false}
	}

	s := readerSnapshot(gone)
	verdict := decideReadersOn(s)
	for pass := 2; pass <= 2; pass++ {
		s.Resource.Status.Topology.Streaks = verdict.Streaks
		verdict = decideReadersOn(s)
	}
	if len(verdict.Removed) != 0 || verdict.Streaks.ReaderMissing["db-2"] != 2 {
		t.Fatalf("two passes must not remove yet: %+v", verdict)
	}

	// The reader reappears: the counter resets.
	s.Resource.Status.Topology.Streaks = verdict.Streaks
	back := readerSnapshot(nil)
	back.Resource.Status.Topology.Streaks = verdict.Streaks
	returned := decideReadersOn(back)
	if returned.Streaks.ReaderMissing["db-2"] != 0 {
		t.Fatalf("reappearance must reset the counter: %+v", returned.Streaks)
	}

	// Gone again for three consecutive passes: removed.
	s = readerSnapshot(gone)
	verdict = decideReadersOn(s)
	for pass := 2; pass <= 3; pass++ {
		s.Resource.Status.Topology.Streaks = verdict.Streaks
		verdict = decideReadersOn(s)
	}
	if len(verdict.Removed) != 1 || verdict.Removed[0] != "db-2" {
		t.Fatalf("third pass must remove: %+v", verdict)
	}
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-0.abc.example"}) {
		t.Fatalf("hosts = %v", verdict.Target.Desired.BackendHosts)
	}
}

func TestReadersUnreachableListedReaderCountsEvenIfInTopology(t *testing.T) {
	s := readerSnapshot(func(s *observe.Snapshot) {
		// Still in the topology view, but the direct check fails:
		// PgBouncer cannot skip it, so it must count toward removal.
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
	})
	verdict := decideReadersOn(s)
	if verdict.Streaks.ReaderMissing["db-2"] != 1 {
		t.Fatalf("unreachable listed reader must count: %+v", verdict.Streaks)
	}
}

func TestReadersLastRemovalFallsBackToWriter(t *testing.T) {
	s := readerSnapshot(func(s *observe.Snapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example"}
		s.Discovery.Readers = nil
		s.Monitor.Hosts["db-0"] = observe.HostCheck{Reachable: false}
	})
	verdict := decideReadersOn(s)
	for pass := 2; pass <= 3; pass++ {
		s.Resource.Status.Topology.Streaks = verdict.Streaks
		verdict = decideReadersOn(s)
	}
	if len(verdict.Removed) != 1 {
		t.Fatalf("the last reader must still be removable: %+v", verdict)
	}
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1.abc.example"}) {
		t.Fatalf("empty list must fall back to the writer: %v", verdict.Target.Desired.BackendHosts)
	}
}

func writerSnapshot(mutate func(*observe.Snapshot)) observe.Snapshot {
	s := readerSnapshot(nil)
	s.Published.Writer = observe.RolePublished{
		Exists: true,
		Desired: contract.Desired{
			ContractVersion:   1,
			DesiredGeneration: 1,
			Role:              contract.RoleWriter,
			BackendHosts:      []string{"db-1.abc.example"},
			BackendPort:       5432,
			ApplyMode:         contract.ApplyModeReload,
		},
	}
	if mutate != nil {
		mutate(&s)
	}
	return s
}

func decideWriterOn(s observe.Snapshot) WriterVerdict {
	return DecideWriter(s, DecideEvidence(s))
}

func TestWriterChangeFiresOnlyAfterThreshold(t *testing.T) {
	flip := func(s *observe.Snapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	}

	s := writerSnapshot(flip)
	first := decideWriterOn(s)
	if first.Target.Publish || first.Phase != "Detected" || first.ChangeStreak != 1 {
		t.Fatalf("first differing pass = %+v", first)
	}

	s.Resource.Status.Topology.Streaks.WriterChange = first.ChangeStreak
	second := decideWriterOn(s)
	if !second.Target.Publish || second.Phase != "Switching" {
		t.Fatalf("second differing pass must switch: %+v", second)
	}
	desired := second.Target.Desired
	if desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("a writer move must pause-kill-reload-resume: %+v", desired)
	}
	if desired.BackendHosts[0] != "db-2.abc.example" || desired.DrainMillis != 1500 {
		t.Fatalf("switch payload = %+v", desired)
	}
	if second.OldWriter != "db-1" || second.NewWriter != "db-2" {
		t.Fatalf("old/new = %q/%q", second.OldWriter, second.NewWriter)
	}
}

func TestWriterSteadyResetsTheStreak(t *testing.T) {
	s := writerSnapshot(func(s *observe.Snapshot) {
		s.Resource.Status.Topology.Streaks.WriterChange = 1
	})
	verdict := decideWriterOn(s)
	if verdict.ChangeStreak != 0 {
		t.Fatalf("agreeing evidence must reset the streak: %+v", verdict)
	}
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("steady writer republishes a plain reload (deduped by apply): %+v", verdict.Target)
	}
}

func TestWriterConflictHoldsMidChange(t *testing.T) {
	s := writerSnapshot(func(s *observe.Snapshot) {
		s.Resource.Status.Topology.Streaks.WriterChange = 1
		s.RDS.Writer = "db-2" // sql still says db-1: conflict
	})
	verdict := decideWriterOn(s)
	if verdict.Target.Publish || verdict.Phase != "Held" || verdict.ChangeStreak != 1 {
		t.Fatalf("conflict mid-change must hold and freeze the streak: %+v", verdict)
	}
}
