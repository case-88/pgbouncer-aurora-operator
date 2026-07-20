package control

import (
	"reflect"
	"testing"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func TestBlueGreenCoordinatesColdStartUsesVerifiedIP(t *testing.T) {
	s := blueGreenCoordinateFixture()

	decision := Decide(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.ActiveCoordinate != "10.0.1.11" || writer.CoordinatePhase != v1alpha1.BlueGreenCoordinateIPVerified {
		t.Fatalf("verified cold start must select the direct IP: %+v", writer)
	}
	if writer.Candidate != nil || !writer.IdentityVerified || !writer.AddressVerified {
		t.Fatalf("verified cold start must not manufacture a candidate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesRejectReadOnlyWriterCandidate(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	decision := Decide(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.ActiveCoordinate != "10.0.1.11" || writer.Candidate != nil {
		t.Fatalf("a read-only writer observation must not replace or propose a writable coordinate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesPreserveStateOnFastAndWatchPasses(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(100 * time.Millisecond)

	fast := Decide(s)
	if !reflect.DeepEqual(fast.Report.BlueGreen.Coordinates, initial.Report.BlueGreen.Coordinates) {
		t.Fatalf("an unchanged fast observation must preserve the coordinate state: initial=%+v fast=%+v", initial.Report.BlueGreen.Coordinates, fast.Report.BlueGreen.Coordinates)
	}

	s.Resource.Status = fast.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.Discovery = observe.DiscoveryObservation{}
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{}
	s.CanonicalMonitor = observe.MonitorObservation{}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	s.Monitor = observe.MonitorObservation{}

	watch := Decide(s)
	if !reflect.DeepEqual(watch.Report.BlueGreen.Coordinates, fast.Report.BlueGreen.Coordinates) {
		t.Fatalf("a watch-only pass must preserve every durable coordinate fact: fast=%+v watch=%+v", fast.Report.BlueGreen.Coordinates, watch.Report.BlueGreen.Coordinates)
	}
}

func TestBlueGreenCoordinatesSameIPAliasPreservesActiveAndHealth(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := Decide(s)
	before := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetDiscovery.Writer = "renamed-green-writer"
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-writer")
	s.BlueGreenTargetDiscovery.Endpoints["renamed-green-writer"] = "renamed-green-writer.example"
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"renamed-green-writer": {
			Reachable: true, Identity: "renamed-green-writer",
			Address: "10.0.1.11", Port: 5432, AddressVerified: true,
		},
		"green-reader": s.BlueGreenTargetMonitor.Hosts["green-reader"],
	}}
	rebuildCompatibilityMonitor(&s)

	second := Decide(s)
	after := blueGreenCoordinateMember(t, second.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "renamed-green-writer")
	if after.ActiveCoordinate != before.ActiveCoordinate || after.Address != before.Address || after.Candidate != nil {
		t.Fatalf("same-IP alias must retain the committed coordinate without a candidate: before=%+v after=%+v", before, after)
	}
	if !reflect.DeepEqual(after.MemberHealth, before.MemberHealth) || !reflect.DeepEqual(after.AddressHealth, before.AddressHealth) {
		t.Fatalf("same-IP alias must preserve health continuity: before=%+v after=%+v", before, after)
	}
	if _, found := findBlueGreenCoordinateMember(second.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer"); found {
		t.Fatalf("the retired alias must not remain as a duplicate coordinate: %+v", second.Report.BlueGreen.Coordinates)
	}
}

func TestBlueGreenCoordinatesReplacementPersistsCandidateAcrossRestart(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := Decide(s)
	s.Resource.Status = first.Report
	s.Resource.Spec.TopologyPolicy.RecoveryThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	controlSnapshot := blueGreenCoordinateFixture()
	controlSnapshot.Resource.Status = first.Report
	controlSnapshot.Resource.Spec.TopologyPolicy.RecoveryThreshold = 2
	controlSnapshot.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	controlSnapshot.Now = s.Now
	controlDecision := Decide(controlSnapshot)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	firstVote := Decide(s)
	if !reflect.DeepEqual(firstVote.Writer, controlDecision.Writer) || !reflect.DeepEqual(firstVote.Reader, controlDecision.Reader) {
		t.Fatalf("G3 candidate observation changed wire intent: control writer=%+v reader=%+v candidate writer=%+v reader=%+v", controlDecision.Writer, controlDecision.Reader, firstVote.Writer, firstVote.Reader)
	}
	member := blueGreenCoordinateMember(t, firstVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.ActiveCoordinate != "10.0.1.11" || member.Candidate == nil || member.Candidate.Address != "10.0.1.21" {
		t.Fatalf("an existing active coordinate must hold while replacement is a candidate: %+v", member)
	}
	if member.Candidate.Gate.SuccessStreak != 1 {
		t.Fatalf("first replacement vote must persist one success: %+v", member.Candidate.Gate)
	}
	firstSeen := member.Candidate.FirstObservedAt

	// Recreate the Snapshot from status as an operator restart would. The second
	// vote must continue the same gate rather than use the cold-start shortcut.
	restarted := blueGreenCoordinateFixture()
	restarted.Resource.Status = firstVote.Report
	restarted.Resource.Spec.TopologyPolicy.RecoveryThreshold = 2
	restarted.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	restarted.Now = s.Now.Add(6 * time.Second)
	setTargetCoordinateCheck(&restarted, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	secondVote := Decide(restarted)
	member = blueGreenCoordinateMember(t, secondVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.ActiveCoordinate != "10.0.1.11" || member.Candidate == nil {
		t.Fatalf("a ready candidate must remain distinct until the role reducer commits it: %+v", member)
	}
	if member.Candidate.Gate.SuccessStreak != 2 || !member.Candidate.FirstObservedAt.Equal(&firstSeen) {
		t.Fatalf("restart must continue the durable candidate gate: first=%+v second=%+v", firstSeen, member.Candidate)
	}
}

func TestBlueGreenCoordinatesScopeSameLabelByLane(t *testing.T) {
	s := blueGreenCoordinateFixture()
	s.BlueGreenTargetDiscovery.Writer = "db-1"
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-writer")
	s.BlueGreenTargetDiscovery.Endpoints["db-1"] = "db-1-green.example"
	delete(s.BlueGreenTargetMonitor.Hosts, "green-writer")
	s.BlueGreenTargetMonitor.Hosts["db-1"] = observe.HostCheck{
		Reachable: true, Identity: "db-1",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	decision := Decide(s)
	source := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneSource, "db-1")
	target := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "db-1")
	if source.Address != "10.0.0.11" || target.Address != "10.0.1.11" {
		t.Fatalf("same label must retain independent lane identities: source=%+v target=%+v", source, target)
	}
	if source.ActiveCoordinate == target.ActiveCoordinate {
		t.Fatalf("source and target lane must not share active coordinates: source=%+v target=%+v", source, target)
	}
}

func TestBlueGreenCoordinatesAlternatingReplacementResetsCandidate(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := Decide(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := Decide(s)
	firstCandidate := blueGreenCoordinateMember(t, firstVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer").Candidate

	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.22", Port: 5432, AddressVerified: true,
	})
	secondVote := Decide(s)
	secondCandidate := blueGreenCoordinateMember(t, secondVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer").Candidate
	if firstCandidate == nil || secondCandidate == nil || secondCandidate.Address != "10.0.1.22" {
		t.Fatalf("the latest verified coordinate must replace the stale candidate: first=%+v second=%+v", firstCandidate, secondCandidate)
	}
	if secondCandidate.Gate.SuccessStreak != 1 || !secondCandidate.FirstObservedAt.After(firstCandidate.FirstObservedAt.Time) {
		t.Fatalf("an alternating IP must restart candidate continuity: first=%+v second=%+v", firstCandidate, secondCandidate)
	}
}

func TestBlueGreenCoordinatesIPReuseDoesNotInheritAnotherMemberHealth(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := Decide(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetDiscovery.Readers = append(s.BlueGreenTargetDiscovery.Readers, "green-reused")
	s.BlueGreenTargetDiscovery.Endpoints["green-reused"] = "green-reused.example"
	s.BlueGreenTargetMonitor.Hosts["green-reused"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reused",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	decision := Decide(s)
	reused := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reused")
	if reused.ActiveCoordinate != "" || reused.Candidate == nil || reused.Candidate.Address != "10.0.1.11" {
		t.Fatalf("an IP already owned by a live label must not use the cold-start shortcut: %+v", reused)
	}
	owner := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if reflect.DeepEqual(reused.MemberHealth, owner.MemberHealth) && reused.MemberHealth.Phase == v1alpha1.HealthHealthy {
		t.Fatalf("a reused IP must not inherit another label's health: owner=%+v reused=%+v", owner.MemberHealth, reused.MemberHealth)
	}
}

func TestBlueGreenCoordinatesKeepMemberHealthSeparateFromActiveAddress(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := Decide(s)
	s.Resource.Status = first.Report
	s.Resource.Spec.TopologyPolicy.FailureThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-reader", observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
		Address: "10.0.1.20", Port: 5432, AddressVerified: true,
	})
	failedActive := Decide(s)

	s.Resource.Status = failedActive.Report
	s.Now = s.Now.Add(2 * time.Second)
	failedActive = Decide(s)
	reader := blueGreenCoordinateMember(t, failedActive.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if reader.MemberHealth.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("a DNS/new-IP reachable member must remain healthy: %+v", reader.MemberHealth)
	}
	if reader.AddressHealth.Phase != v1alpha1.HealthUnhealthy || reader.ActiveCoordinate != "green-reader.example" || reader.CoordinatePhase != v1alpha1.BlueGreenCoordinateDNSFallback {
		t.Fatalf("only the old active IP must demote to DNS after its floor: %+v", reader)
	}
}

func TestBlueGreenCoordinatesAdvanceCandidateWhileActiveRemainsHealthy(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Resource.Spec.TopologyPolicy.RecoveryThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := Decide(s)

	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(6 * time.Second)
	active := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	candidate := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-writer", active, candidate)

	secondVote := Decide(s)
	member := blueGreenCoordinateMember(t, secondVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.ActiveCoordinate != "10.0.1.11" || member.AddressHealth.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("candidate verification must not demote the healthy active coordinate: %+v", member)
	}
	if member.Candidate == nil || member.Candidate.Gate.SuccessStreak != 2 || !blueGreenCoordinateCandidateReady(s, member.Candidate) {
		t.Fatalf("the independently verified candidate must finish its durable gate: %+v", member.Candidate)
	}
}

func TestBlueGreenCoordinatesDNSReturnToActiveBreaksCandidateContinuity(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := Decide(s)

	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(time.Second)
	active := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	candidate := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-writer", active, candidate)
	memberObservation := s.BlueGreenCoordinateMonitor.Hosts["green-writer"]
	memberObservation.DNS = observe.BlueGreenCoordinateProbeObservation{
		Checked: true,
		Dialed:  "green-writer.example",
		Check: observe.HostCheck{
			Reachable: true, Identity: "green-writer", Address: "10.0.1.11", Port: 5432,
		},
	}
	memberObservation.Discovered = observe.BlueGreenCoordinateProbeObservation{
		Checked: true, Dialed: "10.0.1.11", Check: active,
	}
	s.BlueGreenCoordinateMonitor.Hosts["green-writer"] = memberObservation

	decision := Decide(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.Candidate == nil || writer.Candidate.Gate.SuccessStreak != 0 || writer.Candidate.Gate.FailureStreak != 1 {
		t.Fatalf("DNS returning to the active IP must break candidate success continuity: %+v", writer.Candidate)
	}
	if writer.ActiveCoordinate != "10.0.1.11" {
		t.Fatalf("candidate continuity loss must not change the active coordinate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesRejectDiscoveredIPWithoutDNSBinding(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(time.Second)
	active := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = active
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{
		Ran: true,
		Hosts: map[string]observe.BlueGreenMemberCoordinateObservation{
			"green-writer": {
				Active: observe.BlueGreenCoordinateProbeObservation{
					Checked: true, Dialed: "10.0.1.11", Check: active,
				},
				Discovered: observe.BlueGreenCoordinateProbeObservation{
					Checked: true,
					Dialed:  "10.0.1.21",
					Check: observe.HostCheck{
						Reachable: true, Identity: "green-writer",
						Address: "10.0.1.21", Port: 5432, AddressVerified: true,
					},
				},
			},
		},
	}
	rebuildCompatibilityMonitor(&s)

	decision := Decide(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.Candidate != nil || writer.ActiveCoordinate != "10.0.1.11" {
		t.Fatalf("an unbound direct result must not create a replacement candidate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesDropFailedCandidateWithoutTouchingActive(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := Decide(s)
	s.Resource.Status = initial.Report
	s.Resource.Spec.TopologyPolicy.FailureThreshold = 2
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := Decide(s)

	active := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	failedCandidate := observe.HostCheck{Err: "candidate unreachable"}
	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(time.Second)
	setTargetDualCoordinateChecks(&s, "green-writer", active, failedCandidate)
	firstFailure := Decide(s)
	member := blueGreenCoordinateMember(t, firstFailure.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.Candidate == nil || member.Candidate.Gate.FailureStreak != 1 {
		t.Fatalf("a transient candidate failure must be retained behind its floor: %+v", member.Candidate)
	}

	s.Resource.Status = firstFailure.Report
	s.Now = s.Now.Add(6 * time.Second)
	secondFailure := Decide(s)
	member = blueGreenCoordinateMember(t, secondFailure.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.Candidate != nil {
		t.Fatalf("a candidate that crossed failure count and duration must be discarded: %+v", member.Candidate)
	}
	if member.ActiveCoordinate != "10.0.1.11" || member.AddressHealth.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("candidate failure must not perturb the healthy active coordinate: %+v", member)
	}
}

func blueGreenCoordinateFixture() observe.Snapshot {
	s := blueGreenStartSnapshotFixture()
	s.Resource.Status.BlueGreen.DeploymentIdentifier = "bgd-snapshot-1"
	writer := s.BlueGreenTargetMonitor.Hosts["green-writer"]
	writer.ReadOnly = false
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = writer
	rebuildCompatibilityMonitor(&s)
	return s
}

func setTargetCoordinateCheck(s *observe.Snapshot, name string, check observe.HostCheck) {
	s.BlueGreenTargetMonitor.Ran = true
	if s.BlueGreenTargetMonitor.Hosts == nil {
		s.BlueGreenTargetMonitor.Hosts = map[string]observe.HostCheck{}
	}
	s.BlueGreenTargetMonitor.Hosts[name] = check
	rebuildCompatibilityMonitor(s)
}

func rebuildCompatibilityMonitor(s *observe.Snapshot) {
	s.Monitor = observe.MonitorObservation{Ran: s.CanonicalMonitor.Ran || s.BlueGreenTargetMonitor.Ran, Hosts: map[string]observe.HostCheck{}}
	for name, check := range s.CanonicalMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
	for name, check := range s.BlueGreenTargetMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
}

func setTargetDualCoordinateChecks(s *observe.Snapshot, name string, active, candidate observe.HostCheck) {
	s.BlueGreenTargetMonitor.Ran = true
	if s.BlueGreenTargetMonitor.Hosts == nil {
		s.BlueGreenTargetMonitor.Hosts = map[string]observe.HostCheck{}
	}
	s.BlueGreenTargetMonitor.Hosts[name] = active
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{
		Ran: true,
		Hosts: map[string]observe.BlueGreenMemberCoordinateObservation{
			name: {
				Active: observe.BlueGreenCoordinateProbeObservation{
					Checked: true, Dialed: active.Address, Check: active,
				},
				Candidate: observe.BlueGreenCoordinateProbeObservation{
					Checked: true, Dialed: "10.0.1.21", Check: candidate,
				},
			},
		},
	}
	rebuildCompatibilityMonitor(s)
}

func blueGreenCoordinateMember(t *testing.T, coordinates *v1alpha1.BlueGreenCoordinateSetStatus, lane v1alpha1.BlueGreenLane, label string) v1alpha1.BlueGreenMemberCoordinateStatus {
	t.Helper()
	member, found := findBlueGreenCoordinateMember(coordinates, lane, label)
	if !found {
		t.Fatalf("coordinate %s/%s missing from %+v", lane, label, coordinates)
	}
	return member
}

func findBlueGreenCoordinateMember(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, lane v1alpha1.BlueGreenLane, label string) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	for _, member := range coordinates.Members {
		if member.Lane == lane && member.ObservedLabel == label {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}
