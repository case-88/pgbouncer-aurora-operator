// Table-driven pure tests for every scenario state machine and the
// priority merge. Each known defect gets its reproduction here first.
package control

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// scenarioSnapshot keeps pre-coordinator monitor inputs inside tests. The
// production Snapshot exposes only coordinator edges, levels, and typed facts.
type scenarioSnapshot struct {
	Now                          time.Time
	Resource                     *v1alpha1.PgBouncerAurora
	DiscoveryInterval            time.Duration
	MonitorInterval              time.Duration
	BlueGreenSwitchTimeout       time.Duration
	BlueGreenSwitchResumeTimeout time.Duration
	UpgradeTrigger               observe.UpgradeTrigger
	Trigger                      observe.ObservationTrigger
	Manager                      observe.ManagerSelfObservation
	DirectEdges                  []observe.DirectSample
	DirectLevels                 observe.DirectLevelView
	ObservationToken             observe.ObservationToken
	MetadataFunc                 *observe.MetadataFuncCheck
	Discovery                    observe.DiscoveryObservation
	BlueGreenTargetDiscovery     observe.DiscoveryObservation
	RDS                          observe.RDSObservation
	ReaderAdmissionDue           bool
	Workloads                    observe.WorkloadObservation
	Published                    observe.PublishedObservation

	SourceMonitor              observe.MonitorObservation
	BlueGreenTargetMonitor     observe.MonitorObservation
	BlueGreenCoordinateMonitor observe.BlueGreenCoordinateMonitorObservation
	Monitor                    observe.MonitorObservation
}

func (s scenarioSnapshot) production() observe.Snapshot {
	return observe.Snapshot{
		Now:                          s.Now,
		Resource:                     s.Resource,
		DiscoveryInterval:            s.DiscoveryInterval,
		MonitorInterval:              s.MonitorInterval,
		BlueGreenSwitchTimeout:       s.BlueGreenSwitchTimeout,
		BlueGreenSwitchResumeTimeout: s.BlueGreenSwitchResumeTimeout,
		UpgradeTrigger:               s.UpgradeTrigger,
		Trigger:                      s.Trigger,
		Manager:                      s.Manager,
		DirectEdges:                  s.DirectEdges,
		DirectLevels:                 s.DirectLevels,
		ObservationToken:             s.ObservationToken,
		MetadataFunc:                 s.MetadataFunc,
		Discovery:                    s.Discovery,
		BlueGreenTargetDiscovery:     s.BlueGreenTargetDiscovery,
		RDS:                          s.RDS,
		ReaderAdmissionDue:           s.ReaderAdmissionDue,
		Workloads:                    s.Workloads,
		Published:                    s.Published,
	}
}

// syncLegacyObservation projects pre-coordinator fixtures through the same
// semantic lane/slot model consumed by production control. It is test-only:
// production has no fallback to the removed joined monitor view.
func syncLegacyObservation(s *scenarioSnapshot) {
	legacyRan := s.Monitor.Ran || s.SourceMonitor.Ran || s.BlueGreenTargetMonitor.Ran || s.BlueGreenCoordinateMonitor.Ran
	if !legacyRan {
		if s.DirectLevels.Samples == nil {
			s.DirectLevels.Samples = map[observe.DirectSubscriptionKey]observe.DirectSample{}
		}
		return
	}

	const revision uint64 = 1
	s.DirectEdges = nil
	s.DirectLevels = observe.DirectLevelView{
		Revision: revision,
		Samples:  map[observe.DirectSubscriptionKey]observe.DirectSample{},
	}
	sequence := uint64(0)
	add := func(lane, member, coordinate, endpoint string, port int32, check observe.HostCheck) {
		sequence++
		key := observe.DirectSubscriptionKey{Lane: lane, Member: member, Coordinate: coordinate}
		expectedIdentity := member
		if strings.HasPrefix(member, "cluster:") {
			expectedIdentity = ""
		}
		sample := observe.DirectSample{
			Key: key, Endpoint: endpoint, Port: port, ExpectedIdentity: expectedIdentity,
			Sequence: sequence, Revision: revision,
			StartedAt: s.Now, ObservedAt: s.Now, Check: check,
		}
		s.DirectEdges = append(s.DirectEdges, sample)
		s.DirectLevels.Samples[key] = sample
	}
	sortedKeys := func(values map[string]bool) []string {
		keys := make([]string, 0, len(values))
		for key := range values {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		return keys
	}

	sourceNames := map[string]bool{}
	for name := range s.SourceMonitor.Hosts {
		sourceNames[name] = true
	}
	if s.Discovery.Writer != "" {
		sourceNames[s.Discovery.Writer] = true
	}
	for _, name := range s.Discovery.Readers {
		sourceNames[name] = true
	}
	if s.Resource != nil {
		if s.Resource.Status.Topology.Writer != "" {
			sourceNames[s.Resource.Status.Topology.Writer] = true
		}
		for _, name := range s.Resource.Status.Topology.Readers {
			sourceNames[name] = true
		}
		for name := range s.Resource.Status.Topology.PendingReaders {
			sourceNames[name] = true
		}
		if s.Resource.Status.Failover.OldWriter != "" {
			sourceNames[s.Resource.Status.Failover.OldWriter] = true
		}
		if s.Resource.Status.Failover.NewWriter != "" {
			sourceNames[s.Resource.Status.Failover.NewWriter] = true
		}
	}
	if s.SourceMonitor.Ran || s.Monitor.Ran {
		for _, name := range sortedKeys(sourceNames) {
			check, ok := s.Monitor.Hosts[name]
			if source, found := s.SourceMonitor.Hosts[name]; found {
				check, ok = source, true
			}
			if !ok {
				continue
			}
			endpoint := s.Discovery.Endpoints[name]
			check = completeFixtureHostCheck(name, endpoint, s.Discovery.Port, check)
			add(observe.DirectLaneSource, name, "instance", endpoint, check.Port, check)
		}
	}

	targetNames := map[string]bool{}
	for name := range s.BlueGreenTargetMonitor.Hosts {
		targetNames[name] = true
	}
	for name := range s.BlueGreenCoordinateMonitor.Hosts {
		targetNames[name] = true
	}
	if s.BlueGreenTargetDiscovery.Writer != "" {
		targetNames[s.BlueGreenTargetDiscovery.Writer] = true
	}
	for _, name := range s.BlueGreenTargetDiscovery.Readers {
		targetNames[name] = true
	}
	for name := range s.BlueGreenTargetDiscovery.Endpoints {
		targetNames[name] = true
	}
	if s.BlueGreenTargetMonitor.Ran || s.BlueGreenCoordinateMonitor.Ran {
		for _, name := range sortedKeys(targetNames) {
			coordinates := s.BlueGreenCoordinateMonitor.Hosts[name]
			addedActive := false
			knownEndpoints := map[string]bool{}
			for _, coordinate := range []struct {
				name  string
				probe observe.BlueGreenCoordinateProbeObservation
			}{
				{name: "active", probe: coordinates.Active},
				{name: "candidate", probe: coordinates.Candidate},
				{name: "dns", probe: coordinates.DNS},
				{name: "discovered", probe: coordinates.Discovered},
			} {
				if !coordinate.probe.Checked {
					continue
				}
				if coordinate.name == "discovered" && knownEndpoints[coordinate.probe.Dialed] {
					continue
				}
				check := coordinate.probe.Check
				check = completeFixtureHostCheck(name, coordinate.probe.Dialed, s.BlueGreenTargetDiscovery.Port, check)
				add(observe.DirectLaneTarget, name, coordinate.name, coordinate.probe.Dialed, check.Port, check)
				knownEndpoints[coordinate.probe.Dialed] = true
				addedActive = addedActive || coordinate.name == "active"
			}
			if addedActive {
				continue
			}
			check, ok := s.BlueGreenTargetMonitor.Hosts[name]
			if !ok {
				continue
			}
			endpoint := s.BlueGreenTargetDiscovery.Endpoints[name]
			check = completeFixtureHostCheck(name, endpoint, s.BlueGreenTargetDiscovery.Port, check)
			add(observe.DirectLaneTarget, name, "active", endpoint, check.Port, check)
		}
	}

	if s.Monitor.Ran {
		for _, handoff := range []struct {
			member     string
			coordinate string
		}{
			{member: clusterWriterProbeName, coordinate: "cluster"},
			{member: clusterReaderProbeName, coordinate: "cluster-ro"},
		} {
			if check, ok := s.Monitor.Hosts[handoff.member]; ok {
				add(observe.DirectLaneHandoff, handoff.member, handoff.coordinate, check.Address, check.Port, check)
			}
		}
	}

}

func productionSnapshot(s scenarioSnapshot) observe.Snapshot {
	syncLegacyObservation(&s)
	return s.production()
}

func decideSnapshot(s scenarioSnapshot) Decision {
	return Decide(productionSnapshot(s))
}

func decideEvidenceSnapshot(s scenarioSnapshot) EvidenceVerdict {
	return DecideEvidence(productionSnapshot(s))
}

func decideHealthSnapshot(s scenarioSnapshot) HealthVerdict {
	return DecideHealth(productionSnapshot(s))
}

func decideBlueGreenSnapshot(s scenarioSnapshot, evidence EvidenceVerdict, health HealthVerdict) BlueGreenVerdict {
	return DecideBlueGreen(productionSnapshot(s), evidence, health)
}

func reportBlueGreenSnapshot(s scenarioSnapshot, verdict BlueGreenVerdict) v1alpha1.BlueGreenStatus {
	return reportBlueGreen(productionSnapshot(s), verdict)
}

func reportMetadataFuncSnapshot(s scenarioSnapshot) *v1alpha1.BlueGreenMetadataFuncStatus {
	return reportMetadataFunc(productionSnapshot(s))
}

func snapshotWith(mutate func(*scenarioSnapshot)) scenarioSnapshot {
	s := scenarioSnapshot{
		Now: time.Unix(1752300000, 0),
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
	setMonitorLanesFromMerged(&s)
	return s
}

func TestDecideEvidence(t *testing.T) {
	cases := []struct {
		name           string
		mutate         func(*scenarioSnapshot)
		wantConfidence string
		wantWriter     string
		wantConflict   bool
	}{
		{
			name:           "sql rds and monitor agree",
			mutate:         nil,
			wantConfidence: ConfidenceConfirmed,
			wantWriter:     "db-1",
		},
		{
			name: "sql alone without monitor support is probable",
			mutate: func(s *scenarioSnapshot) {
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceProbable,
			wantWriter:     "db-1",
		},
		{
			name: "sql plus writable monitor check confirms without rds",
			mutate: func(s *scenarioSnapshot) {
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeBusy}
			},
			wantConfidence: ConfidenceConfirmed,
			wantWriter:     "db-1",
		},
		{
			name: "rds abstains when sql failed without direct proof",
			mutate: func(s *scenarioSnapshot) {
				s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "connect timeout"}
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceUnknown,
			wantWriter:     "",
		},
		{
			name: "rds and writable monitor cannot replace missing sql truth",
			mutate: func(s *scenarioSnapshot) {
				s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "connect timeout"}
				s.RDS.Writer = "db-2"
				s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
					"db-2": {Reachable: true},
				}}
			},
			wantConfidence: ConfidenceUnknown,
			wantWriter:     "",
		},
		{
			name: "stale rds disagreement does not override sql",
			mutate: func(s *scenarioSnapshot) {
				s.RDS.Writer = "db-2"
			},
			wantConfidence: ConfidenceConfirmed,
			wantWriter:     "db-1",
			wantConflict:   true,
		},
		{
			name: "sql remains probable when stale rds disagrees and monitor abstains",
			mutate: func(s *scenarioSnapshot) {
				s.RDS.Writer = "db-2"
				s.Monitor = observe.MonitorObservation{}
			},
			wantConfidence: ConfidenceProbable,
			wantWriter:     "db-1",
			wantConflict:   true,
		},
		{
			name: "monitor vetoes a read-only claimed writer",
			mutate: func(s *scenarioSnapshot) {
				s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
			},
			wantConfidence: ConfidenceConflict,
			wantWriter:     "",
			wantConflict:   true,
		},
		{
			name: "monitor vetoes a claimed writer in recovery",
			mutate: func(s *scenarioSnapshot) {
				s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, InRecovery: true}
			},
			wantConfidence: ConfidenceConflict,
			wantWriter:     "",
			wantConflict:   true,
		},
		{
			name: "nothing answered is unknown",
			mutate: func(s *scenarioSnapshot) {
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
			got := decideEvidenceSnapshot(snapshotWith(tc.mutate))
			if got.Confidence != tc.wantConfidence {
				t.Fatalf("confidence = %s (%+v), want %s", got.Confidence, got, tc.wantConfidence)
			}
			if got.Writer != tc.wantWriter {
				t.Fatalf("writer = %q, want %q", got.Writer, tc.wantWriter)
			}
			if (len(got.Conflicts) > 0) != tc.wantConflict {
				t.Fatalf("conflicts = %v, wantConflict=%t", got.Conflicts, tc.wantConflict)
			}
			if got.Confidence == ConfidenceConflict && len(got.Conflicts) == 0 {
				t.Fatalf("a conflict verdict must name its conflicts")
			}
		})
	}
}

func TestDecideEvidenceReadersExcludeWriterAndKeepUnreachable(t *testing.T) {
	got := decideEvidenceSnapshot(snapshotWith(func(s *scenarioSnapshot) {
		// db-2 is unreachable this pass: it stays in the evidence view;
		// removal timing belongs to the reader scenario's thresholds.
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
	}))
	sort.Strings(got.Readers)
	if !reflect.DeepEqual(got.Readers, []string{"db-0", "db-2"}) {
		t.Fatalf("readers = %v", got.Readers)
	}
}

func upgradeDesired(role string, hosts ...string) contract.Desired {
	return contract.Desired{
		ContractVersion:   contract.Version,
		DesiredGeneration: 7,
		Role:              role,
		BackendHosts:      append([]string(nil), hosts...),
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
	}
}

func upgradeReadyRole(image string, desired contract.Desired) observe.RoleWorkload {
	return roleWorkloadForGenerations(image, desired, desired.DesiredGeneration)
}

func roleWorkloadForGenerations(image string, desired contract.Desired, generations ...int64) observe.RoleWorkload {
	pods := make([]observe.PodFact, len(generations))
	for i, generation := range generations {
		ack := contract.NewAck()
		ack.AppliedContractVersion = desired.ContractVersion
		ack.AppliedGeneration = generation
		ack.CurrentBackendHosts = append([]string(nil), desired.BackendHosts...)
		ack.State = contract.AckStateReady
		if desired.ApplyMode == contract.ApplyModeHold {
			ack.State = contract.AckStateHolding
		}
		pods[i] = observe.PodFact{
			Name:   fmt.Sprintf("pod-%d", i),
			Ready:  true,
			HasAck: true,
			Ack:    ack,
		}
	}
	replicas := int32(len(generations))
	return observe.RoleWorkload{
		DeploymentExists:     true,
		DesiredReplicas:      replicas,
		ReadyReplicas:        replicas,
		UpdatedReplicas:      replicas,
		AvailableReplicas:    replicas,
		DeploymentGeneration: 1,
		ObservedGeneration:   1,
		AgentInitImage:       image,
		AgentSidecarImage:    image,
		Pods:                 pods,
	}
}

func readyManagerSelf() observe.ManagerSelfObservation {
	return observe.ManagerSelfObservation{
		Observed:       true,
		Ready:          true,
		LatestRevision: true,
		Image:          "agent:operator",
	}
}

func upgradeSnapshot(policy v1alpha1.AgentUpgradePolicy, trigger observe.UpgradeTriggerKind) scenarioSnapshot {
	writer := upgradeDesired(contract.RoleWriter, "db-1.example")
	reader := upgradeDesired(contract.RoleReader, "db-0.example")
	return scenarioSnapshot{
		Now: time.Unix(1752300000, 0),
		Resource: &v1alpha1.PgBouncerAurora{
			Spec: v1alpha1.PgBouncerAuroraSpec{
				Agent: v1alpha1.AgentSpec{Image: "agent:new", UpgradePolicy: policy},
			},
		},
		UpgradeTrigger: observe.UpgradeTrigger{Kind: trigger},
		Manager:        readyManagerSelf(),
		Published: observe.PublishedObservation{
			Writer: observe.RolePublished{Exists: true, Desired: writer},
			Reader: observe.RolePublished{Exists: true, Desired: reader},
		},
		Workloads: observe.WorkloadObservation{
			Writer: upgradeReadyRole("agent:old", writer),
			Reader: upgradeReadyRole("agent:old", reader),
		},
	}
}

func TestAgentUpgradeNeverStartsFromOrdinaryReconcile(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})

	if got.Started || got.Current != "" || got.Phase != v1alpha1.AgentUpgradePhaseNone {
		t.Fatalf("ordinary reconcile started an upgrade: %#v", got)
	}
	if got.Workloads.Reader.AgentSidecarImage != "agent:old" || got.Workloads.Writer.AgentSidecarImage != "agent:old" {
		t.Fatalf("ordinary reconcile changed agent images: %#v", got.Workloads)
	}
	if got.Workloads.Reader.SetAgentImages || got.Workloads.Writer.SetAgentImages {
		t.Fatalf("ordinary reconcile received agent image write authority: %#v", got.Workloads)
	}
}

func TestAgentUpgradeStartsOnlyFromStartupOrCron(t *testing.T) {
	for _, trigger := range []observe.UpgradeTriggerKind{observe.UpgradeTriggerStartup, observe.UpgradeTriggerCron} {
		t.Run(string(trigger), func(t *testing.T) {
			s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, trigger)
			got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
			if !got.Started || got.Current != contract.RoleReader || got.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
				t.Fatalf("trigger %q must start the reader stage: %#v", trigger, got)
			}
			if got.Workloads.Reader.AgentInitImage != "agent:new" || got.Workloads.Writer.AgentInitImage != "agent:old" {
				t.Fatalf("Smart must change only reader first: %#v", got.Workloads)
			}
			if !got.Workloads.Reader.SetAgentImages || got.Workloads.Writer.SetAgentImages {
				t.Fatalf("Smart reader stage has wrong image write authority: %#v", got.Workloads)
			}
		})
	}
}

func TestAgentUpgradeDoesNotStartFromIncompleteWorkloadObservation(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerStartup)
	s.Workloads.Err = "list deployments and pods"

	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if got.Started || got.Current != "" || got.Phase != v1alpha1.AgentUpgradePhaseNone {
		t.Fatalf("incomplete workload observation started a campaign: %#v", got)
	}
	if got.Workloads.Reader.AgentSidecarImage != "agent:old" || got.Workloads.Writer.AgentSidecarImage != "agent:old" {
		t.Fatalf("incomplete workload observation changed agent images: %#v", got.Workloads)
	}
}

func TestAgentUpgradeStartupCheckDoesNotStartCampaign(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerStartupCheck)
	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})

	if got.Started || got.Current != "" || got.Phase != v1alpha1.AgentUpgradePhaseNone {
		t.Fatalf("startup check started an upgrade: %#v", got)
	}
	if got.Workloads.Reader.AgentSidecarImage != "agent:old" || got.Workloads.Writer.AgentSidecarImage != "agent:old" {
		t.Fatalf("startup check changed agent images: %#v", got.Workloads)
	}
}

func TestAgentUpgradeUsesActualManagerImageWhenSpecImageIsEmpty(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerStartup)
	s.Resource.Spec.Agent.Image = ""
	s.Manager.Image = "agent:manager-current"

	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if !got.Started || got.TargetImage != "agent:manager-current" || got.Current != contract.RoleReader {
		t.Fatalf("implicit target must be the ready manager Pod image: %#v", got)
	}
	if got.Workloads.Reader.AgentInitImage != "agent:manager-current" ||
		got.Workloads.Writer.AgentInitImage != "agent:old" {
		t.Fatalf("Smart must start only the reader with the manager image: %#v", got.Workloads)
	}
}

func TestAgentUpgradeRequiresReadyLatestManagerForNewCampaign(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*observe.ManagerSelfObservation)
	}{
		{"not-ready", func(manager *observe.ManagerSelfObservation) { manager.Ready = false }},
		{"old-revision", func(manager *observe.ManagerSelfObservation) { manager.LatestRevision = false }},
		{"observation-error", func(manager *observe.ManagerSelfObservation) { manager.Err = "read manager pod" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := upgradeSnapshot(v1alpha1.AgentUpgradeRollout, observe.UpgradeTriggerStartup)
			tc.mutate(&s.Manager)

			got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
			if got.Started || got.BlockedReason == "" {
				t.Fatalf("unsafe manager must reject a new campaign: %#v", got)
			}
			if got.Workloads.Reader.AgentInitImage != "agent:old" || got.Workloads.Writer.AgentInitImage != "agent:old" {
				t.Fatalf("unsafe manager must not change existing images: %#v", got.Workloads)
			}
		})
	}
}

func TestAgentUpgradeSmartContinuesAfterReaderConverges(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
		TargetImage: "agent:new",
		Current:     contract.RoleReader,
	}
	s.Workloads.Reader.AgentInitImage = "agent:new"
	s.Workloads.Reader.AgentSidecarImage = "agent:new"

	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if got.Started || got.Current != contract.RoleWriter || got.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
		t.Fatalf("reader convergence must continue at writer without a new trigger: %#v", got)
	}
	if got.Workloads.Reader.AgentSidecarImage != "agent:new" || got.Workloads.Writer.AgentSidecarImage != "agent:new" {
		t.Fatalf("writer continuation selected the wrong images: %#v", got.Workloads)
	}
	if got.Workloads.Reader.SetAgentImages || !got.Workloads.Writer.SetAgentImages {
		t.Fatalf("Smart writer stage has wrong image write authority: %#v", got.Workloads)
	}
}

func TestAgentUpgradeDefersImageStageDuringTopologyTransition(t *testing.T) {
	t.Run("new campaign is recorded without starting a rollout", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerStartup)
		got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{TopologyTransitionInProgress: true})

		if !got.Started || got.Current != contract.RoleReader || got.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
			t.Fatalf("authorized campaign must remain durable while deferred: %#v", got)
		}
		if got.BlockedReason == "" || got.Workloads.Reader.AgentSidecarImage != "agent:old" ||
			got.Workloads.Writer.AgentSidecarImage != "agent:old" {
			t.Fatalf("topology transition must defer the first image change: %#v", got)
		}
	})

	t.Run("converged reader does not advance to writer", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
		s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
			Policy:      v1alpha1.AgentUpgradeSmart,
			Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
			TargetImage: "agent:new",
			Current:     contract.RoleReader,
		}
		s.Workloads.Reader.AgentInitImage = "agent:new"
		s.Workloads.Reader.AgentSidecarImage = "agent:new"

		got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{TopologyTransitionInProgress: true})
		if got.Current != contract.RoleReader || got.Workloads.Writer.AgentSidecarImage != "agent:old" {
			t.Fatalf("topology transition advanced Smart to writer: %#v", got)
		}
		if got.BlockedReason == "" {
			t.Fatalf("deferred Smart stage must explain why it is waiting: %#v", got)
		}
	})
}

func TestFailoverContinuesWhileSmartNextStageIsDeferred(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Spec.Agent = v1alpha1.AgentSpec{Image: "agent:new", UpgradePolicy: v1alpha1.AgentUpgradeSmart}
		s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
			Policy:      v1alpha1.AgentUpgradeSmart,
			Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
			TargetImage: "agent:new",
			Current:     contract.RoleReader,
		}
		s.Manager = readyManagerSelf()
		s.Workloads.Writer = upgradeReadyRole("agent:old", s.Published.Writer.Desired)
		s.Workloads.Reader = upgradeReadyRole("agent:new", s.Published.Reader.Desired)
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	got := decideSnapshot(s)
	if !got.Topology.InProgress || got.Topology.Scenario != v1alpha1.TransitionFailover {
		t.Fatalf("failover must be the first-class topology transition: %#v", got.Topology)
	}
	if !got.Writer.Publish || got.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		got.Report.Failover.Phase != v1alpha1.FailoverSwitching || got.Report.Failover.NewWriter != "db-2" {
		t.Fatalf("agent upgrade must not delay the failover switch: writer=%#v failover=%#v", got.Writer, got.Report.Failover)
	}
	if got.Upgrade.Current != contract.RoleReader || got.Workloads.Writer.AgentSidecarImage != "agent:old" {
		t.Fatalf("Smart advanced to writer during failover: upgrade=%#v workloads=%#v", got.Upgrade, got.Workloads)
	}
}

func TestRoleWorkloadConvergedRequiresExactReadyPodSet(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	published := s.Published.Writer
	base := s.Workloads.Writer
	if !roleWorkloadConverged(published, base) {
		t.Fatal("exact ready workload must converge")
	}

	tests := []struct {
		name   string
		mutate func(*observe.RoleWorkload)
	}{
		{name: "zero pods", mutate: func(workload *observe.RoleWorkload) {
			workload.Pods = nil
		}},
		{name: "surge pod", mutate: func(workload *observe.RoleWorkload) {
			workload.Pods = append(workload.Pods, workload.Pods[0])
			workload.Pods[1].Name = "surge"
			workload.UpdatedReplicas = 2
			workload.ReadyReplicas = 2
			workload.AvailableReplicas = 2
		}},
		{name: "not ready", mutate: func(workload *observe.RoleWorkload) {
			workload.Pods[0].Ready = false
		}},
		{name: "stale ack", mutate: func(workload *observe.RoleWorkload) {
			workload.Pods[0].Ack.AppliedGeneration--
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			workload := base
			workload.Pods = append([]observe.PodFact(nil), base.Pods...)
			tt.mutate(&workload)
			if roleWorkloadConverged(published, workload) {
				t.Fatalf("incomplete workload converged: %#v", workload)
			}
		})
	}
}

func TestAgentUpgradeKeepsAuthorizedTargetWhenSpecChangesMidCampaign(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
		TargetImage: "agent:new",
		Current:     contract.RoleReader,
	}
	s.Resource.Spec.Agent.Image = "agent:later"

	got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if got.TargetImage != "agent:new" || got.Workloads.Reader.AgentSidecarImage != "agent:new" {
		t.Fatalf("active campaign must keep its durable target: %#v", got)
	}
}

func TestAgentUpgradeSmartWaitsForCurrentRolePendingAck(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
		TargetImage: "agent:new",
		Current:     contract.RoleReader,
	}
	s.Workloads.Reader.AgentInitImage = "agent:new"
	s.Workloads.Reader.AgentSidecarImage = "agent:new"
	s.Workloads.Reader.Pods[0].Ready = false
	s.Workloads.Reader.Pods[0].HasAck = false

	compatibility := DecideAgentContract(s.production())
	got := decideAgentUpgrade(s.production(), compatibility, AgentUpgradeGate{})
	if got.Phase != v1alpha1.AgentUpgradePhaseWaitingForConvergence || got.Current != contract.RoleReader {
		t.Fatalf("reader pending ack must hold the current Smart role: %#v", got)
	}
	if got.Workloads.Writer.AgentSidecarImage != "agent:old" {
		t.Fatalf("writer must not start before reader convergence: %#v", got.Workloads)
	}
}

func TestAgentUpgradeCronRestartsMalformedBlockedCampaign(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:old-target",
		Phase:       v1alpha1.AgentUpgradePhaseBlocked,
	}
	blocked := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if blocked.Started || blocked.TargetImage != "agent:old-target" || blocked.Phase != v1alpha1.AgentUpgradePhaseBlocked {
		t.Fatalf("ordinary reconcile must preserve malformed blocked campaign: %#v", blocked)
	}

	s.UpgradeTrigger = observe.UpgradeTrigger{Kind: observe.UpgradeTriggerCron}
	restarted := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
	if !restarted.Started || restarted.TargetImage != "agent:new" ||
		restarted.Current != contract.RoleReader || restarted.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
		t.Fatalf("cron must restart malformed blocked campaign: %#v", restarted)
	}
}

func TestAgentUpgradePolicyMatrix(t *testing.T) {
	t.Run("none preserves existing and creates missing with target", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerStartup)
		s.Workloads.Reader = observe.RoleWorkload{}
		got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
		if got.Workloads.Writer.AgentSidecarImage != "agent:old" || got.Workloads.Reader.AgentSidecarImage != "agent:new" {
			t.Fatalf("None image plan = %#v", got.Workloads)
		}
	})

	t.Run("rollout changes both only when authorized", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeRollout, observe.UpgradeTriggerCron)
		got := decideAgentUpgrade(s.production(), DecideAgentContract(s.production()), AgentUpgradeGate{})
		if !got.Started || got.Phase != v1alpha1.AgentUpgradePhaseRollout ||
			got.Workloads.Reader.AgentSidecarImage != "agent:new" || got.Workloads.Writer.AgentSidecarImage != "agent:new" {
			t.Fatalf("Rollout plan = %#v", got)
		}
	})
}

func TestAgentContractSafetyScopesPendingAckAndFreezesServingUnknown(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Workloads.Reader.Pods[0].Ready = false
	s.Workloads.Reader.Pods[0].HasAck = false
	pending := DecideAgentContract(s.production())
	if pending.Freeze || pending.Phase != AgentContractPendingAck || !pending.Pending[contract.RoleReader] {
		t.Fatalf("new unready pod must be a scoped pending ack: %#v", pending)
	}

	s.Workloads.Reader.Pods[0].Ready = true
	servingUnknown := DecideAgentContract(s.production())
	if !servingUnknown.Freeze || servingUnknown.Phase != AgentContractServingUnknown {
		t.Fatalf("serving pod without ack must freeze: %#v", servingUnknown)
	}
}

func TestGateVerdictCombinesCrossScenarioSafety(t *testing.T) {
	imageChange := WorkloadPlan{
		EnsureBase: true,
		Writer:     RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true},
		Reader:     RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true},
	}
	noImageChange := WorkloadPlan{
		EnsureBase: true,
		Writer:     RoleWorkloadIntent{AgentInitImage: "agent:old", AgentSidecarImage: "agent:old"},
		Reader:     RoleWorkloadIntent{AgentInitImage: "agent:old", AgentSidecarImage: "agent:old"},
	}
	observed := observe.WorkloadObservation{
		Writer: observe.RoleWorkload{DeploymentExists: true, AgentInitImage: "agent:old", AgentSidecarImage: "agent:old"},
		Reader: observe.RoleWorkload{DeploymentExists: true, AgentInitImage: "agent:old", AgentSidecarImage: "agent:old"},
	}
	tests := []struct {
		name       string
		published  string
		workloads  string
		freeze     bool
		plan       WorkloadPlan
		wantMode   GateMode
		wantConfig bool
		wantWork   bool
		wantFreeze bool
	}{
		{name: "gate open", wantMode: GateOpen},
		{name: "published read incomplete", published: "get configmaps", wantMode: GateClosed, wantConfig: true},
		{name: "workload read incomplete", workloads: "list deployments", wantMode: GateClosed, wantWork: true},
		{name: "contract freeze without repair", freeze: true, plan: noImageChange, wantMode: GateClosed, wantFreeze: true},
		{name: "contract freeze with authorized repair", freeze: true, plan: imageChange, wantMode: GateAgentOnly, wantFreeze: true},
		{name: "config read incomplete still permits independent repair", published: "get configmaps", freeze: true, plan: imageChange, wantMode: GateAgentOnly, wantConfig: true, wantFreeze: true},
		{name: "workload read failure blocks repair", workloads: "list deployments", freeze: true, plan: imageChange, wantMode: GateClosed, wantWork: true, wantFreeze: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := scenarioSnapshot{
				Published: observe.PublishedObservation{Err: tt.published},
				Workloads: observed,
			}
			s.Workloads.Err = tt.workloads
			got := decideGate(productionSnapshot(s), AgentContractVerdict{Freeze: tt.freeze}, tt.plan)
			if got.Mode != tt.wantMode || got.PublishedReadIncomplete != tt.wantConfig ||
				got.WorkloadReadIncomplete != tt.wantWork || got.ContractFreeze != tt.wantFreeze {
				t.Fatalf("gate verdict = %#v", got)
			}
		})
	}
}

func TestAuthorizedAgentUpgradeRepairsFrozenContractWithoutOpeningNormalMutation(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeRollout, observe.UpgradeTriggerStartup)
	s.Workloads.Writer.Pods[0].Ack.SupportedContractVersion = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.MinSupportedContract = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.MaxSupportedContract = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.AppliedContractVersion = contract.Version + 1

	got := decideSnapshot(s)
	if !got.Contract.Freeze || got.Contract.Phase != AgentContractNoCommon {
		t.Fatalf("acked incompatible serving pod must freeze normal mutation: %#v", got.Contract)
	}
	if got.Workloads.EnsureBase || !got.Workloads.Writer.SetAgentImages || !got.Workloads.Reader.SetAgentImages {
		t.Fatalf("only the authorized agent image patch may proceed: %#v", got.Workloads)
	}
	if got.Writer.Publish || got.Reader.Publish || len(got.ReclaimPods) != 0 {
		t.Fatalf("contract freeze must still block wire mutation: %#v", got)
	}
	if got.Workloads.Writer.AgentSidecarImage != "agent:new" || got.Workloads.Reader.AgentSidecarImage != "agent:new" {
		t.Fatalf("authorized Rollout must select both target images: %#v", got.Workloads)
	}
}

func TestSmartUpgradeAdvancesToTheOtherRoleDuringScopedContractRepair(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerNone)
	s.Resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		Phase:       v1alpha1.AgentUpgradePhaseUpgrading,
		TargetImage: "agent:new",
		Current:     contract.RoleReader,
	}
	s.Workloads.Reader.AgentInitImage = "agent:new"
	s.Workloads.Reader.AgentSidecarImage = "agent:new"
	// Only the writer still reports an incompatible contract. Reader is fully
	// converged, so Smart must advance to repair writer instead of stalling on
	// the global normal-mutation freeze.
	s.Workloads.Writer.Pods[0].Ack.SupportedContractVersion = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.MinSupportedContract = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.MaxSupportedContract = contract.Version + 1
	s.Workloads.Writer.Pods[0].Ack.AppliedContractVersion = contract.Version + 1

	got := decideSnapshot(s)
	if !got.Contract.Freeze || !got.Contract.Unsafe[contract.RoleWriter] || got.Contract.Unsafe[contract.RoleReader] {
		t.Fatalf("writer-only mismatch classification = %#v", got.Contract)
	}
	if got.Upgrade.Current != contract.RoleWriter || got.Upgrade.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
		t.Fatalf("Smart must advance to writer repair: %#v", got.Upgrade)
	}
	if got.Workloads.EnsureBase || !got.Workloads.Writer.SetAgentImages || got.Workloads.Reader.SetAgentImages || got.Workloads.Writer.AgentSidecarImage != "agent:new" {
		t.Fatalf("only writer agent repair may execute during freeze: %#v", got.Workloads)
	}
}

func TestAgentContractNegotiatesTheHighestCommonVersion(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerNone)
	for _, role := range []*observe.RoleWorkload{&s.Workloads.Writer, &s.Workloads.Reader} {
		role.Pods[0].Ack.SupportedContractVersion = 1
		role.Pods[0].Ack.MinSupportedContract = 1
		role.Pods[0].Ack.MaxSupportedContract = 2
		role.Pods[0].Ack.AppliedContractVersion = 1
	}

	got := DecideAgentContract(s.production())
	if got.Freeze || got.Phase != AgentContractCompatible || got.ActiveVersion != contract.Version {
		t.Fatalf("overlapping ranges must choose the newest common dialect: %#v", got)
	}
}

func TestAgentContractFreezesWhenLiveRangesDoNotOverlap(t *testing.T) {
	s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerNone)
	ack := &s.Workloads.Writer.Pods[0].Ack
	ack.SupportedContractVersion = contract.Version + 1
	ack.MinSupportedContract = contract.Version + 1
	ack.MaxSupportedContract = contract.Version + 1
	ack.AppliedContractVersion = contract.Version + 1

	decision := decideSnapshot(s)
	got := decision.Contract
	if !got.Freeze || got.Phase != AgentContractNoCommon || !got.Unsafe[contract.RoleWriter] {
		t.Fatalf("disjoint live contract ranges must freeze wire mutation: %#v", got)
	}
	if condition := statusCondition(t, decision.Report, v1alpha1.ConditionAgentContract); condition.Reason != "NoCommonContract" {
		t.Fatalf("no-common contract condition = %+v", condition)
	}
}

// infoEvents filters the change-only INFO/Error events out of a decision's
// event list: the always-on debug trail is not part of the quietness
// discipline the tests below assert.
func infoEvents(events []logging.Event) []logging.Event {
	var out []logging.Event
	for _, event := range events {
		if !event.Debug {
			out = append(out, event)
		}
	}
	return out
}

func TestAgentUpgradeEventsAreQuietOutsideMeaningfulChanges(t *testing.T) {
	t.Run("None warns once for startup image drift", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerStartup)
		first := decideSnapshot(s)
		if events := infoEvents(first.Events); len(events) != 1 || events[0].Summary != "image drift observed" || events[0].Err != nil {
			t.Fatalf("None drift event = %#v", events)
		}

		s.Resource.Status = first.Report
		s.UpgradeTrigger = observe.UpgradeTrigger{}
		s.Now = s.Now.Add(time.Second)
		second := decideSnapshot(s)
		if events := infoEvents(second.Events); len(events) != 0 {
			t.Fatalf("ordinary None reconcile must not repeat drift warning: %#v", events)
		}
	})

	t.Run("None warns from a windowed startup check without rollout", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerStartupCheck)
		first := decideSnapshot(s)
		if first.Upgrade.Started || first.Upgrade.TargetImage != "agent:new" {
			t.Fatalf("startup check must not authorize None rollout: %#v", first.Upgrade)
		}
		if first.Workloads.Writer.AgentSidecarImage != "agent:old" || first.Workloads.Reader.AgentSidecarImage != "agent:old" {
			t.Fatalf("startup check changed None deployment images: %#v", first.Workloads)
		}
		if events := infoEvents(first.Events); len(events) != 1 || events[0].Summary != "image drift observed" || events[0].Err != nil {
			t.Fatalf("windowed None drift event = %#v", events)
		}
	})

	t.Run("contract error logs only on freeze entry", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeNone, observe.UpgradeTriggerNone)
		ack := &s.Workloads.Writer.Pods[0].Ack
		ack.SupportedContractVersion = contract.Version + 1
		ack.MinSupportedContract = contract.Version + 1
		ack.MaxSupportedContract = contract.Version + 1
		ack.AppliedContractVersion = contract.Version + 1

		first := decideSnapshot(s)
		if events := infoEvents(first.Events); len(events) != 1 || events[0].Summary != "incompatible: NoCommonContract" || events[0].Err == nil {
			t.Fatalf("contract freeze event = %#v", events)
		}

		s.Resource.Status = first.Report
		s.Now = s.Now.Add(time.Second)
		second := decideSnapshot(s)
		if events := infoEvents(second.Events); len(events) != 0 {
			t.Fatalf("unchanged contract freeze must not repeat its error: %#v", events)
		}
	})

	t.Run("Smart continuation does not create another start event", func(t *testing.T) {
		s := upgradeSnapshot(v1alpha1.AgentUpgradeSmart, observe.UpgradeTriggerStartup)
		first := decideSnapshot(s)
		if events := infoEvents(first.CheckpointEvents); len(events) != 1 || events[0].Summary != "phase changed: None -> Upgrading" {
			t.Fatalf("Smart start event = %#v", events)
		}

		s.Resource.Status = first.Report
		s.UpgradeTrigger = observe.UpgradeTrigger{}
		s.Workloads.Reader.AgentInitImage = "agent:new"
		s.Workloads.Reader.AgentSidecarImage = "agent:new"
		s.Now = s.Now.Add(time.Second)
		second := decideSnapshot(s)
		if events := infoEvents(second.CheckpointEvents); second.Upgrade.Current != contract.RoleWriter || len(events) != 0 {
			t.Fatalf("Smart continuation must be quiet while selecting writer: upgrade=%#v events=%#v", second.Upgrade, events)
		}
	})
}

// seedEstablishedHealth models steady operation for fixtures: every host the
// monitor sees reachable this pass gets an ESTABLISHED durable Healthy record
// (streak at cap, recovery floor long since satisfied, fresh timestamp) unless
// the fixture already seeded that name. Tests that verify the promotion gates
// delete their candidate's record after building the snapshot.
func seedEstablishedHealth(s *scenarioSnapshot) {
	if s.Resource == nil || !s.Monitor.Ran {
		return
	}
	if s.Resource.Status.Topology.Health == nil {
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{}
	}
	health := s.Resource.Status.Topology.Health
	for name, check := range s.Monitor.Hosts {
		if !check.Reachable {
			continue
		}
		if _, exists := health[name]; exists {
			continue
		}
		observedAt := metav1.NewTime(s.Now)
		since := metav1.NewTime(s.Now.Add(-time.Minute))
		health[name] = v1alpha1.InstanceHealthStatus{
			Phase:           v1alpha1.HealthHealthy,
			RecoveryStreak:  defaultHealthyThreshold,
			RecoveringSince: &since,
			LastObservedAt:  &observedAt,
		}
	}
}

func readerSnapshot(mutate func(*scenarioSnapshot)) scenarioSnapshot {
	s := snapshotWith(nil)
	// Most pre-existing scenario fixtures exercise their own flow rather than
	// health hysteresis. Pin one-pass recovery here; dedicated tests below cover
	// the production defaults (failure=3, recovery=2). Failure remains the
	// default three-pass threshold so existing missing-flow fixtures stay real.
	s.Resource = &v1alpha1.PgBouncerAurora{Spec: v1alpha1.PgBouncerAuroraSpec{
		TopologyPolicy: v1alpha1.TopologyPolicySpec{
			HealthyThreshold: 1,
		},
	}}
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
	setMonitorLanesFromMerged(&s)
	seedEstablishedHealth(&s)
	return s
}

func decideReadersOn(s scenarioSnapshot) ReaderVerdict {
	evidence := decideEvidenceSnapshot(s)
	writer := decideWriter(productionSnapshot(s), evidence, decideHealthSnapshot(s))
	return decideReadersWithHealth(s, evidence, writer.Target, writer, decideHealthSnapshot(s))
}

func decideReadersWithHealth(s scenarioSnapshot, evidence EvidenceVerdict, writer RoleTarget, failover WriterVerdict, health HealthVerdict) ReaderVerdict {
	keep, block := failoverReaderRules(failover)
	production := productionSnapshot(s)
	block = blockGreenReaders(production, evidence.Readers, block)
	return decideReaders(production, evidence, writer, keep, block, health)
}

func TestHealthDefaultsRequireTwoRecoveriesAndThreeFailuresAcrossRestart(t *testing.T) {
	s := snapshotWith(nil)
	s.Resource = &v1alpha1.PgBouncerAurora{}
	s.MonitorInterval = 10 * time.Second
	s.Monitor.Hosts = map[string]observe.HostCheck{"db-2": {Reachable: true, ReadOnly: true}}

	first := decideHealthSnapshot(s)
	firstStatus := first.Status["db-2"]
	if firstStatus.Phase != v1alpha1.HealthUnknown || firstStatus.RecoveryStreak != 1 || firstStatus.LastObservedAt == nil {
		t.Fatalf("first recovery = %+v, want Unknown/1", firstStatus)
	}
	s.Resource.Status.Topology.Health = first.Status
	// Recovery needs its count AND the recovery floor together.
	s.Now = s.Now.Add(defaultHealthyAfter + time.Second)
	second := decideHealthSnapshot(s)
	if status := second.Status["db-2"]; status.Phase != v1alpha1.HealthHealthy || status.RecoveryStreak != 2 {
		t.Fatalf("second recovery = %+v, want Healthy/2", status)
	}

	s.Resource.Status.Topology.Health = second.Status
	s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
	// Failures advance on the normal cadence: the demotion gate needs the
	// count AND the duration floor together.
	for failure := int32(1); failure <= 3; failure++ {
		s.Now = s.Now.Add(10 * time.Second)
		verdict := decideHealthSnapshot(s)
		status := verdict.Status["db-2"]
		if status.FailureStreak != failure {
			t.Fatalf("failure %d streak = %+v", failure, status)
		}
		if failure < 3 && status.Phase != v1alpha1.HealthHealthy {
			t.Fatalf("failure %d must remain Healthy: %+v", failure, status)
		}
		if failure == 3 && status.Phase != v1alpha1.HealthUnhealthy {
			t.Fatalf("third failure must become Unhealthy: %+v", status)
		}
		s.Resource.Status.Topology.Health = verdict.Status
	}

	// A restarted process has only durable status; its next two successes must
	// retain the same recovery threshold rather than treating the host as new.
	restarted := snapshotWith(nil)
	restarted.Now = s.Now.Add(time.Second)
	restarted.MonitorInterval = 10 * time.Second
	restarted.Resource = &v1alpha1.PgBouncerAurora{Status: v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{Health: s.Resource.Status.Topology.Health},
	}}
	restarted.Monitor.Hosts = map[string]observe.HostCheck{"db-2": {Reachable: true, ReadOnly: true}}
	firstAfterRestart := decideHealthSnapshot(restarted)
	if status := firstAfterRestart.Status["db-2"]; status.Phase != v1alpha1.HealthUnhealthy || status.RecoveryStreak != 1 {
		t.Fatalf("first recovery after restart = %+v", status)
	}
	restarted.Resource.Status.Topology.Health = firstAfterRestart.Status
	restarted.Now = restarted.Now.Add(defaultHealthyAfter + time.Second)
	secondAfterRestart := decideHealthSnapshot(restarted)
	if status := secondAfterRestart.Status["db-2"]; status.Phase != v1alpha1.HealthHealthy || status.RecoveryStreak != 2 {
		t.Fatalf("second recovery after restart = %+v", status)
	}
}

func TestHealthTimestampDoesNotChurnOnFastProbe(t *testing.T) {
	now := time.Unix(1752300000, 0)
	observedAt := metav1.NewTime(now)
	s := snapshotWith(nil)
	s.Now = now.Add(100 * time.Millisecond)
	s.MonitorInterval = 10 * time.Second
	s.Resource = &v1alpha1.PgBouncerAurora{Status: v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{Health: map[string]v1alpha1.InstanceHealthStatus{
			"db-2": {Phase: v1alpha1.HealthHealthy, RecoveryStreak: 2, LastObservedAt: &observedAt},
		}},
	}}
	s.Monitor.Hosts = map[string]observe.HostCheck{"db-2": {Reachable: true, ReadOnly: true}}

	fast := decideHealthSnapshot(s)
	if got := fast.Status["db-2"].LastObservedAt; got == nil || !got.Time.Equal(now) {
		t.Fatalf("fast unchanged health must retain timestamp: %+v", fast.Status["db-2"])
	}
	s.Resource.Status.Topology.Health = fast.Status
	s.Now = now.Add(10 * time.Second)
	normal := decideHealthSnapshot(s)
	if got := normal.Status["db-2"].LastObservedAt; got == nil || !got.Time.Equal(s.Now) {
		t.Fatalf("normal cadence must refresh timestamp: %+v", normal.Status["db-2"])
	}
}

func TestReaderAdmissionWaitsForDefaultHealthRecovery(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Spec.TopologyPolicy = v1alpha1.TopologyPolicySpec{}
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})
	// db-3 is the NEW candidate whose promotion gates this test verifies.
	delete(s.Resource.Status.Topology.Health, "db-3")
	evidence := decideEvidenceSnapshot(s)
	firstHealth := decideHealthSnapshot(s)
	writer := decideWriter(productionSnapshot(s), evidence, firstHealth)
	first := decideReadersWithHealth(s, evidence, writer.Target, writer, firstHealth)
	if len(first.Added) != 0 {
		t.Fatalf("first default recovery must not admit: %+v", first)
	}

	s.Resource.Status.Topology.Health = firstHealth.Status
	// Past the count AND the recovery time floor together.
	s.Now = s.Now.Add(defaultHealthyAfter + time.Second)
	secondHealth := decideHealthSnapshot(s)
	writer = decideWriter(productionSnapshot(s), evidence, secondHealth)
	second := decideReadersWithHealth(s, evidence, writer.Target, writer, secondHealth)
	if !reflect.DeepEqual(second.Added, []string{"db-3"}) {
		t.Fatalf("second default recovery must admit: %+v", second)
	}
}

func TestReaderRemovalUsesFreshUnhealthyWithoutDiscoveryCounter(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Spec.TopologyPolicy = v1alpha1.TopologyPolicySpec{HealthyThreshold: 1}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
	})
	evidence := decideEvidenceSnapshot(s)
	for failure := 1; failure <= 3; failure++ {
		health := decideHealthSnapshot(s)
		writer := decideWriter(productionSnapshot(s), evidence, health)
		verdict := decideReadersWithHealth(s, evidence, writer.Target, writer, health)
		if failure < 3 && len(verdict.Removed) != 0 {
			t.Fatalf("failure %d removed before threshold: %+v", failure, verdict)
		}
		if failure == 3 && !reflect.DeepEqual(verdict.Removed, []string{"db-2"}) {
			t.Fatalf("third failure must remove reader: %+v", verdict)
		}
		s.Resource.Status.Topology.Health = health.Status
		s.Now = s.Now.Add(10 * time.Second)
	}
}

func TestMonitorOnlyPassPreservesTopologyCache(t *testing.T) {
	s := snapshotWith(nil)
	observedAt := metav1.NewTime(s.Now)
	s.Resource = &v1alpha1.PgBouncerAurora{Status: v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{
			Writer:  "db-1",
			Readers: []string{"db-0"},
			Health: map[string]v1alpha1.InstanceHealthStatus{
				"db-1": {Phase: v1alpha1.HealthHealthy, RecoveryStreak: 2, LastObservedAt: &observedAt},
				"db-0": {Phase: v1alpha1.HealthHealthy, RecoveryStreak: 2, LastObservedAt: &observedAt},
			},
		},
	}}
	s.Discovery = observe.DiscoveryObservation{}
	s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-1": {Reachable: true},
		"db-0": {Reachable: true, ReadOnly: true},
	}}

	decision := decideSnapshot(s)
	if decision.Report.Topology.Writer != "db-1" || !reflect.DeepEqual(decision.Report.Topology.Readers, []string{"db-0"}) {
		t.Fatalf("monitor-only pass erased topology cache: %+v", decision.Report.Topology)
	}
}

func TestReaderDurableCacheRetainsDiscoveredCandidateUntilHealthAdmission(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Spec.TopologyPolicy = v1alpha1.TopologyPolicySpec{HealthyThreshold: 2}
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-2"}
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		// The periodic RDS cache is still the old view and does not list db-3.
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-0": {Status: "available"},
				"db-2": {Status: "available"},
			},
		}
	})

	// db-3 is the NEW candidate whose promotion gates this test verifies.
	delete(s.Resource.Status.Topology.Health, "db-3")
	first := decideSnapshot(s)
	if _, ok := first.Report.Topology.PendingReaders["db-3"]; !ok {
		t.Fatalf("new reader must remain pending until health admission: %+v", first.Report.Topology.PendingReaders)
	}
	if got, want := first.Report.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first discovery must retain the new monitor member: got %v, want %v", got, want)
	}
	if got := first.Report.Topology.Health["db-3"]; got.RecoveryStreak != 1 || got.Phase != v1alpha1.HealthUnknown {
		t.Fatalf("first direct monitor fact must persist with the candidate: %+v", got)
	}
	if hosts := first.Reader.Desired.BackendHosts; reflect.DeepEqual(hosts, []string{"db-0.abc.example", "db-2.abc.example", "db-3.abc.example"}) {
		t.Fatalf("the first recovery observation must not publish db-3 yet: %v", hosts)
	}

	s.Resource.Status = first.Report
	// Past the count AND the recovery time floor together.
	s.Now = s.Now.Add(defaultHealthyAfter + time.Second)
	second := decideSnapshot(s)
	if _, ok := second.Report.Topology.PendingReaders["db-3"]; ok {
		t.Fatalf("healthy reader must leave pending state: %+v", second.Report.Topology.PendingReaders)
	}
	if got, want := second.Reader.Desired.BackendHosts, []string{"db-0.abc.example", "db-2.abc.example", "db-3.abc.example"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("second direct monitor fact must admit db-3: got %v, want %v", got, want)
	}
}

func TestReaderDurableCacheDoesNotAdvanceMissingOnRDSOnlyPass(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-2", "db-3"}
		// The periodic RDS cache predates db-3 and no SQL discovery completed
		// on this pass. Metadata omission is not a SQL removal observation.
		s.Discovery.Source = observe.DiscoverySourceCached
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-0": {Status: "available"},
				"db-2": {Status: "available"},
			},
		}
	})

	decision := decideSnapshot(s)
	if got, want := decision.Report.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("RDS-only pass must retain the durable member: got %v, want %v", got, want)
	}
}

func TestReaderDurableCacheRemovesUnpublishedCandidateOnFreshDeleting(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-2", "db-3"}
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-3": {Status: "deleting"},
			},
		}
	})

	decision := decideSnapshot(s)
	if got, want := decision.Report.Topology.Readers, []string{"db-0", "db-2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("fresh deleting metadata must remove an unpublished durable member: got %v, want %v", got, want)
	}
	if hosts := decision.Reader.Desired.BackendHosts; !reflect.DeepEqual(hosts, []string{"db-0.abc.example", "db-2.abc.example"}) {
		t.Fatalf("removing an unpublished member must not rewrite the reader payload: %v", hosts)
	}
}

func TestReaderDurableCacheRemovesUnpublishedCandidateWhenUnhealthy(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-2", "db-3"}
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: false, Err: "timeout"}
		// The demotion gate is count AND duration: this streak began past
		// the duration floor, so the one-pass count policy demotes this pass.
		failingSince := metav1.NewTime(s.Now.Add(-defaultUnhealthyAfter - time.Second))
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
			"db-3": {Phase: v1alpha1.HealthUnknown, FailureStreak: 1, FailingSince: &failingSince},
		}
	})

	decision := decideSnapshot(s)
	if got, want := decision.Report.Topology.Readers, []string{"db-0", "db-2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("thresholded unhealthy monitor fact must remove an unpublished durable member: got %v, want %v", got, want)
	}
}

func TestReaderMissingFromDiscoveryKeepsMembership(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-2", "db-3"}
		s.Discovery.Readers = []string{"db-0", "db-2"}
	})

	start := s.Now
	first := decideSnapshot(s)
	if got, want := first.Report.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("a discovery miss must retain the healthy member: got %v, want %v", got, want)
	}

	s.Resource.Status = first.Report
	s.Now = start.Add(time.Minute)
	second := decideSnapshot(s)
	if got, want := second.Report.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("a silent replica row alone must never evict a healthy member: got %v, want %v", got, want)
	}
}

func TestOpenTransitionRequestsGenericFastMonitor(t *testing.T) {
	s := writerSnapshot(nil)
	s.Published.Reader.Desired.BackendHosts = []string{"db-1.abc.example", "db-2.abc.example"}
	switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
	s.Resource.Status.Failover = v1alpha1.FailoverStatus{
		OldWriter:  "db-0",
		NewWriter:  "db-1",
		SwitchedAt: &switchedAt,
	}
	decision := decideSnapshot(s)
	if decision.Observation.Monitor.NotBefore.IsZero() || !decision.Observation.Discovery.NotBefore.IsZero() || decision.Observation.Monitor.Scope != observe.MonitorScopeFull {
		t.Fatalf("open transition must request a generic next monitor fact: %+v", decision)
	}
}

func TestRDSWriterWithoutSQLDoesNotRequestFastDirectMonitor(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery = observe.DiscoveryObservation{
			Ran:       true,
			Err:       "cluster endpoint is changing",
			Endpoints: map[string]string{"db-2": "db-2.abc.example"},
			Port:      5432,
		}
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Writer:  "db-2",
			Instances: map[string]observe.RDSInstance{
				"db-2": {Endpoint: "db-2.abc.example", Port: 5432},
			},
		}
		s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
	})

	decision := decideSnapshot(s)
	if decision.Report.Failover.Phase != v1alpha1.FailoverStable || !decision.Observation.Monitor.NotBefore.IsZero() || !decision.Observation.Discovery.NotBefore.IsZero() || decision.Writer.Publish {
		t.Fatalf("RDS-only writer must not open failover or request a fast monitor: %+v", decision)
	}
	if len(decision.Observation.Monitor.Targets) != 0 {
		t.Fatalf("RDS-only writer leaked a monitor target: %v", decision.Observation.Monitor.Targets)
	}
}

func TestFailoverWindowRetainsPromotedWriterDespiteUnhealthyHealth(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-1.abc.example"}
		observedAt := metav1.NewTime(s.Now)
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
			"db-1": {
				Phase:          v1alpha1.HealthUnhealthy,
				FailureStreak:  3,
				LastObservedAt: &observedAt,
			},
		}
		// This is a monitor-free pass; the durable threshold verdict is the
		// input being protected, not a new raw failure.
		s.Monitor = observe.MonitorObservation{}
		s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "temporary discovery failure"}
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeFailed}
	})

	failover := WriterVerdict{WindowOpen: true, NewWriter: "db-1"}
	verdict := decideReadersWithHealth(
		s,
		EvidenceVerdict{Confidence: ConfidenceUnknown},
		RoleTarget{Publish: true, Desired: contract.Desired{BackendHosts: []string{"db-1.abc.example"}}},
		failover,
		decideHealthSnapshot(s),
	)
	if len(verdict.Removed) != 0 || verdict.Target.Publish {
		t.Fatalf("open failover window must retain promoted writer reader membership: %+v", verdict)
	}
}

func TestOpenFailoverWindowOnlyProtectsItsTwoWriters(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		switchedAt := metav1.NewTime(s.Now.Add(-5 * time.Second))
		s.Published.Writer = observe.RolePublished{
			Exists: true,
			Desired: contract.Desired{
				ContractVersion:   1,
				DesiredGeneration: 2,
				Role:              contract.RoleWriter,
				BackendHosts:      []string{"db-2.abc.example"},
				BackendPort:       5432,
				ApplyMode:         contract.ApplyModeReload,
			},
		}
		s.Published.Reader.Desired.BackendHosts = []string{
			"db-0.abc.example",
			"db-2.abc.example",
			"db-4.abc.example",
		}
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Discovery.Endpoints["db-4"] = "db-4.abc.example"
		s.Monitor.Hosts = map[string]observe.HostCheck{
			"db-0": {Reachable: true, ReadOnly: true},
			"db-1": {Reachable: false},
			"db-2": {Reachable: true},
			"db-3": {Reachable: true, ReadOnly: true},
			"db-4": {Reachable: true, ReadOnly: true},
		}
		s.RDS.Writer = "db-1"
		s.RDS.Instances = map[string]observe.RDSInstance{
			"db-4": {Status: "deleting", Endpoint: "db-4.abc.example", Port: 5432},
		}
	})

	decision := decideSnapshot(s)
	wantHosts := []string{
		"db-0.abc.example",
		"db-2.abc.example",
		"db-3.abc.example",
	}
	if !decision.Reader.Publish || !reflect.DeepEqual(decision.Reader.Desired.BackendHosts, wantHosts) {
		t.Fatalf("open failover reader hosts = %v, publish=%t; want %v", decision.Reader.Desired.BackendHosts, decision.Reader.Publish, wantHosts)
	}
	if !reflect.DeepEqual(decision.Report.ReaderSet.Added, []string{"db-3"}) || !reflect.DeepEqual(decision.Report.ReaderSet.Removed, []string{"db-4"}) {
		t.Fatalf("ordinary reader changes during failover = added %v removed %v", decision.Report.ReaderSet.Added, decision.Report.ReaderSet.Removed)
	}
	if decision.Reader.Desired.DesiredGeneration != 0 || decision.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("ordinary reader publish contract changed: %+v", decision.Reader.Desired)
	}
}

// An explicitly one-pass health policy admits a monitor-confirmed reader on
// its first sighting. The production default recovery threshold is covered by
// the dedicated health state-machine tests.
func TestReadersConfirmedReaderJoinsImmediately(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})

	first := decideReadersOn(s)
	if len(first.Added) != 1 || first.Added[0] != "db-3" {
		t.Fatalf("a monitor-confirmed reader must join on its first sighting: %+v", first)
	}
	want := []string{"db-0.abc.example", "db-2.abc.example", "db-3.abc.example"}
	if !reflect.DeepEqual(first.Target.Desired.BackendHosts, want) {
		t.Fatalf("hosts = %v", first.Target.Desired.BackendHosts)
	}
}

func TestReadersBootstrapExcludesGreenClone(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader = observe.RolePublished{}
		s.Discovery.Readers = []string{"db-0", "db-2", "db-2-green-abc123"}
		s.Discovery.Endpoints["db-2-green-abc123"] = "db-2-green-abc123.abc.example"
		s.Monitor.Hosts["db-2-green-abc123"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})

	verdict := decideReadersOn(s)
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-0.abc.example", "db-2.abc.example"}) {
		t.Fatalf("bootstrap must exclude a transient green clone: %#v", verdict.Target.Desired.BackendHosts)
	}
}

func TestReadersAdmissionPrefersHealthyReaderWithoutFreshRDS(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS = observe.RDSObservation{
			Outcome:         observe.RDSOutcomeSkipped,
			ReaderAdmission: true,
		}
	})

	verdict := decideReadersOn(s)
	if !reflect.DeepEqual(verdict.Added, []string{"db-3"}) {
		t.Fatalf("Prefer must admit the healthy reader without fresh RDS metadata: %+v", verdict)
	}
	events := readerAdmissionEvents(productionSnapshot(s), verdict)
	if len(events) != 1 || events[0].Summary != "admitted with RDS metadata unavailable" {
		t.Fatalf("Prefer admission event = %#v", events)
	}
}

func TestReadersAdmissionRejectsFreshDeletingReader(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS = observe.RDSObservation{
			Outcome:         observe.RDSOutcomeSuccess,
			ReaderAdmission: true,
			Writer:          "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-3": {Status: "deleting"},
			},
		}
	})

	verdict := decideReadersOn(s)
	if len(verdict.Added) != 0 {
		t.Fatalf("fresh deleting metadata must reject the candidate: %+v", verdict)
	}
	if events := readerAdmissionEvents(productionSnapshot(s), verdict); len(events) != 0 {
		t.Fatalf("a reader that was not admitted must not emit an admission event: %#v", events)
	}
}

func TestDecideSuppressesReaderAdmissionEventWhenPublishIsHeld(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS = observe.RDSObservation{
			Outcome:         observe.RDSOutcomeSkipped,
			ReaderAdmission: true,
		}
		s.Workloads.Err = "list deployments"
	})

	decision := decideSnapshot(s)
	if decision.Reader.Publish {
		t.Fatalf("incomplete Kubernetes facts must hold reader publication: %#v", decision.Reader)
	}
	for _, event := range decision.Events {
		if event.Summary == "admitted with RDS metadata unavailable" {
			t.Fatalf("held reader publication must not emit an admission event: %#v", decision.Events)
		}
	}
}

func TestReadersUnconfirmedCandidateNeverJoins(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
		// db-3 shows in topology but the monitor cannot reach it.
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: false}
	})
	verdict := decideReadersOn(s)
	if len(verdict.Added) != 0 {
		t.Fatalf("unconfirmed candidate must not join: %+v", verdict)
	}
	for _, host := range verdict.Target.Desired.BackendHosts {
		if host == "db-3.abc.example" {
			t.Fatalf("unconfirmed candidate leaked into the hosts: %v", verdict.Target.Desired.BackendHosts)
		}
	}
}

func TestReadersUnhealthyListedReaderIsRemoved(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		// Still in the topology view, but the one-pass direct health policy
		// makes it immediately Unhealthy (its failing streak already spans
		// the demotion duration floor).
		s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}
		failingSince := metav1.NewTime(s.Now.Add(-defaultUnhealthyAfter - time.Second))
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
			"db-2": {Phase: v1alpha1.HealthUnknown, FailureStreak: 1, FailingSince: &failingSince},
		}
	})
	verdict := decideReadersOn(s)
	if len(verdict.Removed) != 1 || verdict.Removed[0] != "db-2" {
		t.Fatalf("fresh Unhealthy reader must be removed: %+v", verdict)
	}
}

func TestReadersLastRemovalFallsBackToWriter(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example"}
		s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
		s.Resource.Status.Topology.Readers = []string{"db-0"}
		s.Discovery.Readers = nil
		s.Monitor.Hosts = map[string]observe.HostCheck{"db-0": {Reachable: false, Err: "timeout"}}
	})
	failingSince := metav1.NewTime(s.Now.Add(-defaultUnhealthyAfter - time.Second))
	observedAt := metav1.NewTime(s.Now.Add(-time.Minute))
	s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
		"db-0": {Phase: v1alpha1.HealthUnknown, FailureStreak: 1, FailingSince: &failingSince, LastObservedAt: &observedAt},
	}
	first := decideReadersOn(s)
	if len(first.Removed) != 0 {
		t.Fatalf("the sole reader may not leave before a fresher discovery corroborates: %+v", first)
	}

	s.Resource.Status.Topology.Health = decideHealthSnapshot(s).Status
	s.Now = s.Now.Add(3 * time.Second)
	s.Discovery.ObservedAt = s.Now
	verdict := decideReadersOn(s)
	if len(verdict.Removed) != 1 {
		t.Fatalf("the last reader must still be removable: %+v", verdict)
	}
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1.abc.example"}) {
		t.Fatalf("empty list must fall back to the writer: %v", verdict.Target.Desired.BackendHosts)
	}
}

func TestReadersRDSDeletingRemovesImmediately(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-2": {Status: "deleting", DBI: "db-DELETING"},
			},
		}
	})
	verdict := decideReadersOn(s)
	if len(verdict.Removed) != 1 || verdict.Removed[0] != "db-2" || verdict.Phase != v1alpha1.ReaderSetRemoved {
		t.Fatalf("RDS deleting must bypass the normal gate: %+v", verdict)
	}
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-0.abc.example"}) {
		t.Fatalf("deleting reader must leave the host list: %v", verdict.Target.Desired.BackendHosts)
	}
}

func TestReadersRDSDeletingRemovesDuringConflictWhenAnotherReaderRemains(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		// RDS disagrees on the writer, so normal topology movement is held.
		// Its deleting fact for an already-published reader remains decisive.
		s.RDS.Writer = "db-3"
		s.RDS.Instances = map[string]observe.RDSInstance{
			"db-2": {Status: "deleting", DBI: "db-DELETING"},
		}
	})
	verdict := decideReadersOn(s)
	if len(verdict.Removed) != 1 || verdict.Removed[0] != "db-2" || !verdict.Target.Publish {
		t.Fatalf("deleting reader must leave even while normal evidence is held: %+v", verdict)
	}
	if !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-0.abc.example"}) {
		t.Fatalf("remaining reader host list = %v", verdict.Target.Desired.BackendHosts)
	}
}

func TestReadersSameNameDBIChangeDoesNotChangeDesired(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-0": {DBI: "db-0"},
				"db-2": {DBI: "db-OLD"},
			},
		}
	})
	before := decideReadersOn(s)
	s.RDS.Instances["db-2"] = observe.RDSInstance{DBI: "db-NEW"}
	after := decideReadersOn(s)
	if !reflect.DeepEqual(after.Target.Desired, before.Target.Desired) {
		t.Fatalf("same-name DBI change must not alter the reader desired payload: before=%+v after=%+v", before.Target.Desired, after.Target.Desired)
	}
}

func writerSnapshot(mutate func(*scenarioSnapshot)) scenarioSnapshot {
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
	// RDS inventory is never converted into target SQL here. Tests that need a
	// target topology seed it explicitly; this shared fixture only supplies the
	// metadata/window facts needed by post-confirmation mechanics tests.
	view := s.RDS.BlueGreen
	activeLiveView := !s.RDS.FromCache && !view.FromCache && view.DeploymentIdentifier != "" &&
		(view.Status == blueGreenInProgress || view.Status == blueGreenPostProcessing || view.Status == blueGreenFailed)
	if activeLiveView && s.MetadataFunc == nil {
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: view.Status}
	}
	if activeLiveView && s.Resource.Status.BlueGreen.Source == "" {
		confirmedAt := metav1.NewTime(s.Now.Add(-2 * time.Second))
		s.Resource.Status.BlueGreen.DeploymentIdentifier = view.DeploymentIdentifier
		s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
		s.Resource.Status.BlueGreen.ConfirmedAt = &confirmedAt
	}
	if activeLiveView && s.Resource.Status.BlueGreen.TargetDiscovery != nil {
		if s.Monitor.Hosts == nil {
			s.Monitor.Hosts = map[string]observe.HostCheck{}
		}
		for name := range s.Resource.Status.BlueGreen.TargetDiscovery.Endpoints {
			if _, exists := s.Monitor.Hosts[name]; exists {
				continue
			}
			check := observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
			if name == s.Resource.Status.BlueGreen.TargetDiscovery.Writer {
				check.InRecovery = false
			}
			s.Monitor.Hosts[name] = check
		}
	}
	setMonitorLanesFromMerged(&s)
	seedEstablishedHealth(&s)
	return s
}

func statusCondition(t *testing.T, status v1alpha1.PgBouncerAuroraStatus, conditionType v1alpha1.StatusConditionType) metav1.Condition {
	t.Helper()
	for _, condition := range status.Conditions {
		if condition.Type == string(conditionType) {
			return condition
		}
	}
	t.Fatalf("condition %q missing from %+v", conditionType, status.Conditions)
	return metav1.Condition{}
}

func TestTransitionStatusPrioritizesBlueGreen(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	d := decideSnapshot(s)
	if d.Report.Transition.Scenario != v1alpha1.TransitionBlueGreen || d.Report.Transition.Phase != string(v1alpha1.BlueGreenSwitching) {
		t.Fatalf("blue/green must own the headline: %+v", d.Report.Transition)
	}
	if d.Report.Transition.Since == nil || !d.Report.Transition.Since.Time.Equal(s.Now) {
		t.Fatalf("blue/green headline must start from its switch time: %+v", d.Report.Transition)
	}
}

func TestBlueGreenSettledTransitionReason(t *testing.T) {
	if got := blueGreenTransitionReason(v1alpha1.BlueGreenSettled); got != "blue/green routing is settled" {
		t.Fatalf("Settled transition reason = %q", got)
	}
}

func TestTopologyControlVerdictDistinguishesTransitionFromSteadyVisibleState(t *testing.T) {
	tests := []struct {
		name       string
		writer     WriterVerdict
		readers    ReaderVerdict
		readerSet  v1alpha1.ReaderSetStatus
		blueGreen  BlueGreenVerdict
		fallback   v1alpha1.FallbackStatus
		inProgress bool
	}{
		{name: "steady"},
		{name: "prepared blue green is observational", blueGreen: BlueGreenVerdict{Phase: v1alpha1.BlueGreenPrepared}},
		{name: "active fallback is steady routing", fallback: v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackActive}},
		{name: "fallback entering", fallback: v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackEntering}, inProgress: true},
		{name: "reader verification", readers: ReaderVerdict{Phase: v1alpha1.ReaderSetVerifying}, readerSet: v1alpha1.ReaderSetStatus{Phase: v1alpha1.ReaderSetVerifying}, inProgress: true},
		{name: "failover switching", writer: WriterVerdict{Phase: v1alpha1.FailoverSwitching}, inProgress: true},
		{name: "blue green holding", blueGreen: BlueGreenVerdict{OwnsWriter: true, Phase: v1alpha1.BlueGreenHolding}, inProgress: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.writer.Phase == "" {
				tt.writer.Phase = v1alpha1.FailoverStable
			}
			if tt.readerSet.Phase == "" {
				tt.readerSet.Phase = v1alpha1.ReaderSetStable
			}
			if tt.fallback.Phase == "" {
				tt.fallback.Phase = v1alpha1.FallbackInactive
			}
			got := selectTopologyTransition(tt.writer, tt.readers, tt.readerSet, tt.blueGreen, tt.fallback)
			if got.InProgress != tt.inProgress {
				t.Fatalf("topology control = %#v, want inProgress=%v", got, tt.inProgress)
			}
		})
	}
}

func TestPreparedBlueGreenDoesNotHideFailoverHeadline(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		// An available deployment is Prepared only; it does not own the
		// writer. A real corroborated failover must remain the headline.
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	d := decideSnapshot(s)
	if d.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("available deployment must remain prepared: %+v", d.Report.BlueGreen)
	}
	if d.Report.Transition.Scenario != v1alpha1.TransitionFailover || d.Report.Transition.Phase != string(v1alpha1.FailoverSwitching) {
		t.Fatalf("prepared blue/green hid failover headline: %+v", d.Report.Transition)
	}
}

func TestReaderFallbackStatusTransitions(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		// A fresh CR with no confirmed readers starts from the normal
		// reader-machine fallback, not a failover or blue/green path.
		s.Published.Reader = observe.RolePublished{}
		s.Discovery.Readers = nil
	})

	entering := decideSnapshot(s)
	if entering.Report.Fallback.Phase != v1alpha1.FallbackEntering || entering.Report.Fallback.TargetWriter != "db-1" {
		t.Fatalf("fallback entering = %+v", entering.Report.Fallback)
	}
	if entering.Report.Transition.Scenario != v1alpha1.TransitionReaderFallback || entering.Report.Transition.Phase != string(v1alpha1.FallbackEntering) {
		t.Fatalf("fallback headline = %+v", entering.Report.Transition)
	}
	if got := statusCondition(t, entering.Report, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionTrue || got.Reason != "FallbackEntering" {
		t.Fatalf("fallback entering condition = %+v", got)
	}

	// Once apply publishes the fallback payload, an otherwise unchanged
	// pass is Active. The status phase itself must not create a new desired
	// payload or rerun reader membership.
	s.Published.Reader = observe.RolePublished{Exists: true, Desired: entering.Reader.Desired}
	s.Resource.Status = entering.Report
	s.Now = s.Now.Add(time.Second)
	active := decideSnapshot(s)
	if active.Report.Fallback.Phase != v1alpha1.FallbackActive {
		t.Fatalf("fallback active = %+v", active.Report.Fallback)
	}
	if active.Report.Transition.Since == nil || !active.Report.Transition.Since.Time.Equal(s.Now) {
		t.Fatalf("active phase must have its own start time: %+v", active.Report.Transition)
	}

	// A monitor-confirmed reader joins through the normal reader machine.
	// The fallback writer leaves in the same publication: it is not reader
	// membership and must not linger behind the recovered reader.
	s.Discovery.Readers = []string{"db-0"}
	s.Monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	// The rejoin gates are not under test here; give db-0 its established
	// history so the fallback phase transition is what this pass shows.
	seedEstablishedHealth(&s)
	s.Now = s.Now.Add(time.Second)
	exiting := decideSnapshot(s)
	if exiting.Report.Fallback.Phase != v1alpha1.FallbackExiting {
		t.Fatalf("fallback exiting = %+v", exiting.Report.Fallback)
	}
	if got := exiting.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, []string{"db-0.abc.example"}) {
		t.Fatalf("fallback exit retained writer in reader hosts: %v", got)
	}
	if got := statusCondition(t, exiting.Report, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionFalse || got.Reason != "FallbackExiting" {
		t.Fatalf("fallback exiting condition = %+v", got)
	}

	// After the reader list is published, fallback is fully inactive.
	s.Published.Reader = observe.RolePublished{Exists: true, Desired: exiting.Reader.Desired}
	s.Resource.Status = exiting.Report
	s.Now = s.Now.Add(time.Second)
	inactive := decideSnapshot(s)
	if inactive.Report.Fallback.Phase != v1alpha1.FallbackInactive {
		t.Fatalf("fallback inactive = %+v", inactive.Report.Fallback)
	}
	if inactive.Report.Transition.Scenario != v1alpha1.TransitionReaderSet && inactive.Report.Transition.Scenario != v1alpha1.TransitionNone {
		t.Fatalf("normal reader removal may continue, but fallback must be gone: %+v", inactive.Report.Transition)
	}
}

func TestReaderFallbackRepairsMixedWriterAndReaderPayload(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-1.abc.example"}
		s.Discovery.Writer = "db-1"
		s.Discovery.Readers = []string{"db-0"}
		s.Monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS.Instances = map[string]observe.RDSInstance{
			"db-1": {Status: "deleting"},
		}
		s.Resource.Status.Topology.Writer = "db-1"
		s.Resource.Status.Topology.Readers = []string{"db-0"}
	})

	d := decideSnapshot(s)
	if got := d.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, []string{"db-0.abc.example"}) {
		t.Fatalf("mixed fallback payload was not repaired: %v", got)
	}
	if d.Report.Fallback.Phase != v1alpha1.FallbackExiting {
		t.Fatalf("mixed fallback cleanup phase = %s, want Exiting", d.Report.Fallback.Phase)
	}
	if len(d.Report.ReaderSet.Removed) != 0 {
		t.Fatalf("fallback writer is not reader membership: %+v", d.Report.ReaderSet)
	}
}

func TestReaderFallbackStatusUsesPublishedWriterWhenPublishIsSuppressed(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-1.abc.example"}
	})
	status := readerFallbackStatus(
		productionSnapshot(s),
		RoleTarget{},
		RoleTarget{Desired: contract.Desired{BackendHosts: []string{"db-2.abc.example"}}},
	)
	if status.Phase != v1alpha1.FallbackActive || status.TargetWriter != "db-1" {
		t.Fatalf("suppressed publish must retain the wire fallback: %+v", status)
	}
}

func TestEvidenceConflictConditionIsStableAcrossUnchangedPasses(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})
	first := decideSnapshot(s)
	if first.Report.Transition.Scenario != v1alpha1.TransitionNone {
		t.Fatalf("evidence conflict alone must not invent a transition: %+v", first.Report.Transition)
	}
	conflict := statusCondition(t, first.Report, v1alpha1.ConditionEvidenceConflict)
	if conflict.Status != metav1.ConditionTrue || conflict.Reason != "EvidenceConflict" || conflict.Message == "" {
		t.Fatalf("conflict condition = %+v", conflict)
	}

	// The condition remains observable, but preserving its display timestamp
	// prevents an unchanged conflict pass from writing status forever.
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	second := decideSnapshot(s)
	again := statusCondition(t, second.Report, v1alpha1.ConditionEvidenceConflict)
	if !again.LastTransitionTime.Time.Equal(conflict.LastTransitionTime.Time) {
		t.Fatalf("identical conflict changed LastTransitionTime: first=%s second=%s", conflict.LastTransitionTime, again.LastTransitionTime)
	}
}

func TestFailoverWindowIsNotNormalReaderFallback(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	d := decideSnapshot(s)
	if d.Report.Failover.Phase != v1alpha1.FailoverSwitching || d.Report.Fallback.Phase != v1alpha1.FallbackInactive {
		t.Fatalf("failover must not be reported as reader fallback: failover=%+v fallback=%+v", d.Report.Failover, d.Report.Fallback)
	}
}

func decideWriterOn(s scenarioSnapshot) WriterVerdict {
	syncLegacyObservation(&s)
	return decideWriter(productionSnapshot(s), decideEvidenceSnapshot(s), decideHealthSnapshot(s))
}

func TestWriterChangeSwitchesOnFirstLiveObservation(t *testing.T) {
	flip := func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	}

	s := writerSnapshot(flip)
	verdict := decideWriterOn(s)
	if !verdict.Target.Publish || verdict.Phase != v1alpha1.FailoverSwitching {
		t.Fatalf("the first proceedable live writer change must switch immediately: %+v", verdict)
	}
	desired := verdict.Target.Desired
	if desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("a writer move must pause-kill-reload-resume: %+v", desired)
	}
	if desired.BackendHosts[0] != "db-2.abc.example" || desired.DrainMillis != 1500 {
		t.Fatalf("switch payload = %+v", desired)
	}
	if verdict.OldWriter != "db-1" || verdict.NewWriter != "db-2" {
		t.Fatalf("old/new = %q/%q", verdict.OldWriter, verdict.NewWriter)
	}
	if !verdict.WindowOpen || verdict.SwitchedAt.IsZero() || verdict.CandidateWriter != "" {
		t.Fatalf("the switch must open one window without an initial candidate: %+v", verdict)
	}
}

func TestSoleReaderWaitsForNewerDiscoveryBeforeRemoval(t *testing.T) {
	failingSnapshot := func() scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			s.Published.Reader.Desired.BackendHosts = []string{"db-2.abc.example"}
			s.Discovery.Writer = "db-1"
			s.Discovery.Readers = nil
			s.Discovery.ObservedAt = s.Now.Add(-time.Second)
			s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "restart"}
			failingSince := metav1.NewTime(s.Now.Add(-defaultUnhealthyAfter))
			observedAt := metav1.NewTime(s.Now.Add(-100 * time.Millisecond))
			s.Resource.Status.Topology.Health["db-2"] = v1alpha1.InstanceHealthStatus{
				Phase:          v1alpha1.HealthHealthy,
				FailureStreak:  defaultUnhealthyThreshold - 1,
				FailingSince:   &failingSince,
				LastObservedAt: &observedAt,
			}
			s.Resource.Status.Topology.Readers = []string{"db-2"}
		})
	}

	s := failingSnapshot()

	healthSnapshot := s
	healthSnapshot.Monitor = s.SourceMonitor
	if status := decideHealthSnapshot(healthSnapshot).Status["db-2"]; status.Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("reader health must still record the threshold crossing: %+v", status)
	}
	decision := decideSnapshot(s)
	if decision.Reader.Publish && !reflect.DeepEqual(decision.Reader.Desired.BackendHosts, []string{"db-2.abc.example"}) {
		t.Fatalf("the sole reader must stay published until a newer live discovery: %+v", decision.Reader.Desired)
	}

	s.Resource.Status = decision.Report
	s.Now = s.Now.Add(3 * time.Second)
	s.Discovery.ObservedAt = s.Now
	next := decideSnapshot(s)
	if !next.Reader.Publish || !reflect.DeepEqual(next.Reader.Desired.BackendHosts, []string{"db-1.abc.example"}) {
		t.Fatalf("a newer unchanged topology must release the failed reader to writer fallback: %+v", next.Reader)
	}

	s = failingSnapshot()
	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(3 * time.Second)
	s.Discovery.Writer = "db-2"
	s.Discovery.Readers = []string{"db-1"}
	s.Discovery.ObservedAt = s.Now
	s.RDS.Writer = "db-2"
	s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	setMonitorLanesFromMerged(&s)
	promoted := decideSnapshot(s)
	if !promoted.Writer.Publish || promoted.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(promoted.Writer.Desired.BackendHosts, []string{"db-2.abc.example"}) {
		t.Fatalf("the promoted reader must become writer on the first newer discovery: %+v", promoted.Writer)
	}
	if promoted.Reader.Publish && !reflect.DeepEqual(promoted.Reader.Desired.BackendHosts, []string{"db-2.abc.example"}) {
		t.Fatalf("the promoted reader fallback must stay on the same wire: %+v", promoted.Reader.Desired)
	}
}

func TestOpenFailoverWindowNeverRetargetsFromLiveSQL(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Discovery.Writer = "db-1"
		s.Discovery.Readers = []string{"db-0", "db-2"}
		s.RDS.Writer = "db-1"
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	})

	verdict := decideWriterOn(s)
	if verdict.OldWriter != "db-1" || verdict.NewWriter != "db-2" || !verdict.WindowOpen {
		t.Fatalf("open window coordinates changed from live SQL: %+v", verdict)
	}
	if verdict.Target.Publish && verdict.Target.Desired.ApplyMode == contract.ApplyModeSwitch {
		t.Fatalf("open window emitted a second destructive switch: %+v", verdict.Target.Desired)
	}
	if verdict.Phase != v1alpha1.FailoverHeld || verdict.CandidateWriter != "" {
		t.Fatalf("the old writer must freeze the window as transition wobble, not become a chained candidate: %+v", verdict)
	}
}

func TestFailoverLoadsLegacyStableWindowAsSwitching(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverStable,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	})

	verdict := decideWriterOn(s)
	if verdict.Phase != v1alpha1.FailoverSwitching || !verdict.WindowOpen ||
		verdict.OldWriter != "db-1" || verdict.NewWriter != "db-2" {
		t.Fatalf("legacy Stable window did not resume as Switching: %+v", verdict)
	}
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-2.abc.example"}) {
		t.Fatalf("legacy window did not reissue its exact writer switch: %+v", verdict.Target)
	}
}

func TestFailoverRejectsIncompleteWindowFacts(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			SwitchedAt: &switchedAt,
		}
	})

	verdict := decideWriterOn(s)
	if verdict.WindowOpen || verdict.Phase != v1alpha1.FailoverStable ||
		verdict.OldWriter != "" || verdict.NewWriter != "" {
		t.Fatalf("incomplete window facts became an executable command: %+v", verdict)
	}
}

func TestFailoverExpiredRecoveryPhasesDoNotReplayRouting(t *testing.T) {
	for _, phase := range []v1alpha1.FailoverPhase{
		v1alpha1.FailoverSwitching,
		v1alpha1.FailoverWaiting,
		v1alpha1.FailoverSettling,
		v1alpha1.FailoverHeld,
	} {
		t.Run(string(phase), func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				switchedAt := metav1.NewTime(s.Now.Add(-failoverWindow - time.Second))
				s.Resource.Status.Failover = v1alpha1.FailoverStatus{
					Phase:      phase,
					OldWriter:  "db-1",
					NewWriter:  "db-2",
					SwitchedAt: &switchedAt,
				}
				s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
				s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
				s.Discovery.Writer = "db-2"
				s.Discovery.Readers = []string{"db-0"}
				s.RDS.Writer = "db-2"
				s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
				s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
			})

			decision := decideSnapshot(s)
			if decision.Report.Failover.Phase != v1alpha1.FailoverStable ||
				decision.Report.Failover.OldWriter != "" || decision.Report.Failover.NewWriter != "" ||
				decision.Report.Failover.SwitchedAt != nil {
				t.Fatalf("expired %s cursor remained executable: %+v", phase, decision.Report.Failover)
			}
			if decision.Writer.Desired.ApplyMode == contract.ApplyModeSwitch {
				t.Fatalf("expired %s cursor replayed a destructive writer command: %+v", phase, decision.Writer.Desired)
			}
		})
	}
}

func TestFailoverSettledWindowRechecksReaderAckBeforeClose(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverSettled,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		s.Published.Reader.Desired.DesiredGeneration = 7
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-1.abc.example"}
		s.Workloads.Reader.Pods = []observe.PodFact{
			{
				Name: "reader-0", Ready: true, HasAck: true,
				Ack: contract.Ack{AppliedGeneration: 7},
			},
			{
				Name: "reader-1", Ready: true, HasAck: true,
				Ack: contract.Ack{AppliedGeneration: 6},
			},
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0", "db-1"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	})

	partial := decideWriterOn(s)
	if partial.Phase != v1alpha1.FailoverSettling || !partial.WindowOpen ||
		partial.OldWriter != "db-1" || partial.NewWriter != "db-2" {
		t.Fatalf("partial reader ack closed the interrupted window: %+v", partial)
	}

	s.Workloads.Reader.Pods[1].Ack.AppliedGeneration = 7
	verdict := decideWriterOn(s)
	if verdict.Phase != v1alpha1.FailoverSettled || verdict.WindowOpen ||
		verdict.OldWriter != "" || verdict.NewWriter != "" || !verdict.SwitchedAt.IsZero() {
		t.Fatalf("acked interrupted close did not clear the window: %+v", verdict)
	}
}

func TestFailoverSettlingNeverReplaysADeletingOldWriter(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverSettling,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Writer:  "db-2",
			Instances: map[string]observe.RDSInstance{
				"db-1": {Status: "deleting", Endpoint: "db-1.abc.example", Port: 5432},
			},
		}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	})

	decision := decideSnapshot(s)
	if decision.Report.Failover.Phase != v1alpha1.FailoverWaiting ||
		!decision.Report.Failover.OldWriterDeleting {
		t.Fatalf("terminal deleting evidence did not stop the settling replay: %+v", decision.Report.Failover)
	}
	if got, want := decision.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("a deleting old writer re-entered reader routing: got=%v want=%v", got, want)
	}
}

func TestDeletingOldWriterNeverReentersReaderRouting(t *testing.T) {
	var switchedAt metav1.Time
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
		switchedAt = metav1.NewTime(s.Now.Add(-5 * time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-3",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-3"
		s.RDS.Instances = map[string]observe.RDSInstance{
			"db-3": {Status: "deleting", Endpoint: "db-3.abc.example", Port: 5432},
		}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		// A deleting Aurora instance can briefly answer read-only while it is
		// shutting down. That response must not qualify it for reader return.
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})

	waiting := decideSnapshot(s)
	if waiting.Report.Failover.Phase != v1alpha1.FailoverWaiting {
		t.Fatalf("deleting old writer must keep the window waiting: %+v", waiting.Report.Failover)
	}
	if !waiting.Report.Failover.OldWriterDeleting {
		t.Fatalf("deleting old writer was not latched: %+v", waiting.Report.Failover)
	}
	deletingConfirmed := false
	for _, event := range waiting.CheckpointEvents {
		if event.Summary == "old writer deleting confirmed" {
			deletingConfirmed = true
		}
	}
	if !deletingConfirmed {
		t.Fatalf("the deleting latch must log one confirmation event: %#v", waiting.CheckpointEvents)
	}
	if got, want := waiting.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("deleting old writer re-entered reader routing: got=%v want=%v", got, want)
	}

	// The RDS success pass is gone, but deleting is terminal for this exact
	// window. Later non-success observations and a healthy/read-only monitor
	// response must not make the old writer eligible again.
	continued := waiting
	for i, outcome := range []string{
		observe.RDSOutcomeBusy,
		observe.RDSOutcomeSkipped,
		observe.RDSOutcomeFailed,
		observe.RDSOutcomeTimeout,
	} {
		s.Resource.Status.Failover = continued.Report.Failover
		s.RDS.Outcome = outcome
		s.RDS.Writer = ""
		s.RDS.Instances = nil
		s.Now = switchedAt.Time.Add(time.Duration(10+i) * time.Second)
		continued = decideSnapshot(s)
		if continued.Report.Failover.Phase != v1alpha1.FailoverWaiting || !continued.Report.Failover.OldWriterDeleting {
			t.Fatalf("deleting latch did not survive RDS %s: %+v", outcome, continued.Report.Failover)
		}
		if got, want := continued.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
			t.Fatalf("RDS %s pass reintroduced deleting writer: got=%v want=%v", outcome, got, want)
		}
	}

	// At the fixed window expiry, ordinary reader control removes the promoted
	// writer in one final publish; the deleting old writer never appears.
	s.Resource.Status.Failover = continued.Report.Failover
	s.Now = switchedAt.Time.Add(failoverWindow)
	expired := decideSnapshot(s)
	if got, want := expired.Reader.Desired.BackendHosts, []string{"db-0.abc.example"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("expired deletion failover routing: got=%v want=%v", got, want)
	}
	if expired.Report.Failover.Phase != v1alpha1.FailoverStable {
		t.Fatalf("expired deletion failover phase = %s, want Stable", expired.Report.Failover.Phase)
	}
	if expired.Report.Failover.OldWriterDeleting {
		t.Fatalf("expired window retained deleting latch: %+v", expired.Report.Failover)
	}
}

func TestFailoverChecksOldWriterOnceAfterWriterConvergence(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:                 v1alpha1.FailoverWaiting,
			OldWriter:             "db-1",
			NewWriter:             "db-2",
			SwitchedAt:            &switchedAt,
			OldWriterCheckPending: true,
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0", "db-1"}
		s.RDS.Outcome = observe.RDSOutcomeSuccess
		s.RDS.Writer = "db-2"
		s.RDS.Instances = map[string]observe.RDSInstance{
			"db-1": {Status: "available", Endpoint: "db-1.abc.example", Port: 5432},
		}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})

	requested := decideSnapshot(s)
	if requested.Observation.RDSImmediate.Scope != observe.RDSImmediateCore {
		t.Fatalf("failover immediate scope = %v, want Core", requested.Observation.RDSImmediate.Scope)
	}
	if !requested.Report.Failover.OldWriterCheckPending || requested.Report.Failover.Phase != v1alpha1.FailoverWaiting {
		t.Fatalf("writer check was not held for the next pass: %+v", requested.Report.Failover)
	}
	if got, want := requested.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("request pass changed reader routing: got=%v want=%v", got, want)
	}

	s.Resource.Status = requested.Report
	s.Trigger.RDSImmediate = observe.RDSImmediateCore
	s.RDS = observe.RDSObservation{
		Immediate: true,
		Outcome:   observe.RDSOutcomeSuccess,
		Writer:    "db-2",
		Instances: map[string]observe.RDSInstance{
			"db-1": {Status: "deleting", Endpoint: "db-1.abc.example", Port: 5432},
		},
	}
	blocked := decideSnapshot(s)
	if !blocked.Report.Failover.OldWriterDeleting || blocked.Report.Failover.OldWriterCheckPending {
		t.Fatalf("deleting result did not finish the one-shot check: %+v", blocked.Report.Failover)
	}
	if blocked.Observation.RDSImmediate.Scope != observe.RDSImmediateNone {
		t.Fatalf("consumed check requested another immediate observation: %+v", blocked.Observation.RDSImmediate)
	}
	if got, want := blocked.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("deleting old writer changed reader routing: got=%v want=%v", got, want)
	}
}

func TestFailoverImmediateUnavailableFallsBackToMonitor(t *testing.T) {
	for _, outcome := range []string{
		observe.RDSOutcomeBusy,
		observe.RDSOutcomeSkipped,
		observe.RDSOutcomeFailed,
		observe.RDSOutcomeTimeout,
	} {
		t.Run(outcome, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
				s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
				s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
				switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
				s.Resource.Status.Failover = v1alpha1.FailoverStatus{
					Phase:                 v1alpha1.FailoverWaiting,
					OldWriter:             "db-1",
					NewWriter:             "db-2",
					SwitchedAt:            &switchedAt,
					OldWriterCheckPending: true,
				}
				s.Discovery.Writer = "db-2"
				s.Discovery.Readers = []string{"db-0", "db-1"}
				s.Trigger.RDSImmediate = observe.RDSImmediateCore
				s.RDS = observe.RDSObservation{Immediate: true, Outcome: outcome}
				s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
			})

			decision := decideSnapshot(s)
			if decision.Report.Failover.OldWriterCheckPending || decision.Report.Failover.OldWriterDeleting {
				t.Fatalf("unavailable immediate result changed durable check state: %+v", decision.Report.Failover)
			}
			if decision.Report.Failover.Phase != v1alpha1.FailoverSettling {
				t.Fatalf("unavailable immediate result blocked monitor recovery: %+v", decision.Report.Failover)
			}
			if decision.Observation.RDSImmediate.Scope != observe.RDSImmediateNone {
				t.Fatalf("unavailable immediate result requested a retry: %+v", decision.Observation.RDSImmediate)
			}
		})
	}
}

func TestOpenFailoverWindowRequiresRepeatedThirdWriterBeforeSuperseding(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		previousDiscoveryAt := metav1.NewTime(s.Now.Add(-500 * time.Millisecond))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:             v1alpha1.FailoverWaiting,
			OldWriter:         "db-1",
			NewWriter:         "db-2",
			SwitchedAt:        &switchedAt,
			OldWriterDeleting: true,
		}
		s.Resource.Status.Topology.Writer = "db-2"
		s.Resource.Status.Topology.Confidence = ConfidenceConfirmed
		s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
			Writer:     "db-2",
			Readers:    []string{"db-0"},
			Endpoints:  copyNameMap(s.Discovery.Endpoints),
			Port:       5432,
			ObservedAt: &previousDiscoveryAt,
		}
		s.Discovery.Writer = "db-3"
		s.Discovery.Readers = []string{"db-0", "db-2"}
		s.Discovery.ObservedAt = s.Now
		s.RDS.Writer = "db-3"
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true}
	})

	first := decideWriterOn(s)
	if first.Target.Publish || first.Phase != v1alpha1.FailoverDetected {
		t.Fatalf("the first third-writer observation must freeze the open window: %+v", first)
	}
	if first.OldWriter != "db-1" || first.NewWriter != "db-2" || !first.WindowOpen {
		t.Fatalf("the first third-writer observation rewrote the committed window: %+v", first)
	}
	if !first.OldWriterDeleting {
		t.Fatalf("the candidate pass dropped the committed window deleting latch: %+v", first)
	}
	firstDecision := decideSnapshot(s)
	if got, want := firstDecision.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("the first third-writer observation changed reader routing: got=%v want=%v", got, want)
	}

	firstDiscoveryAt := metav1.NewTime(s.Discovery.ObservedAt)
	s.Resource.Status.Failover = failoverStatus(first)
	s.Resource.Status.Topology.Writer = "db-3"
	s.Resource.Status.Topology.Confidence = ConfidenceConfirmed
	s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer:     "db-3",
		Readers:    append([]string(nil), s.Discovery.Readers...),
		Endpoints:  copyNameMap(s.Discovery.Endpoints),
		Port:       5432,
		ObservedAt: &firstDiscoveryAt,
	}
	s.Now = s.Now.Add(time.Second)
	s.Discovery.ObservedAt = s.Now
	if candidate := confirmedOpenWindowCandidate(productionSnapshot(s), first); candidate != "db-3" {
		t.Fatalf("the first live vote was not recovered from the durable checkpoint: candidate=%q status=%+v", candidate, s.Resource.Status.Topology)
	}

	second := decideWriterOn(s)
	if !second.Target.Publish || second.Target.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("the repeated third writer must supersede with one destructive switch: %+v", second)
	}
	if second.OldWriter != "db-2" || second.NewWriter != "db-3" || !second.WindowOpen {
		t.Fatalf("the superseding window coordinates are wrong: %+v", second)
	}
	if second.OldWriterDeleting {
		t.Fatalf("the superseding window inherited the previous old-writer latch: %+v", second)
	}
}

func TestOpenFailoverWindowHoldsCachedThirdWriterAndCancelsOnLiveReturn(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		candidateAt := metav1.NewTime(s.Now.Add(-500 * time.Millisecond))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverDetected,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Resource.Status.Topology.Writer = "db-3"
		s.Resource.Status.Topology.Confidence = ConfidenceConfirmed
		s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
			Writer:     "db-3",
			Readers:    []string{"db-0", "db-2"},
			Endpoints:  copyNameMap(s.Discovery.Endpoints),
			Port:       5432,
			ObservedAt: &candidateAt,
		}
		s.Discovery.Writer = "db-3"
		s.Discovery.Readers = []string{"db-0", "db-2"}
		s.Discovery.Source = observe.DiscoverySourceCached
		s.Discovery.ObservedAt = candidateAt.Time
		s.RDS.Writer = "db-3"
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true}
	})

	cached := decideWriterOn(s)
	if cached.Target.Publish || cached.Phase != v1alpha1.FailoverDetected || cached.CandidateWriter != "db-3" {
		t.Fatalf("a cached pass must preserve confirmation wait without settling: %+v", cached)
	}

	s.Discovery.Source = observe.DiscoverySourceLive
	s.Discovery.Writer = "db-2"
	s.Discovery.ObservedAt = s.Now.Add(time.Second)
	s.RDS.Writer = "db-2"
	returned := decideWriterOn(s)
	if returned.CandidateWriter != "" || returned.OldWriter != "db-1" || returned.NewWriter != "db-2" {
		t.Fatalf("return to the committed writer must cancel only the chained candidate: %+v", returned)
	}
	if returned.Target.Desired.ApplyMode == contract.ApplyModeSwitch {
		t.Fatalf("return to the committed writer replayed a destructive switch: %+v", returned.Target.Desired)
	}
}

func TestWriterEndpointGapPreservesPublishedReaderCoordinate(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		delete(s.Discovery.Endpoints, "db-2")
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	decision := decideSnapshot(s)
	if decision.Writer.Publish || decision.Report.Failover.Phase != v1alpha1.FailoverHeld {
		t.Fatalf("writer change without a resolvable endpoint must hold: writer=%+v failover=%+v", decision.Writer, decision.Report.Failover)
	}
	if got := decision.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, []string{"db-0.abc.example", "db-2.abc.example"}) {
		t.Fatalf("candidate removed its published reader coordinate: %v", got)
	}
}

func TestObservationLanesKeepFailoverMonitorFasterThanPreparedSQL(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	})

	decision := decideSnapshot(s)
	if got := decision.Observation.Monitor.NotBefore.Sub(s.Now); got != tickWindow {
		t.Fatalf("monitor lane delay = %s, want %s", got, tickWindow)
	}
	if !decision.Observation.Discovery.NotBefore.IsZero() {
		t.Fatalf("canonical SQL keeps its steady cadence, no lane request: %+v", decision.Observation.Discovery)
	}
	if got := decision.Observation.TargetDiscovery.NotBefore.Sub(s.Now); got != 3*time.Second {
		t.Fatalf("target SQL lane delay = %s, want the steady discovery pace", got)
	}
}

func TestWriterSteadyRepublishesReload(t *testing.T) {
	s := writerSnapshot(nil)
	verdict := decideWriterOn(s)
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("steady writer republishes a plain reload (deduped by apply): %+v", verdict.Target)
	}
}

func TestWriterBootstrapIsNotFailover(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer = observe.RolePublished{}
	})

	verdict := decideWriterOn(s)
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("bootstrap must publish a plain reload: %+v", verdict.Target)
	}
	if verdict.Phase != v1alpha1.FailoverStable || verdict.NewWriter != "" {
		t.Fatalf("bootstrap must not create failover state: %+v", verdict)
	}
}

func TestCachedDiscoveryCannotCreateFailoverCandidate(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Source = observe.DiscoverySourceCached
		s.Discovery.Ran = false
		s.Discovery.Writer = "db-2"
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	verdict := decideWriterOn(s)
	if verdict.Phase != v1alpha1.FailoverStable || verdict.CandidateWriter != "" || verdict.Target.Publish {
		t.Fatalf("cached SQL continuity must not create a new failover fact: %+v", verdict)
	}
}

func TestWriterMissingEndpointForSameWriterIsNotFailover(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		delete(s.Discovery.Endpoints, "db-1")
		delete(s.RDS.Instances, "db-1")
	})

	verdict := decideWriterOn(s)
	if verdict.Phase != v1alpha1.FailoverStable || !verdict.Target.Publish {
		t.Fatalf("published same-writer coordinate must remain stable: %+v", verdict)
	}
}

func TestBlueGreenOwnershipWithoutWriterChangeDoesNotStartFailover(t *testing.T) {
	s := writerSnapshot(nil)
	verdict := chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), BlueGreenVerdict{OwnsWriter: true}, decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.FailoverStable || verdict.Target.Publish {
		t.Fatalf("blue/green ownership alone must not create failover state: %+v", verdict)
	}
}

func TestWriterRolloutConvergenceDoesNotStartFailover(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Workloads.Writer.Pods = []observe.PodFact{
			{
				Name:   "writer-old",
				Ready:  true,
				HasAck: true,
				Ack: contract.Ack{
					AppliedGeneration: s.Published.Writer.Desired.DesiredGeneration,
				},
			},
			{Name: "writer-new"},
		}
	})

	verdict := decideWriterOn(s)
	if verdict.Phase != v1alpha1.FailoverStable {
		t.Fatalf("same writer with a rolling Pod must remain Stable, got %+v", verdict)
	}
	if verdict.OldWriter != "" || verdict.NewWriter != "" || verdict.WindowOpen {
		t.Fatalf("workload convergence must not create failover state: %+v", verdict)
	}
}

func TestWriterChangeKeepsUnackedOneShotPayload(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeSwitch
		s.Published.Writer.Desired.DesiredGeneration = 7
		s.Workloads.Writer.Pods = []observe.PodFact{{Name: "writer-0", Ready: true}}
		// A second writer signal arrives before the prior one-shot is acked.
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-2"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})

	got := decideWriterOn(s)
	if !got.Target.Publish || got.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		len(got.Target.Desired.BackendHosts) != 1 || got.Target.Desired.BackendHosts[0] != "db-1.abc.example" {
		t.Fatalf("unacked writer one-shot must stay on the wire: %+v", got)
	}
	// The wire holds, but with no open failover window the phase reports
	// Stable: Switching belongs to an open window or a fresh publish only
	// (a replaced pod re-acking a spent one-shot must not flap the phase).
	if got.Phase != v1alpha1.FailoverStable {
		t.Fatalf("windowless pending one-shot phase = %q, want Stable", got.Phase)
	}
}

// A stale RDS writer is auxiliary evidence: current SQL plus a direct writable
// check switches without waiting for periodic RDS.
func TestStaleRDSWriterDoesNotBlockSQLFailover(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.RDS.Writer = "db-1"
		s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})
	verdict := decideWriterOn(s)
	if !verdict.Target.Publish || verdict.Phase != v1alpha1.FailoverSwitching || verdict.Target.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("stale RDS must not delay the SQL+monitor switch: %+v", verdict)
	}
}

func blueGreenView(status string) observe.BlueGreenObservation {
	targets := map[string]observe.RDSInstance{
		"db-1-green": {Endpoint: "db-1-green.abc.example", Port: 5432, DBI: "db-GRN1", Status: "available"},
	}
	return observe.BlueGreenObservation{
		DeploymentIdentifier: "bgd-test-1",
		Checked:              true,
		Exists:               true,
		Status:               status,
		Relations: []observe.BlueGreenRelation{{
			SourceName: "db-1", TargetName: "db-1-green", Status: "AVAILABLE",
		}},
		TargetWriter:  "db-1-green",
		TargetMembers: targets,
	}
}

func setTargetDiscovery(s *scenarioSnapshot, deploymentIdentifier, writer string, readers []string, endpoints map[string]string) {
	observedAt := metav1.NewTime(s.Now.Add(-time.Second))
	port := int32(5432)
	if s.Resource != nil && s.Resource.Spec.Discovery.Port > 0 {
		port = s.Resource.Spec.Discovery.Port
	}
	copyEndpoints := func() map[string]string {
		out := make(map[string]string, len(endpoints))
		for name, endpoint := range endpoints {
			out[name] = endpoint
		}
		return out
	}
	s.Resource.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: deploymentIdentifier,
		Writer:               writer,
		Readers:              append([]string(nil), readers...),
		Endpoints:            copyEndpoints(),
		Port:                 port,
		ObservedAt:           &observedAt,
	}
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{
		Ran:                  true,
		Source:               observe.DiscoverySourceCached,
		ObservedAt:           observedAt.Time,
		DeploymentIdentifier: deploymentIdentifier,
		Writer:               writer,
		Readers:              append([]string(nil), readers...),
		Endpoints:            copyEndpoints(),
		Port:                 port,
	}
	setMonitorLanesFromMerged(s)
}

// setMonitorLanesFromMerged keeps older fixtures aligned with the runtime
// observer, which retains source and target checks before merging them.
func setMonitorLanesFromMerged(s *scenarioSnapshot) {
	if !s.Monitor.Ran {
		s.SourceMonitor = observe.MonitorObservation{}
		s.BlueGreenTargetMonitor = observe.MonitorObservation{}
		return
	}
	canonical := observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
	for name, endpoint := range s.Discovery.Endpoints {
		if check, ok := s.Monitor.Hosts[name]; ok {
			check = completeFixtureHostCheck(name, endpoint, s.Discovery.Port, check)
			canonical.Hosts[name] = check
		}
	}
	target := observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
	for name, endpoint := range s.BlueGreenTargetDiscovery.Endpoints {
		if check, ok := s.Monitor.Hosts[name]; ok {
			check = completeFixtureHostCheck(name, endpoint, s.BlueGreenTargetDiscovery.Port, check)
			target.Hosts[name] = check
		}
	}
	s.SourceMonitor = canonical
	s.BlueGreenTargetMonitor = target
}

func completeFixtureHostCheck(name, endpoint string, port int32, check observe.HostCheck) observe.HostCheck {
	if check.Identity == "" {
		check.Identity = name
	}
	if check.Port == 0 {
		check.Port = port
	}
	if check.Reachable && check.Address == "" {
		check.Address = endpoint
		check.AddressVerified = true
	}
	return check
}

func setTargetDiscoveryFromView(s *scenarioSnapshot, view observe.BlueGreenObservation) {
	readers := make([]string, 0, len(view.TargetMembers))
	endpoints := make(map[string]string, len(view.TargetMembers))
	for name, member := range view.TargetMembers {
		endpoints[name] = member.Endpoint
		if name != view.TargetWriter {
			readers = append(readers, name)
		}
	}
	sort.Strings(readers)
	setTargetDiscovery(s, view.DeploymentIdentifier, view.TargetWriter, readers, endpoints)
}

func TestBlueGreenRoleGroupsUseTargetSQLNotRDSRoles(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView(blueGreenInProgress)
		view.TargetWriter = "rds-writer"
		view.TargetMembers = map[string]observe.RDSInstance{
			"rds-writer": {Endpoint: "rds-writer.example", Port: 5432, DBI: "rds-writer-dbi"},
			"sql-writer": {Endpoint: "sql-writer.example", Port: 5432, DBI: "sql-writer-dbi"},
			"sql-reader": {Endpoint: "sql-reader.example", Port: 5432, DBI: "sql-reader-dbi"},
		}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["rds-writer"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["sql-writer"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.Monitor.Hosts["sql-reader"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	})
	setTargetDiscovery(&s, "bgd-test-1", "sql-writer", []string{"sql-reader"}, map[string]string{
		"sql-writer": "sql-writer.example",
		"sql-reader": "sql-reader.example",
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.RoleGroups.Writer.Green, []string{"sql-writer"}) ||
		!reflect.DeepEqual(verdict.RoleGroups.Reader.Green, []string{"sql-reader"}) {
		t.Fatalf("Green role groups must follow target SQL, not RDS: %+v", verdict.RoleGroups)
	}
	if !verdict.Target.Publish || !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"sql-writer.example"}) {
		t.Fatalf("initial writer target must use target SQL writer: %+v", verdict.Target)
	}
}

func TestBlueGreenMonitorCannotReselectTargetSQLWriter(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView(blueGreenInProgress)
		view.TargetMembers["db-2-green"] = observe.RDSInstance{Endpoint: "db-2-green.example", Port: 5432, DBI: "db-GRN2"}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})
	setTargetDiscovery(&s, "bgd-test-1", "db-1-green", []string{"db-2-green"}, map[string]string{
		"db-1-green": "db-1-green.abc.example",
		"db-2-green": "db-2-green.example",
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.RolesCertain || !reflect.DeepEqual(verdict.RoleGroups.Writer.Green, []string{"db-1-green"}) {
		t.Fatalf("monitor must veto the SQL role mismatch without selecting another writer: %+v", verdict)
	}
	if verdict.Target.Publish {
		t.Fatalf("a target SQL writer contradicted by monitor must hold the initial publish: %+v", verdict.Target)
	}
}

func TestBlueGreenRDSMembersCannotReplaceMissingTargetSQL(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
	})
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{}
	s.Resource.Status.BlueGreen.TargetDiscovery = nil

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.RolesCertain || len(verdict.RoleGroups.Writer.Green) != 0 || verdict.Target.Publish {
		t.Fatalf("RDS target roles must not replace missing target SQL: %+v", verdict)
	}
}

func TestBlueGreenCommittedWriterWobbleHoldsWire(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView(blueGreenInProgress)
		view.TargetMembers["db-2-green"] = observe.RDSInstance{Endpoint: "db-2-green.example", Port: 5432, DBI: "db-GRN2"}
		s.RDS.BlueGreen = view
		openWindow(s, "db-1-green.abc.example")
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
		s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true}
	})
	setTargetDiscovery(&s, "bgd-test-1", "db-2-green", []string{"db-1-green"}, map[string]string{
		"db-1-green": "db-1-green.abc.example",
		"db-2-green": "db-2-green.example",
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Target.Desired.ApplyMode == contract.ApplyModeSwitch || verdict.Committed != "db-1-green.abc.example" {
		t.Fatalf("SQL role wobble while committed writer is healthy must hold the wire: %+v", verdict)
	}
	if verdict.Target.Publish && !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("role wobble changed the committed writer host: %+v", verdict.Target)
	}
}

func TestBlueGreenTargetWriterFailoverRetargetsOnceAndSuppressesOrdinaryFailover(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	previousSwitch := metav1.NewTime(s.Now.Add(-30 * time.Second))
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSettling
	s.Resource.Status.BlueGreen.SwitchedAt = &previousSwitch
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	s.BlueGreenTargetDiscovery.Writer = "green-reader"
	s.BlueGreenTargetDiscovery.Readers = []string{"green-writer"}
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	s.BlueGreenTargetMonitor.Hosts["green-reader"] = observe.HostCheck{
		Reachable: true, Identity: "green-reader",
		Address: "10.0.1.10", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	first := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if first.Phase != v1alpha1.BlueGreenSettling || !first.SwitchedAt.Equal(previousSwitch.Time) ||
		!reflect.DeepEqual(first.Target.Desired, s.Published.Writer.Desired) {
		t.Fatalf("the first target role vote must preserve the serving episode: %+v", first)
	}
	s.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, first)
	s.Now = s.Now.Add(2 * time.Second)
	evidence := decideEvidenceSnapshot(s)
	health := decideHealthSnapshot(s)
	blueGreen := decideBlueGreenSnapshot(s, evidence, health)
	if !blueGreen.Target.Publish || blueGreen.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(blueGreen.Target.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("confirmed target-side writer failure must publish one Blue/Green retarget: %+v", blueGreen)
	}
	if blueGreen.Phase != v1alpha1.BlueGreenSwitchingResume || !blueGreen.SwitchedAt.Equal(previousSwitch.Time) {
		t.Fatalf("a target-side failover must checkpoint a replayable one-shot without extending the window: %+v", blueGreen)
	}
	checkpointOnly := s
	checkpointOnly.Resource = s.Resource.DeepCopy()
	checkpointOnly.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, blueGreen)
	checkpointOnly.Now = s.Now.Add(100 * time.Millisecond)
	replayed := decideBlueGreenSnapshot(checkpointOnly, decideEvidenceSnapshot(checkpointOnly), decideHealthSnapshot(checkpointOnly))
	if replayed.Phase != v1alpha1.BlueGreenSwitchingResume || replayed.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(replayed.Target.Desired.BackendHosts, []string{"10.0.1.10"}) || !replayed.SwitchedAt.Equal(previousSwitch.Time) {
		t.Fatalf("a checkpointed target-side failover must replay the same one-shot: %+v", replayed)
	}
	writer := chooseWriter(productionSnapshot(s), evidence, blueGreen, health)
	if writer.Phase != v1alpha1.FailoverStable || writer.Target.Publish || !writer.Suppressed {
		t.Fatalf("ordinary failover must remain suppressed: %+v", writer)
	}

	// Model apply without an agent ack. The same one-shot payload must remain
	// on the wire, so apply dedup cannot create a second destructive generation.
	s.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, blueGreen)
	s.Published.Writer = observe.RolePublished{Exists: true, Desired: blueGreen.Target.Desired}
	s.Published.Writer.Desired.ContractVersion = 1
	s.Published.Writer.Desired.DesiredGeneration = 2
	s.Now = s.Now.Add(100 * time.Millisecond)
	pending := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(pending.Target.Desired, s.Published.Writer.Desired) || pending.Target.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("unacked target-side retarget must keep the exact one-shot payload: %+v", pending.Target.Desired)
	}
	pendingWriter := chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), pending, decideHealthSnapshot(s))
	if pendingWriter.Phase != v1alpha1.FailoverStable || pendingWriter.Target.Publish || !pendingWriter.Suppressed {
		t.Fatalf("ordinary failover must stay silent while the target one-shot is pending: %+v", pendingWriter)
	}

	// Once every writer Pod acknowledges that generation, the window may only
	// normalize the same coordinate to reload.
	writerPods(&s, s.Published.Writer.Desired.DesiredGeneration)
	acked := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if acked.Target.Desired.ApplyMode != contract.ApplyModeReload ||
		!reflect.DeepEqual(acked.Target.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("acked target-side retarget must normalize without another switch: %+v", acked.Target.Desired)
	}
}

func TestBlueGreenRoleGroupsUseCurrentRolesNotRelations(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0", "db-1"}
		s.Discovery.Endpoints = map[string]string{
			"db-0": "db-0.abc.example",
			"db-1": "db-1.abc.example",
			"db-2": "db-2.abc.example",
		}
		s.RDS.Writer = "db-2"
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-1.abc.example"}

		s.RDS.BlueGreen = observe.BlueGreenObservation{
			DeploymentIdentifier: "bgd-live-shape",
			Checked:              true,
			Exists:               true,
			Status:               blueGreenInProgress,
			Relations: []observe.BlueGreenRelation{
				{SourceName: "db-0", TargetName: "g-0", Status: "AVAILABLE"},
				{SourceName: "db-1", TargetName: "g-1", Status: "AVAILABLE"},
				// The Blue writer's AWS counterpart is a Green reader.
				{SourceName: "db-2", TargetName: "g-2", Status: "AVAILABLE"},
				// The actual Green writer has no source counterpart.
				{TargetName: "g-3", Status: "MISSING_SOURCE"},
			},
			TargetWriter: "g-3",
			TargetMembers: map[string]observe.RDSInstance{
				"g-0": {Endpoint: "g-0.example", Port: 5432, DBI: "g-0-dbi"},
				"g-1": {Endpoint: "g-1.example", Port: 5432, DBI: "g-1-dbi"},
				"g-2": {Endpoint: "g-2.example", Port: 5432, DBI: "g-2-dbi"},
				"g-3": {Endpoint: "g-3.example", Port: 5432, DBI: "g-3-dbi"},
			},
		}
		s.Monitor.Hosts = map[string]observe.HostCheck{
			"db-2": {Reachable: true},
			"g-0":  {Reachable: true, ReadOnly: true, InRecovery: true},
			"g-1":  {Reachable: true, ReadOnly: true, InRecovery: true},
			"g-2":  {Reachable: true, ReadOnly: true, InRecovery: true},
			"g-3":  {Reachable: true, ReadOnly: true},
		}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.RoleGroups.Writer.Blue, []string{"db-2"}) ||
		!reflect.DeepEqual(verdict.RoleGroups.Writer.Green, []string{"g-3"}) {
		t.Fatalf("writer group must follow current roles, not AWS relations: %+v", verdict.RoleGroups.Writer)
	}
	if !reflect.DeepEqual(verdict.RoleGroups.Reader.Blue, []string{"db-0", "db-1"}) ||
		!reflect.DeepEqual(verdict.RoleGroups.Reader.Green, []string{"g-0", "g-1", "g-2"}) {
		t.Fatalf("reader group must include every healthy target reader: %+v", verdict.RoleGroups.Reader)
	}
	if !verdict.Target.Publish || !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"g-3.example"}) {
		t.Fatalf("target-only Green writer must receive the writer jump: %+v", verdict.Target)
	}
	if !verdict.Reader.Publish || !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"g-0.example", "g-1.example", "g-2.example"}) {
		t.Fatalf("unequal-cardinality Green reader group must receive one reader jump: %+v", verdict.Reader)
	}
}

func TestBlueGreenRoleGroupsIncludeTargetOnlyHealthyReader(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView(blueGreenInProgress)
		view.TargetMembers["target-only-reader"] = observe.RDSInstance{
			Endpoint: "target-only-reader.example", Port: 5432, DBI: "target-only-reader-dbi",
		}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["target-only-reader"] = observe.HostCheck{
			Reachable: true, ReadOnly: true, InRecovery: true,
		}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.RoleGroups.Reader.Green, []string{"target-only-reader"}) {
		t.Fatalf("a healthy target-only member must join the Green reader group: %+v", verdict.RoleGroups.Reader)
	}
	if !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"target-only-reader.example"}) {
		t.Fatalf("the target-only reader must receive traffic on the initial jump: %+v", verdict.Reader.Desired)
	}
}

func TestBlueGreenFreshMonitorVetoesButCannotOverrideTargetSQLWriterRole(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView(blueGreenInProgress)
		view.TargetMembers["db-2-green"] = observe.RDSInstance{
			Endpoint: "db-2-green.example", Port: 5432, DBI: "db-GRN2",
		}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.RolesCertain || !reflect.DeepEqual(verdict.RoleGroups.Writer.Green, []string{"db-1-green"}) {
		t.Fatalf("monitor role mismatch must veto the SQL writer without selecting another writer: %+v", verdict)
	}
	if verdict.Target.Publish {
		t.Fatalf("a role mismatch must block the destructive target publish: %+v", verdict.Target)
	}
}

func TestBlueGreenAmbiguousTargetRoleBlocksDestructivePublish(t *testing.T) {
	build := func(committed bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			view := blueGreenView(blueGreenInProgress)
			view.TargetMembers["db-2-green"] = observe.RDSInstance{
				Endpoint: "db-2-green.example", Port: 5432, DBI: "db-GRN2",
			}
			s.RDS.BlueGreen = view
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
			s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
			if committed {
				openWindow(s, "db-1-green.abc.example")
			}
		})
	}

	before := build(false)
	blocked := decideBlueGreenSnapshot(before, decideEvidenceSnapshot(before), decideHealthSnapshot(before))
	if blocked.RolesCertain || blocked.Target.Publish || blocked.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("two non-recovery targets must hold before commit: %+v", blocked)
	}

	after := build(true)
	held := decideBlueGreenSnapshot(after, decideEvidenceSnapshot(after), decideHealthSnapshot(after))
	if held.RolesCertain || held.Target.Desired.ApplyMode != contract.ApplyModeReload ||
		!reflect.DeepEqual(held.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("a post-commit role wobble must keep the committed coordinate without another destructive publish: %+v", held)
	}
}

func TestBlueGreenCompletedDeploymentIdentifierDoesNotReopen(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase:                             v1alpha1.BlueGreenCompleted,
			DeploymentIdentifier:              "bgd-test-1",
			LastCompletedDeploymentIdentifier: "bgd-test-1",
		}
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenCompleted || verdict.Tick != 0 || verdict.OwnsWriter {
		t.Fatalf("the completed deployment must stay latched: %+v", verdict)
	}
}

// Deleting the completed deployment must close its durable window record:
// a conclusive live absence leaves only the completion latch, so the stale
// coordinates stop being reported and probed. A cached or stale-present
// view must NOT close it — the latch keeps protecting against those.
func TestBlueGreenDeletedCompletedDeploymentClosesWindowRecord(t *testing.T) {
	build := func(view observe.BlueGreenObservation) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			now := metav1.NewTime(s.Now)
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				Phase:                             v1alpha1.BlueGreenCompleted,
				DeploymentIdentifier:              "bgd-test-1",
				LastCompletedDeploymentIdentifier: "bgd-test-1",
				Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
					Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-1",
					DeploymentIdentifier: "bgd-test-1",
					Endpoint:             "db-1.abc.example", Port: 5432,
					Address: "10.0.0.20", ActiveCoordinate: "10.0.0.20",
					CoordinatePhase:  v1alpha1.BlueGreenCoordinateIPVerified,
					IdentityVerified: true,
					MemberHealth:     v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, LastObservedAt: &now},
				}}},
			}
			// The durable cache still carries the deployment from the prior pass.
			s.Resource.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
				DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_COMPLETED",
			}
			s.RDS.BlueGreen = view
		})
	}

	// A conclusive absence closes the record. The cached form counts too:
	// control consumes RDS through the central worker's cache, and that
	// cache records an absence only from a live checked pass.
	for name, view := range map[string]observe.BlueGreenObservation{
		"live absence":   {Checked: true},
		"cached absence": {Checked: true, FromCache: true, Exists: false},
	} {
		closed := decideBlueGreenSnapshot(build(view), EvidenceVerdict{}, HealthVerdict{})
		if closed.Phase != "" || closed.DeploymentIdentifier != "" || closed.Coordinates != nil {
			t.Fatalf("%s: a deleted completed deployment must close the window record: %+v", name, closed)
		}
		if closed.LastCompletedDeploymentIdentifier != "bgd-test-1" {
			t.Fatalf("%s: the completion latch must survive the close: %+v", name, closed)
		}
	}

	// Latched protections stay: a stale present view and an error pass keep Completed.
	for name, view := range map[string]observe.BlueGreenObservation{
		"stale present": {Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_COMPLETED"},
		"error pass":    {Err: "throttled"},
	} {
		kept := decideBlueGreenSnapshot(build(view), EvidenceVerdict{}, HealthVerdict{})
		if kept.Phase != v1alpha1.BlueGreenCompleted {
			t.Fatalf("%s must keep the completed latch: %+v", name, kept)
		}
	}
}

func TestBlueGreenDifferentDeploymentIdentifierOpensPrepared(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase:                             v1alpha1.BlueGreenCompleted,
			DeploymentIdentifier:              "bgd-old",
			LastCompletedDeploymentIdentifier: "bgd-old",
		}
		view := blueGreenView("AVAILABLE")
		view.DeploymentIdentifier = "bgd-new"
		s.RDS.BlueGreen = view
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenPrepared || verdict.DeploymentIdentifier != "bgd-new" {
		t.Fatalf("a different deployment must open Prepared: %+v", verdict)
	}
}

func TestBlueGreenNewDeploymentClearsPriorDeploymentFactsBeforeWatchPass(t *testing.T) {
	oldObserved := metav1.NewTime(time.Unix(1752300000, 0))
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase:                             v1alpha1.BlueGreenCompleted,
			DeploymentIdentifier:              "bgd-old",
			LastCompletedDeploymentIdentifier: "bgd-old",
			MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
				State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted, ObservedAt: &oldObserved,
			},
			TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
				DeploymentIdentifier: "bgd-old", Writer: "old-green",
				Endpoints: map[string]string{"old-green": "old-green.example"}, Port: 5432, ObservedAt: &oldObserved,
			},
		}
		view := blueGreenView("AVAILABLE")
		view.DeploymentIdentifier = "bgd-new"
		s.RDS.BlueGreen = view
		// The observation completed for the previous deployment before the new
		// RDS identity arrived. It must not be re-tagged as bgd-new.
		s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{
			Ran: true, Source: observe.DiscoverySourceLive, DeploymentIdentifier: "bgd-old",
			Writer: "old-green", Endpoints: map[string]string{"old-green": "old-green.example"}, Port: 5432,
		}
	})

	first := decideSnapshot(s)
	if first.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("first pass phase = %s, want Prepared", first.Report.BlueGreen.Phase)
	}
	reported := first.Report.BlueGreen
	if reported.DeploymentIdentifier != "bgd-new" || reported.MetadataFunc != nil || reported.TargetDiscovery != nil {
		t.Fatalf("new deployment inherited old subordinate facts: %+v", reported)
	}

	// Reproduce the watch-only pass that followed the first status write in
	// production. No live metadata function result is available in this pass.
	s.Resource.Status.BlueGreen = reported
	s.Discovery = observe.DiscoveryObservation{Source: observe.DiscoverySourceCached}
	second := decideSnapshot(s)
	if second.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared || second.Report.BlueGreen.DeploymentIdentifier != "bgd-new" {
		t.Fatalf("watch pass reused old completion: %+v", second.Report.BlueGreen)
	}
}

func TestBlueGreenNewDeploymentDoesNotRepeatUnsupportedEvent(t *testing.T) {
	unsupported := false
	observedAt := metav1.NewTime(time.Unix(1752300000, 0))
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
				Supported:  &unsupported,
				ObservedAt: &observedAt,
			},
		}
		view := blueGreenView("AVAILABLE")
		view.DeploymentIdentifier = "bgd-new"
		s.RDS.BlueGreen = view
		s.MetadataFunc = nil
	})

	prepared := decideSnapshot(s)
	metadata := prepared.Report.BlueGreen.MetadataFunc
	if metadata == nil || metadata.Supported == nil || *metadata.Supported ||
		metadata.DeploymentIdentifier != "" || metadata.State != "" {
		t.Fatalf("a deployment boundary must retain only the prior capability display: %+v", metadata)
	}
	for _, event := range prepared.Events {
		if strings.HasPrefix(event.Summary, "metadataFunc state changed:") {
			t.Fatalf("retaining the same unsupported capability must not emit another state change: %+v", event)
		}
	}

	s.Resource.Status = prepared.Report
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	checked := decideSnapshot(s)
	metadata = checked.Report.BlueGreen.MetadataFunc
	if metadata == nil || metadata.Supported == nil || *metadata.Supported ||
		metadata.DeploymentIdentifier != "bgd-new" {
		t.Fatalf("the new deployment's own check must replace the display-only capability: %+v", metadata)
	}
	for _, event := range checked.Events {
		if strings.HasPrefix(event.Summary, "metadataFunc state changed:") {
			t.Fatalf("Unsupported -> Unsupported is not a state change: %+v", event)
		}
	}
}

func TestBlueGreenRepairsMixedDeploymentScope(t *testing.T) {
	oldObserved := metav1.NewTime(time.Unix(1752300000, 0))
	s := writerSnapshot(func(s *scenarioSnapshot) {
		// Reproduce the live corrupt state: the RDS deployment identity advanced,
		// but every subordinate lifecycle fact still belongs to the deployment
		// recorded by LastCompletedDeploymentIdentifier.
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase:                             v1alpha1.BlueGreenCompleted,
			DeploymentIdentifier:              "bgd-new",
			LastCompletedDeploymentIdentifier: "bgd-old",
			MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
				State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted, ObservedAt: &oldObserved,
			},
			TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
				DeploymentIdentifier: "bgd-old", Writer: "old-green",
				Endpoints: map[string]string{"old-green": "old-green.example"}, Port: 5432, ObservedAt: &oldObserved,
			},
		}
		view := blueGreenView("AVAILABLE")
		view.DeploymentIdentifier = "bgd-new"
		s.RDS.BlueGreen = view
		s.MetadataFunc = &observe.MetadataFuncCheck{
			Checked: true, Capable: true, Status: blueGreenCompleted,
		}
	})
	// writerSnapshot normally seeds target SQL from the RDS test fixture. The
	// live failure never started target discovery, so retain only the stale
	// previous-deployment checkpoint here.
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{}
	s.Resource.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: "bgd-old", Writer: "old-green",
		Endpoints: map[string]string{"old-green": "old-green.example"}, Port: 5432, ObservedAt: &oldObserved,
	}

	decision := decideSnapshot(s)
	if decision.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared ||
		decision.Report.BlueGreen.DeploymentIdentifier != "bgd-new" ||
		decision.Observation.TargetDiscovery.NotBefore.IsZero() {
		t.Fatalf("mixed deployment scope must restart Prepared observation: %+v", decision.Report.BlueGreen)
	}
	reported := decision.Report.BlueGreen
	if reported.DeploymentIdentifier != "bgd-new" || reported.LastCompletedDeploymentIdentifier != "bgd-old" ||
		reported.MetadataFunc != nil || reported.TargetDiscovery != nil {
		t.Fatalf("mixed deployment scope retained subordinate facts: %+v", reported)
	}
}

func TestBlueGreenTerminalDeploymentDoesNotOpenPrepared(t *testing.T) {
	for _, status := range []string{blueGreenCompleted, blueGreenFailed} {
		t.Run(status, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				s.RDS.BlueGreen = blueGreenView(status)
			})
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.Phase == v1alpha1.BlueGreenPrepared {
				t.Fatalf("terminal deployment must not open Prepared: %+v", verdict)
			}
		})
	}
}

func TestBlueGreenWriterHealthNeverRequestsImmediate(t *testing.T) {
	now := time.Unix(1752300000, 0)
	unhealthy := v1alpha1.InstanceHealthStatus{
		Phase:          v1alpha1.HealthUnhealthy,
		LastObservedAt: &metav1.Time{Time: now},
	}
	healthy := v1alpha1.InstanceHealthStatus{
		Phase:          v1alpha1.HealthHealthy,
		LastObservedAt: &metav1.Time{Time: now},
	}

	for _, supported := range []bool{false, true} {
		name := "unsupported metadata"
		if supported {
			name = "supported metadata"
		}
		t.Run(name, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				s.Now = now
				s.RDS.BlueGreen = blueGreenView("AVAILABLE")
				s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
					Phase:                v1alpha1.BlueGreenPrepared,
					DeploymentIdentifier: "bgd-test-1",
					MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
						DeploymentIdentifier: "bgd-test-1",
						Supported:            &supported,
					},
				}
				s.Resource.Status.Topology.Health["db-1"] = healthy
			})
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), HealthVerdict{
				Status: map[string]v1alpha1.InstanceHealthStatus{"db-1": unhealthy},
			})
			if verdict.Phase != v1alpha1.BlueGreenPrepared || verdict.Suspected ||
				verdict.Observation.RDSImmediate.Scope != observe.RDSImmediateNone {
				t.Fatalf("writer health must remain ordinary failover evidence: %+v", verdict)
			}
		})
	}
}

func TestReportMetadataFuncSeparatesSupportFromLifecycleState(t *testing.T) {
	t.Run("unsupported", func(t *testing.T) {
		sourceSupported := false
		s := writerSnapshot(func(s *scenarioSnapshot) {
			s.MetadataFunc = &observe.MetadataFuncCheck{
				Checked: true, Capable: false, SourceSupported: &sourceSupported,
			}
		})
		got := reportMetadataFuncSnapshot(s)
		if got == nil || got.Supported == nil || *got.Supported ||
			got.SourceSupported == nil || *got.SourceSupported || got.State != "" {
			t.Fatalf("unsupported function status = %+v", got)
		}
	})

	t.Run("supported", func(t *testing.T) {
		sourceSupported := true
		s := writerSnapshot(func(s *scenarioSnapshot) {
			s.MetadataFunc = &observe.MetadataFuncCheck{
				Checked: true, Capable: true, SourceSupported: &sourceSupported, Status: blueGreenInProgress,
			}
		})
		got := reportMetadataFuncSnapshot(s)
		if got == nil || got.Supported == nil || !*got.Supported ||
			got.SourceSupported == nil || !*got.SourceSupported ||
			got.State != v1alpha1.BlueGreenMetadataFuncInProgress {
			t.Fatalf("supported function status = %+v", got)
		}
	})

	t.Run("Green fallback separates source support", func(t *testing.T) {
		sourceSupported := false
		s := writerSnapshot(func(s *scenarioSnapshot) {
			s.MetadataFunc = &observe.MetadataFuncCheck{
				Checked: true, Capable: true, SourceSupported: &sourceSupported,
				GreenRetry: true, Status: blueGreenInProgress,
			}
		})
		got := reportMetadataFuncSnapshot(s)
		if got == nil || got.Supported == nil || !*got.Supported ||
			got.SourceSupported == nil || *got.SourceSupported ||
			got.State != v1alpha1.BlueGreenMetadataFuncInProgress {
			t.Fatalf("Green fallback status = %+v", got)
		}
	})

	t.Run("capability unknown", func(t *testing.T) {
		s := writerSnapshot(func(s *scenarioSnapshot) {
			s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Err: "capability query failed"}
		})
		got := reportMetadataFuncSnapshot(s)
		if got == nil || got.Supported != nil || got.SourceSupported != nil ||
			got.State != v1alpha1.BlueGreenMetadataFuncError {
			t.Fatalf("unknown capability status = %+v", got)
		}
	})

	for _, supported := range []bool{false, true} {
		name := "unsupported"
		if supported {
			name = "supported"
		}
		t.Run("error preserves "+name, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				s.RDS.BlueGreen = blueGreenView("AVAILABLE")
				s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
					DeploymentIdentifier: "bgd-test-1", Supported: &supported,
				}
				s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Err: "capability query failed"}
			})
			got := reportMetadataFuncSnapshot(s)
			if got == nil || got.Supported == nil || *got.Supported != supported ||
				got.State != v1alpha1.BlueGreenMetadataFuncError {
				t.Fatalf("transient error erased durable capability: %+v", got)
			}
		})
	}

}

// Metadata status projection must not require a direct-monitor edge.
func TestStatusProjectsMetadataWithoutMonitorEdge(t *testing.T) {
	sourceSupported := true
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.MetadataFunc = &observe.MetadataFuncCheck{
			Checked: true, Capable: true, SourceSupported: &sourceSupported, Status: blueGreenInProgress,
		}
	})
	got := reportMetadataFuncSnapshot(s)
	if got == nil || got.State != v1alpha1.BlueGreenMetadataFuncInProgress {
		t.Fatalf("metadata projection still depends on the compatibility monitor edge: %+v", got)
	}
}

func TestBlueGreenMetadataFuncDecisionDoesNotRequestImmediate(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView("AVAILABLE")
		view.TargetMembers = nil
		s.RDS.BlueGreen = view
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInProgress}
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.Observation.RDSImmediate.NotBefore.IsZero() {
		t.Fatalf("a decisive metadataFunc result must not request immediate RDS: %+v", verdict)
	}
}

func TestBlueGreenActiveWindowAcceptsOnlySameIdentifierImmediateCache(t *testing.T) {
	build := func(id string, immediate bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			confirmedAt := metav1.NewTime(s.Now.Add(-2 * time.Second))
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				DeploymentIdentifier: "bgd-test-1",
				Source:               "db-1.abc.example",
				ConfirmedAt:          &confirmedAt,
			}
			view := blueGreenView(blueGreenInProgress)
			view.DeploymentIdentifier = id
			view.FromCache = true
			view.FromImmediateCache = immediate
			s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, FromCache: true, BlueGreen: view}
			setTargetDiscovery(s, id, "db-1-green", nil, map[string]string{"db-1-green": "db-1-green.abc.example"})
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
		})
	}

	same := build("bgd-test-1", true)
	if verdict := decideBlueGreenSnapshot(same, decideEvidenceSnapshot(same), decideHealthSnapshot(same)); verdict.Committed == "" {
		t.Fatalf("same-ID immediate cache must continue the active window: %+v", verdict)
	}
	for _, tc := range []struct {
		name      string
		id        string
		immediate bool
		advance   bool
	}{
		{name: "different ID", id: "bgd-other", immediate: true},
		{name: "periodic cache", id: "bgd-test-1", immediate: false, advance: true},
		{name: "unknown ID", immediate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := build(tc.id, tc.immediate)
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if tc.advance && verdict.Committed == "" {
				t.Fatalf("same-deployment SQL and monitor evidence may advance independently of periodic RDS: %+v", verdict)
			}
			if !tc.advance && verdict.Committed != "" {
				t.Fatalf("foreign or unidentified evidence must not advance the active window: %+v", verdict)
			}
		})
	}
}

func openWindow(s *scenarioSnapshot, committed string) {
	s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Source:              "db-1.abc.example",
		CommittedCoordinate: committed,
	}
	if committed != "" {
		// The normalized serving-green state: the wire is a plain reload
		// on the committed coordinate (the hold already resumed).
		s.Published.Writer.Desired.BackendHosts = []string{committed}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
	}
}

func TestBlueGreenEntersOnInProgressAlone(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Phase != "Switching" {
		t.Fatalf("IN_PROGRESS alone must confirm and switch: %+v", verdict)
	}
	desired := verdict.Target.Desired
	// The writer jumps with a HOLD (green not yet open for writes here).
	if !verdict.Target.Publish || desired.ApplyMode != contract.ApplyModeHold || desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("jump payload = %+v", desired)
	}
	if !verdict.OwnsReader {
		t.Fatalf("the readers must jump with the writer: %+v", verdict.Reader)
	}
	if verdict.Source != "db-1.abc.example" || verdict.Committed != "db-1-green.abc.example" || verdict.SwitchedAt.IsZero() {
		t.Fatalf("window record = %+v", verdict)
	}
}

// A periodic cache may describe a deployment that was switching minutes ago,
// but only this scenario's immediate RDS call may open the durable window.
func TestBlueGreenCachedInProgressDoesNotOpenWindow(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.FromCache = true
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.OwnsWriter || verdict.Target.Publish || verdict.Committed != "" {
		t.Fatalf("cached IN_PROGRESS must not open or move a blue/green window: %+v", verdict)
	}
}

// A pass without a produced metadata answer cannot replay the switchover
// signal: a cached checkpoint plus a stale durable state opens nothing. The
// independent metadata check is the only producer, and nil means "not
// due", never a signal.
func TestBlueGreenPassWithoutProducedAnswerDoesNotOpenWindow(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Source = observe.DiscoverySourceCached
		s.MetadataFunc = nil
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.OwnsWriter || verdict.Target.Publish || verdict.Committed != "" {
		t.Fatalf("a pass without a produced metadata answer must not open a window: %+v", verdict)
	}
}

func TestBlueGreenPreparedDeploymentDoesNotOwn(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
	})
	s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer:  "db-1",
		Readers: []string{"db-0", "db-2"},
		Endpoints: map[string]string{
			"db-0": "db-0.abc.example",
			"db-1": "db-1.abc.example",
			"db-2": "db-2.abc.example",
		},
	}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.OwnsWriter || verdict.Target.Publish || verdict.Phase != "Prepared" {
		t.Fatalf("a deployment at rest must only surface: %+v", verdict)
	}
	if !verdict.Observation.Discovery.NotBefore.IsZero() || verdict.Observation.TargetDiscovery.NotBefore.IsZero() || verdict.Observation.Monitor.NotBefore.IsZero() || verdict.Observation.Monitor.Scope != observe.MonitorScopeFull {
		t.Fatalf("Prepared keeps steady SQL discovery and requests target discovery plus full monitor: %+v", verdict.Observation)
	}
	for name, endpoint := range s.Resource.Status.Topology.LastDiscovery.Endpoints {
		if got := verdict.Observation.Monitor.Targets[name]; got != endpoint {
			t.Fatalf("Prepared source target %s = %q, want %q: %+v", name, got, endpoint, verdict.Observation.Monitor.Targets)
		}
	}
}

func TestBlueGreenHoldingProbesCommittedWriterFirst(t *testing.T) {
	s := writerSnapshot(nil)
	holding := blueGreenObservationRequest(productionSnapshot(s), BlueGreenVerdict{
		Phase:           v1alpha1.BlueGreenHolding,
		CommittedWriter: "green-writer",
		Tick:            100 * time.Millisecond,
	})
	if holding.Monitor.FirstTarget != "green-writer" {
		t.Fatalf("Holding first target = %q, want committed writer", holding.Monitor.FirstTarget)
	}

	resuming := blueGreenObservationRequest(productionSnapshot(s), BlueGreenVerdict{
		Phase:           v1alpha1.BlueGreenResuming,
		CommittedWriter: "green-writer",
		Tick:            100 * time.Millisecond,
	})
	if resuming.Monitor.FirstTarget != "" {
		t.Fatalf("Resuming first target = %q, want none", resuming.Monitor.FirstTarget)
	}
}

func TestBlueGreenFreshCacheProjectsPreparedPhase(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			BlueGreen: observe.BlueGreenObservation{
				Checked:              true,
				DeploymentIdentifier: "bgd-test-1",
				FromCache:            true,
				Exists:               true,
				Status:               "AVAILABLE",
			},
		}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenPrepared || verdict.OwnsWriter || verdict.Target.Publish {
		t.Fatalf("fresh cached deployment must project Prepared without owning traffic: %+v", verdict)
	}
}

func TestBlueGreenUnresolvedCoordinateConfirmsWithoutMoving(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers = nil
		s.RDS.BlueGreen = view
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Target.Publish || verdict.Phase != "Confirmed" {
		t.Fatalf("no coordinate yet must hold, still owning the writer: %+v", verdict)
	}
	if verdict.Source != "db-1.abc.example" || verdict.Committed != "" {
		t.Fatalf("window record = %+v", verdict)
	}
}

// The committed coordinate is sacred through Skipped passes: the window
// re-derives from status and the published payload, publishes only the
// wire-normalizing reload, and keeps owning the writer.
func TestBlueGreenHoldsCommittedThroughSkippedPasses(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Phase != "Settling" {
		t.Fatalf("skipped pass must hold the committed window: %+v", verdict)
	}
	desired := verdict.Target.Desired
	if !verdict.Target.Publish || desired.ApplyMode != contract.ApplyModeReload || desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("hold republishes the committed host as a plain reload: %+v", desired)
	}
}

func TestWriterStableWhileBlueGreenOwns(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2" // switchover shake, not a failover
		s.RDS.Writer = "db-2"
	})
	verdict := chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), BlueGreenVerdict{OwnsWriter: true}, decideHealthSnapshot(s))
	if verdict.Target.Publish || verdict.Phase != v1alpha1.FailoverStable {
		t.Fatalf("a confirmed blue/green window must suppress failover completely: %+v", verdict)
	}
}

func TestBlueGreenCompletionReturnsToCanonicalAsReload(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling || !verdict.Target.Publish || !verdict.Reader.Publish {
		t.Fatalf("completion must begin a durable return to canonical SQL hosts: %+v", verdict)
	}
	desired := verdict.Target.Desired
	if desired.ApplyMode != contract.ApplyModeReload || desired.BackendHosts[0] != "db-1.canonical.example" {
		t.Fatalf("the return is a plain reload to the canonical SQL writer: %+v", desired)
	}
	if verdict.Source == "" || verdict.Committed == "" {
		t.Fatalf("the window must remain durable until both canonical payloads land: %+v", verdict)
	}
}

// A cached COMPLETED value is not live evidence for returning from an open
// window. The current committed coordinate remains authoritative until the
// immediate RDS result or metadataFunc confirms the return gate.
func TestBlueGreenCachedCompletionDoesNotCloseWindow(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.RDS.FromCache = true
		s.RDS.BlueGreen = blueGreenView(blueGreenCompleted)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Phase != v1alpha1.BlueGreenSettling || !verdict.Target.Publish {
		t.Fatalf("cached COMPLETED must keep the open blue/green window settling: %+v", verdict)
	}
	if got := verdict.Target.Desired.BackendHosts; len(got) != 1 || got[0] != "db-1-green.abc.example" {
		t.Fatalf("cached COMPLETED must retain the committed coordinate, got %v", got)
	}
}

func TestBlueGreenVanishedDeploymentAfterCommitCompletes(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.MetadataFunc = nil
	s.RDS = observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess, Immediate: true,
		ImmediateScope: observe.RDSImmediateBlueGreen, ImmediateReason: observe.RDSImmediateBlueGreenTerminal,
		ObservedAt: s.Now.Add(-2 * time.Second),
		BlueGreen:  observe.BlueGreenObservation{Checked: true, DeploymentIdentifier: "bgd-test-1"},
	}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling || !verdict.Target.Publish || verdict.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
		t.Fatalf("a vanished deployment from the one-shot RDS fallback must begin canonical return: %+v", verdict)
	}
}

func TestBlueGreenFailedBeforeCommitStops(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "")
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_FAILED")
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.OwnsWriter || verdict.Target.Publish || verdict.Phase != "Completed" {
		t.Fatalf("FAILED before any commit stops without touching the wire: %+v", verdict)
	}
}

func TestBlueGreenFailedAfterCommitWaitsForHealthySourceThenReturns(t *testing.T) {
	failed := func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// FAILED owns rollback even after the normal switch deadline elapsed.
		switchedAt := metav1.NewTime(s.Now.Add(-DefaultBlueGreenSwitchTimeout - time.Minute))
		s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_FAILED")
	}

	s := writerSnapshot(func(s *scenarioSnapshot) {
		failed(s)
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	})
	waiting := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !waiting.OwnsWriter || waiting.Target.Publish || waiting.Phase != "Waiting" {
		t.Fatalf("FAILED with an unhealthy source must wait on green: %+v", waiting)
	}

	s = writerSnapshot(failed) // monitor sees db-1 reachable and writable
	returned := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if returned.Phase != v1alpha1.BlueGreenSettling || !returned.Target.Publish {
		t.Fatalf("a healthy source begins the durable failed-path return: %+v", returned)
	}
	desired := returned.Target.Desired
	if desired.ApplyMode != contract.ApplyModeSwitch || desired.BackendHosts[0] != "db-1.abc.example" {
		t.Fatalf("the failed-path return is physical - pause-kill-reload-resume: %+v", desired)
	}
}

// metadataFunc rides the discovery connection, so it can confirm entry alone
// while the ticketed RDS view is still Skipped (entry OR).
func TestBlueGreenEntersOnMetadataFuncAlone(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Phase != "Confirmed" || verdict.Target.Publish {
		t.Fatalf("source 0 alone must open the window (no coordinates yet): %+v", verdict)
	}
	if verdict.Source != "db-1.abc.example" {
		t.Fatalf("window record = %+v", verdict)
	}
}

// Return is blocked by OR: RDS may already say COMPLETED, but while
// source 0 still claims IN_PROGRESS nothing goes back.
func TestBlueGreenReturnBlockedWhileMetadataFuncInProgress(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_COMPLETED")
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != "Settling" || verdict.Committed != "db-1-green.abc.example" {
		t.Fatalf("a disagreeing source 0 must block the return: %+v", verdict)
	}
	if verdict.Target.Publish && verdict.Target.Desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("nothing may point back at the source yet: %+v", verdict.Target.Desired)
	}
}

// A writable Green writer confirms an existing Suspected window. The route is
// published only by the following reconcile reading the durable Confirmed cursor.
func TestBlueGreenGreenWriteOpenPromotesSuspectedWindow(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	unsupported := false
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSuspected
	s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
	s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-snapshot-1", Supported: &unsupported,
	}
	target := s.BlueGreenTargetMonitor.Hosts["green-writer"]
	target.ReadOnly = false
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = target
	s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	rebuildCompatibilityMonitor(&s)

	confirmed := decideSnapshot(s)
	if confirmed.Report.BlueGreen.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Writer.Publish ||
		!reflect.DeepEqual(confirmed.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("source 2 must checkpoint confirmation before routing: %+v", confirmed)
	}

	s.Resource.Status = confirmed.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideSnapshot(s)
	if switched.Report.BlueGreen.Phase != v1alpha1.BlueGreenSwitchingResume ||
		!switched.Writer.Publish || switched.Writer.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("the confirmed writable Green must publish one-shot on the next reconcile: %+v", switched)
	}
}

// Green write-open alone does NOT cold-open a window: a writable green writer with
// no open window and no switch-state source is treated as steady, not a
// re-entry.
func TestBlueGreenGreenWriteOpenDoesNotColdOpen(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
		// green writer writable, but the current writer is fine and no
		// switch-state source claims anything (post-completion shape).
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.OwnsWriter && verdict.Committed != "" {
		t.Fatalf("source 2 alone must not cold-open a window: %+v", verdict)
	}
}

// Green write-open must NEVER block the return: the green writer stays writable
// forever after the switchover (it IS the new writer). The return OR is
// over source 0 and RDS alone.
func TestBlueGreenGreenWriteOpenDoesNotBlockReturn(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Monitor.Hosts["db-1-green-j595v4"] = observe.HostCheck{Reachable: true}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling || !verdict.Target.Publish || verdict.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
		t.Fatalf("a writable green writer must not hold the completed window open: %+v", verdict)
	}
}

// The jump requires the direct IP to complete its two-step verification.
// An unverified address holds the window instead of creating a DNS identity.
func TestBlueGreenSwitchRequiresVerifiedIP(t *testing.T) {
	base := func(verified bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{
				Reachable: true, ReadOnly: true,
				Address: "10.0.0.42", AddressVerified: verified,
			}
			setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
		})
	}
	verified := decideBlueGreenSnapshot(base(true), decideEvidenceSnapshot(base(true)), decideHealthSnapshot(base(true)))
	if verified.Committed != "10.0.0.42" || verified.Target.Desired.BackendHosts[0] != "10.0.0.42" {
		t.Fatalf("a verified IP must be the coordinate: %+v", verified)
	}
	unverified := decideBlueGreenSnapshot(base(false), decideEvidenceSnapshot(base(false)), decideHealthSnapshot(base(false)))
	if unverified.Committed != "" || unverified.Target.Publish || unverified.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("an unverified IP must hold the confirmed window: %+v", unverified)
	}
}

func TestBlueGreenPartialViewDoesNotPublishSwitch(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			BlueGreen: observe.BlueGreenObservation{
				Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Partial: true, Status: "SWITCHOVER_IN_PROGRESS",
				TargetWriter: "db-1-green",
				TargetMembers: map[string]observe.RDSInstance{
					"db-1-green": {Endpoint: "db-1-green.example", Port: 5432},
				},
			},
		}
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInProgress}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Target.Publish || hasTestHost(verdict.Reader.Desired.BackendHosts, "db-1-green.example") || hasTestHost(verdict.Reader.Desired.BackendHosts, "db-2-green.example") {
		t.Fatalf("partial B/G coordinates must not publish a green switch: %+v", verdict)
	}
	if verdict.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("partial B/G phase = %q, want Confirmed: %+v", verdict.Phase, verdict)
	}
}

func hasTestHost(hosts []string, wanted string) bool {
	for _, host := range hosts {
		if host == wanted {
			return true
		}
	}
	return false
}

// The hold releases when the green writer opens for writes (source 2):
// the committed hold becomes a resume generation, config untouched.
func TestBlueGreenHoldReleasesWhenGreenOpens(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeHold
		at := metav1.NewTime(s.Now.Add(-2 * time.Second))
		s.Resource.Status.BlueGreen.SwitchedAt = &at
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true} // writable
		writerPods(s, s.Published.Writer.Desired.DesiredGeneration)
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != "Resuming" || verdict.Target.Desired.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("an open green writer must release the hold with a resume: %+v", verdict.Target.Desired)
	}
}

// The hold gives up at the operator timeout even if green never opened:
// releasing waiters with errors beats an unbounded pause.
func TestBlueGreenHoldUsesOperatorResumeTimeout(t *testing.T) {
	for _, tc := range []struct {
		name          string
		timeout       time.Duration
		inside, after time.Duration
	}{
		{name: "default", inside: 29 * time.Second, after: 31 * time.Second},
		{name: "configured", timeout: 20 * time.Second, inside: 19 * time.Second, after: 21 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := func(heldFor time.Duration) scenarioSnapshot {
				return writerSnapshot(func(s *scenarioSnapshot) {
					s.BlueGreenSwitchResumeTimeout = tc.timeout
					openWindow(s, "db-1-green.abc.example")
					s.Published.Writer.Desired.ApplyMode = contract.ApplyModeHold
					at := metav1.NewTime(s.Now.Add(-heldFor))
					s.Resource.Status.BlueGreen.SwitchedAt = &at
					s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
					// Green writer remains read-only throughout the timeout.
					s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
					writerPods(s, s.Published.Writer.Desired.DesiredGeneration)
				})
			}
			heldSnapshot := base(tc.inside)
			held := decideBlueGreenSnapshot(heldSnapshot, decideEvidenceSnapshot(heldSnapshot), decideHealthSnapshot(heldSnapshot))
			if held.Phase != "Holding" || held.Target.Publish {
				t.Fatalf("inside the timeout the hold must keep holding: %+v", held)
			}
			gaveUpSnapshot := base(tc.after)
			gaveUp := decideBlueGreenSnapshot(gaveUpSnapshot, decideEvidenceSnapshot(gaveUpSnapshot), decideHealthSnapshot(gaveUpSnapshot))
			if gaveUp.Phase != "Resuming" || gaveUp.Target.Desired.ApplyMode != contract.ApplyModeResume {
				t.Fatalf("past the timeout the hold must give up with a resume: %+v", gaveUp)
			}
		})
	}
}

// A Green writer already proven writable makes the initial command a one-shot
// switch; no separate hold and resume generations are needed.
func TestBlueGreenUsesOneShotWhenGreenAlreadyOpen(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true} // already writable
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		verdict.Phase != v1alpha1.BlueGreenSwitchingResume {
		t.Fatalf("the writable Green writer must select the one-shot path: %+v", verdict)
	}
}

func TestBlueGreenConfirmationStopsBeforeRouting(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	s.Resource.Status.BlueGreen.Source = ""
	s.Resource.Status.BlueGreen.ConfirmedAt = nil
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenPrepared

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("first confirmed phase = %s, want %s", verdict.Phase, v1alpha1.BlueGreenConfirmed)
	}
	if verdict.Target.Publish || verdict.Reader.Publish {
		t.Fatalf("confirmation must not publish routing: writer=%+v reader=%+v", verdict.Target, verdict.Reader)
	}
}

// Prepared already owns the verified target SQL checkpoint and coordinates.
// Confirmation stores no route; the following pass consumes the saved target
// without waiting for a newer SQL checkpoint.
func TestBlueGreenInProgressUsesPreparedTargetImmediately(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetMonitor = observe.MonitorObservation{}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	s.Monitor = s.SourceMonitor
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInProgress}

	confirmed := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if confirmed.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Target.Publish || confirmed.Reader.Publish {
		t.Fatalf("IN_PROGRESS must checkpoint confirmation without routing: %+v", confirmed)
	}
	s.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, confirmed)
	for index := range s.Resource.Status.BlueGreen.Coordinates.Members {
		member := &s.Resource.Status.BlueGreen.Coordinates.Members[index]
		if member.Lane == v1alpha1.BlueGreenLaneTarget && member.ObservedLabel == "green-writer" {
			member.MemberHealth = v1alpha1.InstanceHealthStatus{}
		}
	}
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !switched.Target.Publish || switched.Target.Desired.ApplyMode != contract.ApplyModeHold ||
		switched.Phase != v1alpha1.BlueGreenSwitching {
		t.Fatalf("the confirmed pass must use the prepared target without newer SQL: %+v", switched)
	}
}

// A durable Resuming cursor replays RESUME after a checkpoint-before-publish
// crash even when the next direct probe has no writable answer.
func TestBlueGreenResumingNeverBackstepsToHold(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenResuming
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeHold
		s.Published.Writer.Desired.DesiredGeneration = 2
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Err: "probe timeout"}
		writerPods(s, 2)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenResuming ||
		verdict.Target.Desired.ApplyMode != contract.ApplyModeResume ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("Resuming must replay RESUME instead of returning to HOLD: %+v", verdict)
	}
}

func TestBlueGreenTargetIdentityMismatchCannotUseOneShot(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"green-writer": {Err: "probe identity mismatch: expected green-writer, got old-writer"},
	}}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	s.Monitor = s.SourceMonitor
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInProgress}

	confirmed := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if confirmed.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Target.Publish || confirmed.Reader.Publish {
		t.Fatalf("an identity mismatch must not bypass the confirmation checkpoint: %+v", confirmed)
	}
	s.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, confirmed)
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !switched.Target.Publish || switched.Target.Desired.ApplyMode != contract.ApplyModeHold ||
		switched.Phase != v1alpha1.BlueGreenSwitching {
		t.Fatalf("an identity mismatch must keep the confirmed switch on HOLD: %+v", switched)
	}
}

// The readers jump to their green pair coordinates on the switch pass — as a
// plain reload, never pause-kill: green readers are already serving.
func TestBlueGreenReadersJumpToGreenCoordinates(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0"}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("the readers must jump: %+v", verdict.Reader)
	}
	desired := verdict.Reader.Desired
	if len(desired.BackendHosts) != 1 || desired.BackendHosts[0] != "db-0-green.abc.example" {
		t.Fatalf("the reader jump must target the green reader: %v", desired.BackendHosts)
	}
	if desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("readers swing to green with a plain reload, never pause-kill: %+v", desired)
	}
}

// A transient green clone name in the reader topology must never be added.
func TestReadersRejectTransientGreenName(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Readers = []string{"db-0", "db-2", "db-2-green-a1b2c3"}
		s.Discovery.Endpoints["db-2-green-a1b2c3"] = "db-2-green-a1b2c3.abc.example"
		s.Monitor.Hosts["db-2-green-a1b2c3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	})
	first := decideReadersOn(s)
	for _, name := range first.Added {
		if name == "db-2-green-a1b2c3" {
			t.Fatalf("a transient green clone must never be added: %+v", first)
		}
	}
	for _, host := range first.Target.Desired.BackendHosts {
		if host == "db-2-green-a1b2c3.abc.example" {
			t.Fatalf("a transient green clone leaked into the hosts: %v", first.Target.Desired.BackendHosts)
		}
	}
}

func TestReadersRejectHistoricalGreenNameDespiteCompletedDeployment(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		name := "db-2-green-old123"
		s.Resource.Status.BlueGreen.LastCompletedDeploymentIdentifier = "bgd-old"
		s.Discovery.Readers = append(s.Discovery.Readers, name)
		s.Discovery.Endpoints[name] = name + ".abc.example"
		s.Monitor.Hosts[name] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Instances: map[string]observe.RDSInstance{
				"db-0": {Endpoint: "db-0.abc.example", Status: "available"},
				"db-2": {Endpoint: "db-2.abc.example", Status: "available"},
			},
		}
	})

	verdict := decideReadersOn(s)
	if containsString(verdict.Members, "db-2-green-old123") || hasTestHost(verdict.Target.Desired.BackendHosts, "db-2-green-old123.abc.example") {
		t.Fatalf("a prior completion must not wildcard-admit an absent clone: %+v", verdict)
	}
}

func TestReadersAllowCanonicalGreenNameFromCurrentInventory(t *testing.T) {
	s := readerSnapshot(func(s *scenarioSnapshot) {
		name := "db-2-green-live12"
		s.Resource.Status.BlueGreen.LastCompletedDeploymentIdentifier = "bgd-complete"
		s.Discovery.Readers = append(s.Discovery.Readers, name)
		s.Discovery.Endpoints[name] = name + ".abc.example"
		s.Monitor.Hosts[name] = observe.HostCheck{Reachable: true, ReadOnly: true}
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Instances: map[string]observe.RDSInstance{
				name: {Endpoint: name + ".abc.example", Status: "available"},
			},
		}
	})

	verdict := decideReadersOn(s)
	if !containsString(verdict.Members, "db-2-green-live12") || !hasTestHost(verdict.Target.Desired.BackendHosts, "db-2-green-live12.abc.example") {
		t.Fatalf("a canonical inventory member must follow normal SQL+monitor admission: %+v", verdict)
	}
}

func TestBlueGreenSupportedMetadataBlocksWriteLockSuspicion(t *testing.T) {
	supported := true
	sourceUnsupported := false
	for _, metadata := range []struct {
		name             string
		durableSupported *bool
		check            *observe.MetadataFuncCheck
	}{
		{name: "not due", durableSupported: &supported},
		{name: "unknown capability"},
		{
			name:             "source endpoint unsupported but green supported",
			durableSupported: &supported,
			check: &observe.MetadataFuncCheck{
				Checked: true, Capable: true, SourceSupported: &sourceUnsupported, Status: blueGreenInitiated,
			},
		},
		{name: "transient error", durableSupported: &supported, check: &observe.MetadataFuncCheck{Checked: true, Err: "query failed"}},
	} {
		t.Run(metadata.name, func(t *testing.T) {
			s := blueGreenStartSnapshotFixture()
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				Phase:                v1alpha1.BlueGreenPrepared,
				DeploymentIdentifier: "bgd-snapshot-1",
				MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
					DeploymentIdentifier: "bgd-snapshot-1",
					Supported:            metadata.durableSupported,
				},
			}
			prepared := decideSnapshot(s)
			s.Resource.Status = prepared.Report
			s.MetadataFunc = metadata.check
			s.Now = s.Now.Add(time.Second)
			locked := s.SourceMonitor.Hosts["db-1"]
			locked.ReadOnly = true
			s.SourceMonitor.Hosts["db-1"] = locked
			rebuildCompatibilityMonitor(&s)

			verdict := decideSnapshot(s)
			if verdict.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared ||
				verdict.Writer.Publish || verdict.Reader.Publish ||
				verdict.Observation.RDSImmediate.Scope != observe.RDSImmediateNone {
				t.Fatalf("supported metadata must keep source1 disabled: %+v", verdict)
			}
		})
	}
}

func TestBlueGreenWriteLockOpensSuspectedBeforeConfirmation(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	prepared := decideSnapshot(s)
	if prepared.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("fixture must first prepare the deployment: %+v", prepared.Report.BlueGreen)
	}
	if prepared.Report.BlueGreen.MetadataFunc == nil || prepared.Report.BlueGreen.MetadataFunc.Supported == nil ||
		*prepared.Report.BlueGreen.MetadataFunc.Supported {
		t.Fatalf("fixture must durably establish unsupported metadata: %+v", prepared.Report.BlueGreen.MetadataFunc)
	}

	s.Resource.Status = prepared.Report
	s.Now = s.Now.Add(time.Second)
	stillPrepared := decideSnapshot(s)
	for name, address := range map[string]string{
		"db-0": "10.0.0.10",
		"db-1": "10.0.0.11",
		"db-2": "10.0.0.12",
	} {
		if got := stillPrepared.Observation.Monitor.Targets[name]; got != address {
			t.Fatalf("Prepared source target %s = %q, want frozen address %q", name, got, address)
		}
	}

	s.Resource.Status = stillPrepared.Report
	s.Now = s.Now.Add(time.Second)
	locked := s.SourceMonitor.Hosts["db-1"]
	locked.ReadOnly = true
	s.SourceMonitor.Hosts["db-1"] = locked
	rebuildCompatibilityMonitor(&s)

	suspected := decideSnapshot(s)
	if suspected.Report.BlueGreen.Phase != v1alpha1.BlueGreenSuspected || suspected.Writer.Publish ||
		!reflect.DeepEqual(suspected.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("the frozen Source writer lock must checkpoint Suspected without routing: %+v", suspected)
	}
	if suspected.Report.BlueGreen.Source != "db-1.abc.example" ||
		suspected.Report.BlueGreen.ConfirmedAt != nil ||
		suspected.Observation.RDSImmediate.Scope != observe.RDSImmediateBlueGreen ||
		suspected.Observation.RDSImmediate.Reason != observe.RDSImmediateReason("blueGreenSuspectedStart") {
		t.Fatalf("Suspected entry must anchor source and request one start observation: %+v", suspected)
	}

	s.Resource.Status = suspected.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.Trigger.RDSImmediate = observe.RDSImmediateBlueGreen
	s.Trigger.RDSImmediateReason = observe.RDSImmediateReason("blueGreenSuspectedStart")
	s.RDS = observe.RDSObservation{
		Outcome:         observe.RDSOutcomeSuccess,
		Immediate:       true,
		ImmediateScope:  observe.RDSImmediateBlueGreen,
		ImmediateReason: observe.RDSImmediateReason("blueGreenSuspectedStart"),
		BlueGreen: observe.BlueGreenObservation{
			Checked: true, Exists: true, DeploymentIdentifier: "bgd-snapshot-1", Status: blueGreenInProgress,
		},
	}
	confirmed := decideSnapshot(s)
	if confirmed.Report.BlueGreen.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Writer.Publish ||
		!reflect.DeepEqual(confirmed.Reader.Desired, s.Published.Reader.Desired) ||
		confirmed.Report.BlueGreen.ConfirmedAt == nil {
		t.Fatalf("the next reconcile must checkpoint RDS confirmation without routing: %+v", confirmed)
	}

	s.Resource.Status = confirmed.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideSnapshot(s)
	if switched.Report.BlueGreen.Phase != v1alpha1.BlueGreenSwitching ||
		switched.Writer.Desired.ApplyMode != contract.ApplyModeHold ||
		!switched.Writer.Publish {
		t.Fatalf("the pass after confirmation must publish HOLD: %+v", switched)
	}
}

func TestBlueGreenCompletionMonitorsCurrentInstanceEndpoints(t *testing.T) {
	for _, completionSource := range []string{"metadata", "rds immediate"} {
		t.Run(completionSource, func(t *testing.T) {
			s := canonicalReturnSnapshot(t)
			s.Resource.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{
				Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
					{Lane: v1alpha1.BlueGreenLaneSource, ObservedLabel: "db-1", Address: "10.0.0.11", Port: 5432},
					{Lane: v1alpha1.BlueGreenLaneSource, ObservedLabel: "db-0", Address: "10.0.0.10", Port: 5432},
				},
			}
			if completionSource == "rds immediate" {
				s.Resource.Status.BlueGreen.MetadataFunc = nil
				s.RDS = observe.RDSObservation{
					Outcome:         observe.RDSOutcomeSuccess,
					Immediate:       true,
					ImmediateScope:  observe.RDSImmediateBlueGreen,
					ImmediateReason: observe.RDSImmediateBlueGreenTerminal,
					ObservedAt:      s.Now.Add(-2 * time.Second),
					BlueGreen:       blueGreenView(blueGreenCompleted),
				}
			}

			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			for name, endpoint := range map[string]string{
				"db-1": "db-1.canonical.example",
				"db-0": "db-0.canonical.example",
			} {
				if got := verdict.Observation.Monitor.Targets[name]; got != endpoint {
					t.Fatalf("completed source target %s = %q, want current endpoint %q", name, got, endpoint)
				}
			}
		})
	}
}

func TestBlueGreenRawSourceOutageDoesNotOpenWindow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readers []string
	}{
		{name: "one member"},
		{name: "multiple members", readers: []string{"db-0", "db-2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := blueGreenStartSnapshotFixture()
			s.Discovery.Readers = tc.readers
			for _, name := range append([]string{"db-1"}, tc.readers...) {
				check := s.SourceMonitor.Hosts[name]
				check.Reachable = false
				s.SourceMonitor.Hosts[name] = check
			}
			unsupported := false
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				DeploymentIdentifier: "bgd-snapshot-1",
				MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
					DeploymentIdentifier: "bgd-snapshot-1",
					Supported:            &unsupported,
				},
			}
			rebuildCompatibilityMonitor(&s)

			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.Phase != v1alpha1.BlueGreenPrepared || verdict.Suspected ||
				verdict.OwnsWriter || verdict.OwnsReader ||
				verdict.Observation.RDSImmediate.Scope != observe.RDSImmediateNone {
				t.Fatalf("raw source outage must wait for the durable health event: %+v", verdict)
			}
		})
	}
}

func TestBlueGreenSourceOutageDoesNotStealSQLWriterChange(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	s.Discovery.Writer = "db-2"
	s.Discovery.Readers = []string{"db-0", "db-1"}
	for _, name := range []string{"db-0", "db-1", "db-2"} {
		check := s.SourceMonitor.Hosts[name]
		check.Reachable = false
		s.SourceMonitor.Hosts[name] = check
	}
	rebuildCompatibilityMonitor(&s)

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Suspected || verdict.OwnsWriter || verdict.OwnsReader {
		t.Fatalf("a changed SQL writer belongs to failover, not Blue/Green suspicion: %+v", verdict)
	}
}

func TestBlueGreenImmediateRDSOnlyConfirmsSuspectedWindow(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.Trigger.RDSImmediate = observe.RDSImmediateBlueGreen
	s.RDS = observe.RDSObservation{
		Outcome:         observe.RDSOutcomeSuccess,
		Immediate:       true,
		ImmediateScope:  observe.RDSImmediateBlueGreen,
		ImmediateReason: observe.RDSImmediateReason("blueGreenSuspectedStart"),
		BlueGreen: observe.BlueGreenObservation{
			Checked:              true,
			DeploymentIdentifier: "bgd-snapshot-1",
			Exists:               true,
			Status:               blueGreenInProgress,
		},
	}

	stillPrepared := decideSnapshot(s)
	if stillPrepared.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared ||
		!reflect.DeepEqual(stillPrepared.Writer.Desired.BackendHosts, []string{"db-1.abc.example"}) ||
		!reflect.DeepEqual(stillPrepared.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an immediate result cannot skip the durable Suspected cursor: %+v", stillPrepared)
	}

	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSuspected
	s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
	s.Now = s.Now.Add(100 * time.Millisecond)
	confirmed := decideSnapshot(s)
	if confirmed.Report.BlueGreen.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Writer.Publish ||
		!reflect.DeepEqual(confirmed.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("immediate RDS IN_PROGRESS must confirm an existing Suspected cursor: %+v", confirmed)
	}
	s.Resource.Status = confirmed.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideSnapshot(s)
	if switched.Report.BlueGreen.Phase != v1alpha1.BlueGreenSwitching ||
		!switched.Writer.Publish || switched.Writer.Desired.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("the pass after immediate confirmation must publish HOLD: %+v", switched)
	}
}

func TestBlueGreenSuspectedNeedsMonitorEvidenceToClear(t *testing.T) {
	views := map[string]observe.BlueGreenObservation{
		"unchecked": {},
		"present": {
			Checked:              true,
			DeploymentIdentifier: "bgd-test-1",
			Exists:               true,
			Status:               "AVAILABLE",
		},
	}
	for name, view := range views {
		t.Run(name, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				unsupported := false
				s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
					Phase:                v1alpha1.BlueGreenSuspected,
					DeploymentIdentifier: "bgd-test-1",
					Source:               "db-1.abc.example",
					Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
						DeploymentIdentifier: "bgd-test-1",
						Lane:                 v1alpha1.BlueGreenLaneSource,
						ObservedLabel:        "db-1",
						Address:              "10.0.0.11",
						Port:                 5432,
					}}},
					MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
						DeploymentIdentifier: "bgd-test-1", Supported: &unsupported,
					},
				}
				s.RDS.BlueGreen = view
				s.Monitor = observe.MonitorObservation{}
				s.SourceMonitor = observe.MonitorObservation{}
				s.BlueGreenTargetMonitor = observe.MonitorObservation{}
				s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
			})
			s.DirectEdges = nil
			s.DirectLevels = observe.DirectLevelView{Samples: map[observe.DirectSubscriptionKey]observe.DirectSample{}}
			production := productionSnapshot(s)
			if !metadataFuncUnsupported(production, "bgd-test-1") {
				t.Fatal("durable Supported=false was not recognized")
			}
			if state := blueWriteLockState(production, s.Resource.Status.BlueGreen.Coordinates); state != blueWriteLockUnchecked {
				t.Fatalf("missing Source sample state = %d, want Unchecked", state)
			}

			held := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if held.Phase != v1alpha1.BlueGreenSuspected || !held.Suspected || !held.OwnsWriter || !held.OwnsReader {
				t.Fatalf("a pass without monitor evidence cleared Suspected: %+v", held)
			}
			if held.Tick != tickWindow || held.Target.Publish ||
				!reflect.DeepEqual(held.Reader.Desired, s.Published.Reader.Desired) {
				t.Fatalf("a held Suspected pass changed routing or cadence: %+v", held)
			}

			// A target-only monitor pass sets Ran=true but carries no evidence
			// about the blue writer. It must not be mistaken for write-lock
			// recovery either.
			s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
				"db-1-green": {Reachable: true, ReadOnly: true},
			}}
			setMonitorLanesFromMerged(&s)
			targetOnly := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if targetOnly.Phase != v1alpha1.BlueGreenSuspected || !targetOnly.OwnsWriter || !targetOnly.OwnsReader {
				t.Fatalf("a target-only monitor pass cleared Suspected: %+v", targetOnly)
			}

			for _, uncertain := range []struct {
				name  string
				check observe.HostCheck
			}{
				{name: "timeout", check: observe.HostCheck{Err: "probe timeout", Address: "10.0.0.11", Port: 5432}},
				{name: "unreachable", check: observe.HostCheck{Reachable: false, Address: "10.0.0.11", Port: 5432}},
				{name: "identity mismatch", check: observe.HostCheck{Reachable: true, Identity: "other", Address: "10.0.0.11", Port: 5432}},
			} {
				t.Run(uncertain.name, func(t *testing.T) {
					candidate := s
					candidate.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
						"db-1": uncertain.check,
					}}
					setMonitorLanesFromMerged(&candidate)
					held := decideBlueGreenSnapshot(candidate, decideEvidenceSnapshot(candidate), decideHealthSnapshot(candidate))
					if held.Phase != v1alpha1.BlueGreenSuspected || !held.OwnsWriter || !held.OwnsReader {
						t.Fatalf("an inconclusive Source probe cleared Suspected: %+v", held)
					}
				})
			}

			// Only an exact, reachable, identity-matching writable answer from the
			// frozen physical Source coordinate cancels suspicion.
			s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
				"db-1": {Reachable: true, Identity: "db-1", Address: "10.0.0.11", Port: 5432},
			}}
			setMonitorLanesFromMerged(&s)
			cleared := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if cleared.Phase != v1alpha1.BlueGreenPrepared || cleared.OwnsWriter || cleared.OwnsReader {
				t.Fatalf("a monitor-confirmed write-lock recovery did not clear Suspected: %+v", cleared)
			}
		})
	}
}

// A suspected window whose suspicion clears without confirmation closes:
// ownership returns (failover no longer suppressed).
func TestBlueGreenSuspicionClearsWhenWriteLockLifts(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{Source: "db-1.abc.example"}
		s.RDS.BlueGreen = observe.BlueGreenObservation{Checked: true, Exists: true, Status: "AVAILABLE"}
		// writer writable again, no switch-state source claiming anything.
		s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Source != "" || verdict.Phase != "Prepared" {
		t.Fatalf("a cleared suspicion must close the window: %+v", verdict)
	}
}

// Canonical SQL plus a valid role/health probe is sufficient. The canonical
// endpoint may legitimately resolve to a different address after switchover.
func TestBlueGreenReturnUsesCanonicalHealthWithoutPhysicalCoordinateEquality(t *testing.T) {
	waitingSnapshot := canonicalReturnSnapshot(t)
	check := waitingSnapshot.Monitor.Hosts["db-1"]
	check.ReadOnly = true
	waitingSnapshot.Monitor.Hosts["db-1"] = check
	setMonitorLanesFromMerged(&waitingSnapshot)
	waiting := decideBlueGreenSnapshot(waitingSnapshot, decideEvidenceSnapshot(waitingSnapshot), decideHealthSnapshot(waitingSnapshot))
	if waiting.Phase != "Settling" || waiting.Target.Desired.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("an unwritable canonical endpoint must keep serving Green: %+v", waiting)
	}
	doneSnapshot := canonicalReturnSnapshot(t)
	done := decideBlueGreenSnapshot(doneSnapshot, decideEvidenceSnapshot(doneSnapshot), decideHealthSnapshot(doneSnapshot))
	if done.Phase != v1alpha1.BlueGreenSettling || done.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
		t.Fatalf("matching canonical SQL and monitor facts begin the durable return: %+v", done)
	}
}

func TestBlueGreenCanonicalReturnCompletesOnlyAfterBothRoleAcks(t *testing.T) {
	for _, tc := range []struct {
		name            string
		writerConverged bool
		readerConverged bool
		completed       bool
	}{
		{name: "writer pending", readerConverged: true},
		{name: "reader pending", writerConverged: true},
		{name: "both converged", writerConverged: true, readerConverged: true, completed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := canonicalReturnSnapshot(t)
			s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
			s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
			writer := reloadWriterTarget(productionSnapshot(s), "db-1.canonical.example")
			writer.Desired.ContractVersion = contract.Version
			writer.Desired.DesiredGeneration = 8
			reader := readerTargetFromHosts(productionSnapshot(s), []string{"db-0.canonical.example"}, writer)
			reader.Desired.ContractVersion = contract.Version
			reader.Desired.DesiredGeneration = 9
			s.Published.Writer = observe.RolePublished{Exists: true, Desired: writer.Desired}
			s.Published.Reader = observe.RolePublished{Exists: true, Desired: reader.Desired}
			writerAck := writer.Desired
			if !tc.writerConverged {
				writerAck.DesiredGeneration--
			}
			readerAck := reader.Desired
			if !tc.readerConverged {
				readerAck.DesiredGeneration--
			}
			s.Workloads.Writer = upgradeReadyRole("agent:test", writerAck)
			s.Workloads.Reader = upgradeReadyRole("agent:test", readerAck)
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if tc.completed {
				if verdict.Phase != v1alpha1.BlueGreenSettled ||
					verdict.ReturnMode != v1alpha1.BlueGreenReturnReload || verdict.Source == "" ||
					verdict.Target.Publish || verdict.Reader.Publish {
					t.Fatalf("both exact role acks must checkpoint the settled return: %+v", verdict)
				}
				return
			}
			if verdict.Phase != v1alpha1.BlueGreenSettling || verdict.ReturnMode != v1alpha1.BlueGreenReturnReload || !verdict.Target.Publish || !verdict.Reader.Publish {
				t.Fatalf("either unacked role must keep the canonical return durable: %+v", verdict)
			}
		})
	}
}

// A one-member cluster may already publish the writer fallback under its
// canonical name; exact payload and Pod acks must settle without IP remapping.
func TestBlueGreenOneMemberCanonicalReplaySettlesBeforeCompletion(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
	s.Resource.Status.Topology.LastDiscovery.Readers = nil
	delete(s.Resource.Status.Topology.LastDiscovery.Endpoints, "db-0")
	s.Discovery.Readers = nil
	delete(s.Discovery.Endpoints, "db-0")
	s.Monitor.Hosts[clusterReaderProbeName] = observe.HostCheck{
		Reachable: true, Address: "192.0.2.10", Port: 5432,
	}

	writer := reloadWriterTarget(productionSnapshot(s), "db-1.canonical.example")
	writer.Desired.ContractVersion = contract.Version
	writer.Desired.DesiredGeneration = 8
	reader := readerTargetFromHosts(productionSnapshot(s), nil, writer)
	reader.Desired.ContractVersion = contract.Version
	reader.Desired.DesiredGeneration = 9
	s.Published.Writer = observe.RolePublished{Exists: true, Desired: writer.Desired}
	s.Published.Reader = observe.RolePublished{Exists: true, Desired: reader.Desired}
	s.Workloads.Writer = upgradeReadyRole("agent:test", writer.Desired)
	s.Workloads.Reader = upgradeReadyRole("agent:test", reader.Desired)

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettled || verdict.Target.Publish || verdict.Reader.Publish {
		t.Fatalf("an acked one-member canonical replay must checkpoint Settled without another publish: %+v", verdict)
	}
}

// Settled is the durable post-ack cursor. The next reconcile closes the
// window without revalidating endpoint or monitor facts.
func TestBlueGreenSettledClosesWithoutRevalidation(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSettled
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
	s.SourceMonitor = observe.MonitorObservation{}
	s.Monitor = observe.MonitorObservation{}
	s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "not available"}

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenCompleted || verdict.Target.Publish || verdict.Reader.Publish {
		t.Fatalf("Settled must close monotonically without another observation gate: %+v", verdict)
	}
}

func TestBlueGreenCanonicalReturnWaitsForMonitorOfNewLiveSQL(t *testing.T) {
	for _, tc := range []struct {
		name           string
		resume         bool
		wantPhase      v1alpha1.BlueGreenPhase
		wantSource     string
		wantReturnMode v1alpha1.BlueGreenReturnMode
	}{
		{
			name:       "initial return",
			wantPhase:  v1alpha1.BlueGreenSettling,
			wantSource: "db-1.abc.example",
		},
		{
			name:           "resumed return",
			resume:         true,
			wantPhase:      v1alpha1.BlueGreenSettling,
			wantSource:     "db-1.canonical.example",
			wantReturnMode: v1alpha1.BlueGreenReturnReload,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := canonicalReturnSnapshot(t)
			if tc.resume {
				s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
				s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
			}
			s.Discovery = observe.DiscoveryObservation{
				Ran: true, Source: observe.DiscoverySourceLive, ObservedAt: s.Now,
				Writer: "db-2", Readers: []string{"db-0", "db-1"},
				Endpoints: map[string]string{
					"db-0": "db-0.canonical.example",
					"db-1": "db-1.canonical.example",
					"db-2": "db-2.canonical.example",
				},
				Port: 5432,
			}
			setMonitorLanesFromMerged(&s)

			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.Phase != tc.wantPhase || verdict.Source != tc.wantSource || verdict.ReturnMode != tc.wantReturnMode ||
				!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) ||
				!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
				t.Fatalf("new live SQL must checkpoint before either return target changes: %+v", verdict)
			}
		})
	}
}

// A return command is already a durable Jump 2 cursor. An asynchronous
// snapshot with only part of the required direct facts must keep Settling;
// Waiting would change the observation revision and discard the remaining
// endpoint handoff results before they can converge.
func TestBlueGreenCanonicalReturnPartialObservationDoesNotBackstep(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
	delete(s.Monitor.Hosts, "db-1")
	setMonitorLanesFromMerged(&s)

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling || verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) ||
		!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("a partial Jump 2 observation must hold Settling and the published routes: %+v", verdict)
	}
}

// Independent target probes complete at different times. A reader edge says
// nothing about the blocked writer coordinate and must not clear its reason.
func TestBlueGreenUnrelatedTargetEdgeDoesNotClearWriterGate(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Status.BlueGreen.BlockedReason = blueGreenBlockedWriterGate
	syncLegacyObservation(&s)
	for key := range s.DirectLevels.Samples {
		if key.Lane == observe.DirectLaneTarget && key.Member == "green-writer" {
			delete(s.DirectLevels.Samples, key)
		}
	}
	edges := s.DirectEdges[:0]
	for _, sample := range s.DirectEdges {
		if sample.Key.Lane != observe.DirectLaneTarget || sample.Key.Member != "green-writer" {
			edges = append(edges, sample)
		}
	}
	s.DirectEdges = edges

	snapshot := s.production()
	evidence := DecideEvidence(snapshot)
	roles := findBlueGreenRoles(snapshot, evidence, greenView(snapshot), s.Resource.Status.BlueGreen.Coordinates)
	verdict := BlueGreenVerdict{
		OwnsWriter: true, OwnsReader: true, Phase: v1alpha1.BlueGreenSettling,
		DeploymentIdentifier: "bgd-snapshot-1", Source: "db-1.abc.example",
		Committed: "10.0.1.11", CommittedWriter: "green-writer",
		Coordinates:   s.Resource.Status.BlueGreen.Coordinates,
		BlockedReason: blueGreenBlockedWriterGate,
	}
	got := serveGreen(snapshot, DecideHealth(snapshot), roles, verdict, blueGreenSignals{})
	if got.BlockedReason != blueGreenBlockedWriterGate {
		t.Fatalf("an unrelated target edge cleared the writer gate: %+v", got)
	}

	resolved := servingGreenCoordinateFixture(t)
	syncLegacyObservation(&resolved)
	resolvedSnapshot := resolved.production()
	resolvedEvidence := DecideEvidence(resolvedSnapshot)
	resolvedRoles := findBlueGreenRoles(
		resolvedSnapshot, resolvedEvidence, greenView(resolvedSnapshot), resolved.Resource.Status.BlueGreen.Coordinates,
	)
	verdict.Coordinates = resolved.Resource.Status.BlueGreen.Coordinates
	got = serveGreen(resolvedSnapshot, DecideHealth(resolvedSnapshot), resolvedRoles, verdict, blueGreenSignals{})
	if got.BlockedReason != "" {
		t.Fatalf("the committed target writer's writable edge did not clear the writer gate: %+v", got)
	}
}

func TestBlueGreenCanonicalReturnFollowsLatestSQLAfterCheckpoint(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	s.Resource.Status.BlueGreen.Source = "db-1.canonical.example"
	discoveredAt := metav1.NewTime(s.Now)
	s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer:  "db-2",
		Readers: []string{"db-0", "db-1"},
		Endpoints: map[string]string{
			"db-0": "db-0.canonical.example",
			"db-1": "db-1.canonical.example",
			"db-2": "db-2.canonical.example",
		},
		Port: 5432, ObservedAt: &discoveredAt,
	}
	s.Discovery = observe.DiscoveryObservation{
		Ran: true, Source: observe.DiscoverySourceCached, ObservedAt: discoveredAt.Time,
		Writer: "db-2", Readers: []string{"db-0", "db-1"},
		Endpoints: map[string]string{
			"db-0": "db-0.canonical.example",
			"db-1": "db-1.canonical.example",
			"db-2": "db-2.canonical.example",
		},
		Port: 5432,
	}
	s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-0":                 {Reachable: true, ReadOnly: true, InRecovery: true},
		"db-1":                 {Reachable: false},
		"db-2":                 {Reachable: true},
		clusterReaderProbeName: {Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.20", Port: 5432},
	}}
	s.Resource.Status.Topology.Health = nil
	setMonitorLanesFromMerged(&s)
	seedEstablishedHealth(&s)
	// db-1 is merely unobserved — neither durably Healthy nor durably dead:
	// an unresolved name holds the whole reader wire while the writer
	// return proceeds. Only full resolution jumps the group.
	held := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if held.Phase != v1alpha1.BlueGreenSettling || held.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		!reflect.DeepEqual(held.Target.Desired.BackendHosts, []string{"db-2.canonical.example"}) ||
		!reflect.DeepEqual(held.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unresolved restored name must hold the reader wire: %+v", held)
	}

	s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	setMonitorLanesFromMerged(&s)
	seedEstablishedHealth(&s)
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling || verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		verdict.Source != "db-2.canonical.example" ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-2.canonical.example"}) ||
		!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"db-0.canonical.example", "db-1.canonical.example"}) {
		t.Fatalf("a newer healthy canonical topology must replace both return targets together: %+v", verdict)
	}
}

// Pair realignment: while the window is confirmed but not yet committed,
// a blue-internal failover repoints the source to the live blue writer.
func TestBlueGreenReanchorsSourceOnBlueInternalFailover(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase: v1alpha1.BlueGreenConfirmed, Source: "db-1.abc.example",
		}
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped} // no green coord yet
		// blue-internal failover: the live blue writer is now db-3.
		s.Discovery.Writer = "db-3"
		s.Discovery.Endpoints["db-3"] = "db-3.abc.example"
		s.Monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != "Confirmed" || verdict.Source != "db-3.abc.example" {
		t.Fatalf("a blue-internal failover must reanchor the source: %+v", verdict)
	}
}

// writerPods sets a serving writer workload with the given per-pod applied
// generations.
func writerPods(s *scenarioSnapshot, gens ...int64) {
	s.Workloads.Writer = roleWorkloadForGenerations("agent:test", s.Published.Writer.Desired, gens...)
}

// A hold waits for its own ack before releasing to a resume,
// even when the green writer is already open — publishing the resume first
// would let a coalescing watch skip the hold and no-op the resume on a
// still-blue config.
func TestBlueGreenHoldWaitsForItsOwnAck(t *testing.T) {
	build := func(ackGens ...int64) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			s.Published.Writer.Desired.ApplyMode = contract.ApplyModeHold
			s.Published.Writer.Desired.DesiredGeneration = 2
			at := metav1.NewTime(s.Now.Add(-2 * time.Second))
			s.Resource.Status.BlueGreen.SwitchedAt = &at
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true} // writable
			writerPods(s, ackGens...)
			setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
		})
	}
	pending := decideBlueGreenSnapshot(build(2, 1), decideEvidenceSnapshot(build(2, 1)), decideHealthSnapshot(build(2, 1)))
	if pending.Phase != "Holding" || pending.Target.Desired.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("an unacked hold must keep holding even with green open: %+v", pending)
	}
	released := decideBlueGreenSnapshot(build(2, 2), decideEvidenceSnapshot(build(2, 2)), decideHealthSnapshot(build(2, 2)))
	if released.Phase != "Resuming" || released.Target.Desired.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("an acked hold with green open must release to a resume: %+v", released)
	}
}

// The first pass that observes the HOLD ack checkpoints Holding even when a
// writable sample is already present. A later pass may spend that checkpoint
// and publish RESUME; this keeps every durable phase usable as a crash cursor.
func TestBlueGreenHoldAckCheckpointsHoldingBeforeResume(t *testing.T) {
	build := func(phase v1alpha1.BlueGreenPhase) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			s.Resource.Status.BlueGreen.Phase = phase
			s.Published.Writer.Desired.ApplyMode = contract.ApplyModeHold
			s.Published.Writer.Desired.DesiredGeneration = 2
			at := metav1.NewTime(s.Now.Add(-2 * time.Second))
			s.Resource.Status.BlueGreen.SwitchedAt = &at
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
			writerPods(s, 2, 2)
			setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
		})
	}

	acked := build(v1alpha1.BlueGreenSwitching)
	holding := decideBlueGreenSnapshot(acked, decideEvidenceSnapshot(acked), decideHealthSnapshot(acked))
	if holding.Phase != v1alpha1.BlueGreenHolding || holding.Target.Publish {
		t.Fatalf("the HOLD ack pass must checkpoint Holding without routing: %+v", holding)
	}

	next := build(v1alpha1.BlueGreenHolding)
	resuming := decideBlueGreenSnapshot(next, decideEvidenceSnapshot(next), decideHealthSnapshot(next))
	if resuming.Phase != v1alpha1.BlueGreenResuming ||
		!resuming.Target.Publish || resuming.Target.Desired.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("the pass after Holding must publish RESUME: %+v", resuming)
	}
}

func TestBlueGreenReplayRestoresHoldBeforeResume(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		published := s.Published.Writer
		openWindow(s, "db-1-green.abc.example")
		s.Published.Writer = published
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeHold ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("a replay must restore hold even when Green is already writable: %+v", verdict.Target)
	}
}

func TestBlueGreenReplayRestoresOneShotSwitch(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		published := s.Published.Writer
		openWindow(s, "db-1-green.abc.example")
		s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSwitchingResume
		s.Published.Writer = published
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.Target.Publish || verdict.Target.Desired.ApplyMode != contract.ApplyModeSwitch ||
		verdict.Phase != v1alpha1.BlueGreenSwitchingResume ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("a replay must restore the exact one-shot switch: %+v", verdict)
	}
}

func TestBlueGreenOneShotWaitsForEveryWriterAck(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView(blueGreenInProgress)
		s.Monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	first := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if first.Phase != v1alpha1.BlueGreenSwitchingResume ||
		first.Target.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("fixture must publish the one-shot path: %+v", first)
	}

	s.Resource.Status.BlueGreen = reportBlueGreenSnapshot(s, first)
	s.Published.Writer = observe.RolePublished{Exists: true, Desired: first.Target.Desired}
	s.Published.Writer.Desired.ContractVersion = 1
	s.Published.Writer.Desired.DesiredGeneration = 2
	writerPods(&s, 2, 1)
	s.Now = s.Now.Add(100 * time.Millisecond)

	pending := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if pending.Phase != v1alpha1.BlueGreenSwitchingResume ||
		!reflect.DeepEqual(pending.Target.Desired, s.Published.Writer.Desired) {
		t.Fatalf("one missing ack must preserve the exact one-shot: %+v", pending)
	}

	writerPods(&s, 2, 2)
	acked := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if acked.Phase != v1alpha1.BlueGreenSettling ||
		acked.Target.Desired.ApplyMode != contract.ApplyModeReload ||
		!reflect.DeepEqual(acked.Target.Desired.BackendHosts, []string{"db-1-green.abc.example"}) {
		t.Fatalf("all writer acks must spend the one-shot once: %+v", acked)
	}
}

// A published resume stays on the wire until acked, then
// normalizes to a plain reload on the committed coordinate.
func TestBlueGreenResumeNormalizesOnlyAfterAck(t *testing.T) {
	build := func(ackGen int64) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			s.Published.Writer.Desired.ApplyMode = contract.ApplyModeResume
			s.Published.Writer.Desired.DesiredGeneration = 3
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
			writerPods(s, ackGen)
		})
	}
	pending := decideBlueGreenSnapshot(build(2), decideEvidenceSnapshot(build(2)), decideHealthSnapshot(build(2)))
	if pending.Phase != "Resuming" || pending.Target.Desired.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("an unacked resume must stay on the wire: %+v", pending)
	}
	normalized := decideBlueGreenSnapshot(build(3), decideEvidenceSnapshot(build(3)), decideHealthSnapshot(build(3)))
	if normalized.Phase != "Settling" || normalized.Target.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("an acked resume must normalize to a reload: %+v", normalized)
	}
	if normalized.Target.Desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("normalization must keep the committed coordinate: %+v", normalized.Target.Desired)
	}
}

// With multiple serving Pods, the one-shot stays until the last
// Pod acks, not the first.
func TestBlueGreenResumeWaitsForEveryPod(t *testing.T) {
	build := func(a, b int64) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			s.Published.Writer.Desired.ApplyMode = contract.ApplyModeResume
			s.Published.Writer.Desired.DesiredGeneration = 3
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
			writerPods(s, a, b)
		})
	}
	partial := decideBlueGreenSnapshot(build(3, 2), decideEvidenceSnapshot(build(3, 2)), decideHealthSnapshot(build(3, 2)))
	if partial.Target.Desired.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("one Pod short of acking must keep the resume on the wire: %+v", partial.Target.Desired)
	}
	all := decideBlueGreenSnapshot(build(3, 3), decideEvidenceSnapshot(build(3, 3)), decideHealthSnapshot(build(3, 3)))
	if all.Target.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("every Pod acked must normalize: %+v", all.Target.Desired)
	}
}

// If the reader jump never landed (writer ConfigMap
// published, reader ConfigMap did not), a fresh pass re-issues the green
// reader jump instead of stranding the readers on the old blue list.
func TestBlueGreenReaderJumpReissuedOnPartialPublish(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// The writer landed on green, but the reader payload is still the
		// old blue list (its publish never ran).
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 1, Role: contract.RoleReader,
			BackendHosts: []string{"db-0.abc.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0"}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("a partial-publish reader must be re-issued: %+v", verdict.Reader)
	}
	if verdict.Reader.Desired.BackendHosts[0] != "db-0-green.abc.example" || verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the re-issue must be the green reader jump: %+v", verdict.Reader.Desired)
	}
}

// An inconclusive blue/green view (describe failed → Checked=false)
// during an open window must NOT be read as a vanished deployment. With
// source 0 still silent (no COMPLETED), the window keeps serving green
// instead of a premature return to the source.
func TestBlueGreenInconclusiveViewDoesNotReturn(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// Fresh RDS Success, but the blue/green describe errored: absent
		// but NOT conclusive.
		s.RDS.BlueGreen = observe.BlueGreenObservation{Err: "throttled"}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase == "Completed" {
		t.Fatalf("an inconclusive describe must not trigger a return: %+v", verdict)
	}
	if verdict.Target.Desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("the window must keep serving green: %+v", verdict.Target.Desired)
	}
}

// metadataFunc's explicit COMPLETED allows the return on its own, even with
// the RDS view absent. A freshly produced answer is stamped at this pass, so
// the "checkpoint newer than completion" gate defers the jump exactly one
// discovery pass; the recorded completion then releases it.
func TestBlueGreenMetadataFuncCompletedAllowsReturnAlone(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Resource.Status.BlueGreen.MetadataFunc = nil
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenCompleted}
	first := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if first.Phase != v1alpha1.BlueGreenSettling || first.Target.Desired.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("a completion produced this pass must hold until a newer checkpoint: %+v", first)
	}

	completedAt := metav1.NewTime(s.Now)
	s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-test-1",
		State:                v1alpha1.BlueGreenMetadataFuncCompleted,
		RawStatus:            blueGreenCompleted,
		ObservedAt:           &completedAt,
	}
	s.MetadataFunc = nil
	s.Now = s.Now.Add(time.Second)
	freshCheckpoint := metav1.NewTime(s.Now.Add(-100 * time.Millisecond))
	s.Resource.Status.Topology.LastDiscovery.ObservedAt = &freshCheckpoint
	second := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if second.Phase != v1alpha1.BlueGreenSettling || second.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		second.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
		t.Fatalf("the recorded completion plus a newer checkpoint must release the return: %+v", second)
	}
}

// The durable green record lets Prepared and its fast tick survive a
// Skipped RDS pass. A deployment seen once keeps 1s ticks and keeps the
// window able to jump — no waiting for the next 60s refresh.
func TestBlueGreenPreparedSurvivesSkippedPass(t *testing.T) {
	// Fresh pass sees the deployment: Prepared, and the green record projects.
	fresh := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
	})
	fv := decideBlueGreenSnapshot(fresh, decideEvidenceSnapshot(fresh), decideHealthSnapshot(fresh))
	if fv.Phase != "Prepared" || fv.Tick != tickCounting {
		t.Fatalf("a fresh deployment must be Prepared at the fast tick: %+v", fv)
	}
	// Next pass reads the still-Fresh durable RDS cache: still Prepared,
	// still 1s. A target SQL checkpoint alone must not open Prepared.
	skipped := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView("AVAILABLE")
		view.FromCache = true
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, FromCache: true, BlueGreen: view}
	})
	sv := decideBlueGreenSnapshot(skipped, decideEvidenceSnapshot(skipped), decideHealthSnapshot(skipped))
	if sv.Phase != "Prepared" || sv.Tick != tickCounting {
		t.Fatalf("the durable record must keep Prepared alive on a Skipped pass: %+v", sv)
	}

	checkpointOnly := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
		setTargetDiscovery(s, "bgd-test-1", "db-1-green", nil, map[string]string{
			"db-1-green": "db-1-green.abc.example",
		})
	})
	if verdict := decideBlueGreenSnapshot(checkpointOnly, decideEvidenceSnapshot(checkpointOnly), decideHealthSnapshot(checkpointOnly)); verdict.Phase == v1alpha1.BlueGreenPrepared {
		t.Fatalf("a target SQL checkpoint without Fresh RDS deployment evidence must not open Prepared: %+v", verdict)
	}
}

func TestBlueGreenPreparedSurvivesUncheckedCadenceBoundary(t *testing.T) {
	prepared := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
			Phase:                v1alpha1.BlueGreenPrepared,
			DeploymentIdentifier: "bgd-test-1",
		}
		// The B/G cache expired at the exact periodic boundary, but the worker's
		// replacement observation has not been saved yet. This is Unchecked,
		// not a checked statement that the deployment disappeared.
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess}
	})

	heldVerdict := decideBlueGreenSnapshot(prepared, decideEvidenceSnapshot(prepared), decideHealthSnapshot(prepared))
	held := decideSnapshot(prepared)
	if held.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared || heldVerdict.Tick != tickCounting {
		t.Fatalf("an unchecked cadence boundary must preserve Prepared: verdict=%+v report=%+v", heldVerdict, held.Report.BlueGreen)
	}
	if got, want := heldVerdict.Observation.TargetDiscovery.NotBefore, prepared.Now.Add(3*time.Second); !got.Equal(want) {
		t.Fatalf("unchecked Prepared target discovery notBefore = %v, want the steady pace %v", got, want)
	}
	if held.Report.BlueGreen.DeploymentIdentifier != prepared.Resource.Status.BlueGreen.DeploymentIdentifier ||
		held.Report.BlueGreen.Source != "" || held.Report.BlueGreen.CommittedCoordinate != "" ||
		!reflect.DeepEqual(held.Writer.Desired.BackendHosts, prepared.Published.Writer.Desired.BackendHosts) ||
		!reflect.DeepEqual(held.Reader.Desired.BackendHosts, prepared.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unchecked cadence boundary changed lifecycle or routing: %+v", held)
	}

	absent := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen = prepared.Resource.Status.BlueGreen
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			BlueGreen: observe.BlueGreenObservation{Checked: true},
		}
	})
	closed := decideSnapshot(absent)
	if closed.Report.BlueGreen.Phase != "" {
		t.Fatalf("a checked absence must close Prepared exactly once: %+v", closed.Report.BlueGreen)
	}
	absent.Resource.Status.BlueGreen = closed.Report.BlueGreen
	absent.Monitor = observe.MonitorObservation{}
	absent.SourceMonitor = observe.MonitorObservation{}
	absent.BlueGreenTargetMonitor = observe.MonitorObservation{}
	absent.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	stable := decideSnapshot(absent)
	if !reflect.DeepEqual(stable.Report.BlueGreen, closed.Report.BlueGreen) {
		t.Fatalf("the pass after checked absence changed B/G status again: first=%+v second=%+v", closed.Report.BlueGreen, stable.Report.BlueGreen)
	}
}

func TestBlueGreenPresenceSeparatesUncheckedFromAbsent(t *testing.T) {
	tests := []struct {
		name string
		view observe.BlueGreenObservation
		want blueGreenDeploymentPresence
	}{
		{name: "not checked", view: observe.BlueGreenObservation{}, want: blueGreenDeploymentUnchecked},
		{name: "error", view: observe.BlueGreenObservation{Checked: true, Err: "throttled"}, want: blueGreenDeploymentUnchecked},
		{name: "partial absence", view: observe.BlueGreenObservation{Checked: true, Partial: true}, want: blueGreenDeploymentUnchecked},
		{name: "partial presence", view: observe.BlueGreenObservation{Checked: true, Partial: true, Exists: true}, want: blueGreenDeploymentPresent},
		{name: "present", view: observe.BlueGreenObservation{Checked: true, Exists: true}, want: blueGreenDeploymentPresent},
		{name: "absent", view: observe.BlueGreenObservation{Checked: true}, want: blueGreenDeploymentAbsent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := blueGreenPresence(tt.view); got != tt.want {
				t.Fatalf("presence = %d, want %d for %+v", got, tt.want, tt.view)
			}
		})
	}
}

// A durable Confirmed cursor can use the Prepared checkpoint and coordinates
// even when the current RDS pass is cached.
func TestBlueGreenConfirmedUsesDurableGreenOnSkippedPass(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenConfirmed
	s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
	confirmedAt := metav1.NewTime(s.Now)
	s.Resource.Status.BlueGreen.ConfirmedAt = &confirmedAt
	s.Now = s.Now.Add(time.Second)
	view := s.RDS.BlueGreen
	view.FromCache = true
	s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, FromCache: true, BlueGreen: view}
	source := s.SourceMonitor.Hosts["db-1"]
	source.ReadOnly = true
	s.SourceMonitor.Hosts["db-1"] = source
	target := s.BlueGreenTargetMonitor.Hosts["green-writer"]
	target.ReadOnly = false
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = target
	rebuildCompatibilityMonitor(&s)

	switched := decideSnapshot(s)
	if switched.Report.BlueGreen.Phase != v1alpha1.BlueGreenSwitchingResume ||
		switched.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!switched.Writer.Publish {
		t.Fatalf("the confirmed writable Green must publish one switch: %+v", switched)
	}
}

// A prepared deployment does not steal a confirmed ordinary writer change.
func TestBlueGreenPreparedYieldsToConfirmedFailover(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		s.Resource.Spec.Discovery.Port = 5432
		s.Published.Writer = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 1, Role: contract.RoleWriter,
			BackendHosts: []string{"db-1.abc.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		s.Discovery.Endpoints = map[string]string{"db-1": "db-1.abc.example", "db-3": "db-3.abc.example"}
		s.Discovery.Port = 5432
		s.RDS.BlueGreen = observe.BlueGreenObservation{Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "AVAILABLE"}
		s.Discovery.Writer = "db-3"
		s.RDS.Writer = "db-3"
		s.Monitor.Hosts = map[string]observe.HostCheck{
			"db-1": {Reachable: false},
			"db-3": {Reachable: true},
		}
	})
	bg := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if bg.Phase != v1alpha1.BlueGreenPrepared || bg.OwnsWriter || bg.OwnsReader {
		t.Fatalf("an unconfirmed deployment must stay Prepared: %+v", bg)
	}
	writer := chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), bg, decideHealthSnapshot(s))
	if writer.Phase != v1alpha1.FailoverSwitching || !writer.Target.Publish || writer.NewWriter != "db-3" {
		t.Fatalf("a confirmed failover must switch above mere blue/green suspicion: %+v", writer)
	}
}

// An asymmetric deployment with no green reader falls the reader
// list back to the green writer coordinate — never an empty list.
func TestBlueGreenReaderFallsBackToGreenWriterWhenNoGreenReader(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		view := blueGreenView("SWITCHOVER_IN_PROGRESS") // only db-1-green (the writer)
		s.RDS.BlueGreen = view
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("no green reader must still route reads, not blank them: %+v", verdict.Reader)
	}
	if verdict.Reader.Desired.BackendHosts[0] != "db-1-green.abc.example" {
		t.Fatalf("reads must fall back to the green writer coordinate: %+v", verdict.Reader.Desired)
	}
}

// RDS instance metadata is not a reader-membership source. If SQL discovery
// did not provide a live reader list, even a reachable RDS instance must not
// be admitted or published as a reader.
func TestReadersDoNotUseRDSInstanceListAsMembershipSource(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{Spec: v1alpha1.PgBouncerAuroraSpec{
			TopologyPolicy: v1alpha1.TopologyPolicySpec{HealthyThreshold: 1},
		}}
		s.Resource.Spec.Discovery.Port = 5432
		// SQL discovery failed: no discovery writer/readers/endpoints.
		s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "connect timeout"}
		// RDS has a writer, a healthy reader, and a deleting instance, but it
		// cannot stand in for the missing live SQL membership result.
		s.RDS = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess, Writer: "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-1": {Status: "available", Endpoint: "db-1.rds", Port: 5432},
				"db-2": {Status: "available", Endpoint: "db-2.rds", Port: 5432},
				"db-9": {Status: "deleting", Endpoint: "db-9.rds", Port: 5432},
			},
		}
		s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"db-1": {Reachable: true},
			"db-2": {Reachable: true, ReadOnly: true}, // confirmed reader
		}}
		// db-2 is reachable, but that is insufficient without live SQL
		// membership evidence.
		recovering := metav1.NewTime(s.Now.Add(-6 * time.Second))
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
			"db-2": {Phase: v1alpha1.HealthUnknown, RecoveringSince: &recovering},
		}
		// no published reader yet: bootstrap.
	})
	ev := decideEvidenceSnapshot(s)
	for _, r := range ev.Readers {
		if r == "db-2" || r == "db-9" {
			t.Fatalf("RDS instances must not become reader candidates: %v", ev.Readers)
		}
	}
	verdict := decideReaders(productionSnapshot(s), ev, RoleTarget{Publish: true, Desired: contract.Desired{BackendHosts: []string{"db-1.rds"}}}, nil, nil, decideHealthSnapshot(s))
	for _, host := range verdict.Target.Desired.BackendHosts {
		if host == "db-2.rds" || host == "db-9.rds" {
			t.Fatalf("RDS instances must not be published as readers: %v", verdict.Target.Desired.BackendHosts)
		}
	}
}

// 잔여 2: the reader jump's one-shot stays
// on the wire until every reader Pod acks it, then normalizes to a reload
// — the reader mirror of the writer ack-gating.
func TestBlueGreenReaderJumpNormalizesOnlyAfterAllPodsAck(t *testing.T) {
	build := func(readerGens ...int64) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			// The readers already jumped: published on green, switch mode.
			s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
				ContractVersion: 1, DesiredGeneration: 4, Role: contract.RoleReader,
				BackendHosts: []string{"db-0-green.abc.example"}, BackendPort: 5432,
				ApplyMode: contract.ApplyModeSwitch,
			}}
			view := blueGreenView("SWITCHOVER_IN_PROGRESS")
			view.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0"}
			s.RDS.BlueGreen = view
			s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
			s.Workloads.Reader = roleWorkloadForGenerations("agent:test", s.Published.Reader.Desired, readerGens...)
		})
	}
	// One of two reader Pods still on the old generation: keep the switch.
	partial := decideBlueGreenSnapshot(build(4, 3), decideEvidenceSnapshot(build(4, 3)), decideHealthSnapshot(build(4, 3)))
	if partial.Reader.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("an unacked reader jump must stay on the wire: %+v", partial.Reader.Desired)
	}
	// Every reader Pod acked: normalize to a reload on the same green hosts.
	all := decideBlueGreenSnapshot(build(4, 4), decideEvidenceSnapshot(build(4, 4)), decideHealthSnapshot(build(4, 4)))
	if all.Reader.Desired.ApplyMode != contract.ApplyModeReload || all.Reader.Desired.BackendHosts[0] != "db-0-green.abc.example" {
		t.Fatalf("an acked reader jump must normalize to a reload on green: %+v", all.Reader.Desired)
	}
}

// The switchover's canonical rename briefly leaves every green reader
// coordinate unverified: the monitor has not probed the new labels yet
// while the old labels' missing gates confirm. The landed green reader
// wire must hold through that observation gap — not bounce to the green
// writer fallback and back (measured twice on the live switchover).
func TestBlueGreenReaderRenameGapHoldsWire(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "10.0.0.20")
		// Landed: readers serve the green reader's verified IP.
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 7, Role: contract.RoleReader,
			BackendHosts: []string{"10.0.0.50"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		view := blueGreenView("SWITCHOVER_IN_POST_PROCESSING")
		s.RDS.BlueGreen = view
		// Post-rename target SQL: the canonical labels replaced the -green ones.
		setTargetDiscovery(s, view.DeploymentIdentifier, "db-1", []string{"db-0"}, map[string]string{
			"db-1": "db-1.abc.example", "db-0": "db-0.abc.example",
		})
		// The monitor re-verified the renamed writer (same IP). The renamed
		// reader answered nothing verifiable yet.
		s.Monitor.Hosts["db-1"] = observe.HostCheck{
			Reachable: true, Identity: "db-1", Address: "10.0.0.20", AddressVerified: true, Port: 5432,
		}
		s.Monitor.Hosts["db-0"] = observe.HostCheck{}
		now := metav1.NewTime(s.Now)
		s.Resource.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
			{
				Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-1",
				DeploymentIdentifier: "bgd-test-1",
				Endpoint:             "db-1.abc.example", Port: 5432,
				Address: "10.0.0.20", ActiveCoordinate: "10.0.0.20",
				CoordinatePhase:  v1alpha1.BlueGreenCoordinateIPVerified,
				IdentityVerified: true, Reachable: true, AddressVerified: true,
				MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, LastObservedAt: &now},
			},
			{
				Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-0-green",
				DeploymentIdentifier: "bgd-test-1",
				Endpoint:             "db-0-green.abc.example", Port: 5432,
				Address: "10.0.0.50", ActiveCoordinate: "10.0.0.50",
				CoordinatePhase:  v1alpha1.BlueGreenCoordinateIPVerified,
				IdentityVerified: true, InRecovery: true,
				MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, LastObservedAt: &now},
			},
		}}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("the landed reader wire must stay owned and published: %+v", verdict.Reader)
	}
	if got := verdict.Reader.Desired.BackendHosts; len(got) != 1 || got[0] != "10.0.0.50" {
		t.Fatalf("an unverified rename gap must hold the published green reader, not bounce to the writer: %v", got)
	}
}

// The rename-gap hold must not swallow the designed writer fallback: a
// CONFIRMED negative — every green reader confirmed Unhealthy, or the
// readers genuinely gone from target SQL — still falls back to the green
// writer coordinate.
func TestBlueGreenReaderConfirmedLossStillFallsBackToWriter(t *testing.T) {
	build := func(unhealthyReader bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "10.0.0.20")
			s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
				ContractVersion: 1, DesiredGeneration: 7, Role: contract.RoleReader,
				BackendHosts: []string{"10.0.0.50"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
			}}
			view := blueGreenView("SWITCHOVER_IN_PROGRESS")
			s.RDS.BlueGreen = view
			readers := []string{}
			endpoints := map[string]string{"db-1-green": "db-1-green.abc.example"}
			if unhealthyReader {
				readers = append(readers, "db-0-green")
				endpoints["db-0-green"] = "db-0-green.abc.example"
			}
			setTargetDiscovery(s, view.DeploymentIdentifier, "db-1-green", readers, endpoints)
			s.Monitor.Hosts["db-1-green"] = observe.HostCheck{
				Reachable: true, Identity: "db-1-green", Address: "10.0.0.20", AddressVerified: true, Port: 5432,
			}
			now := metav1.NewTime(s.Now)
			members := []v1alpha1.BlueGreenMemberCoordinateStatus{{
				Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-1-green",
				DeploymentIdentifier: "bgd-test-1",
				Endpoint:             "db-1-green.abc.example", Port: 5432,
				Address: "10.0.0.20", ActiveCoordinate: "10.0.0.20",
				CoordinatePhase:  v1alpha1.BlueGreenCoordinateIPVerified,
				IdentityVerified: true, Reachable: true, AddressVerified: true,
				MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, LastObservedAt: &now},
			}}
			if unhealthyReader {
				s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Err: "connect timeout"}
				members = append(members, v1alpha1.BlueGreenMemberCoordinateStatus{
					Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-0-green",
					DeploymentIdentifier: "bgd-test-1",
					Endpoint:             "db-0-green.abc.example", Port: 5432,
					Address: "10.0.0.50", ActiveCoordinate: "10.0.0.50",
					CoordinatePhase:  v1alpha1.BlueGreenCoordinateIPVerified,
					IdentityVerified: true, InRecovery: true,
					MemberHealth: v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthUnhealthy, LastObservedAt: &now},
				})
			}
			s.Resource.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: members}
		})
	}
	for name, s := range map[string]scenarioSnapshot{
		"every reader confirmed Unhealthy": build(true),
		"readers gone from target SQL":     build(false),
	} {
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if !verdict.Reader.Publish || len(verdict.Reader.Desired.BackendHosts) != 1 ||
			verdict.Reader.Desired.BackendHosts[0] != "10.0.0.20" {
			t.Fatalf("%s: a confirmed loss must still fall back to the green writer: %+v",
				name, verdict.Reader.Desired.BackendHosts)
		}
	}
}

// 잔여 1: a coordinate WOBBLE (published on the green IP, this pass resolves
// the green DNS name) must NOT re-issue the reader jump — same physical
// green reader, different representation.
func TestBlueGreenReaderWobbleDoesNotReissue(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// Published on the verified IP.
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 4, Role: contract.RoleReader,
			BackendHosts: []string{"10.0.0.50"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers = map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.abc.example", Port: 5432, DBI: "db-GRN1"},
			"db-0-green": {Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0"},
		}
		view.TargetWriter = "db-1-green"
		s.RDS.BlueGreen = view
		// The monitor knows the green reader's IP is 10.0.0.50 (what we published).
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, Address: "10.0.0.50"}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Reader.Desired.ApplyMode == contract.ApplyModeSwitch {
		t.Fatalf("a coordinate wobble must not re-issue a pause-kill reader jump: %+v", verdict.Reader.Desired)
	}
}

func TestBlueGreenReaderKnownCoordinateChangeUsesReload(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 4, Role: contract.RoleReader,
			BackendHosts: []string{"10.0.0.50"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers["db-0-green"] = observe.RDSInstance{
			Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0",
		}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("a known reader coordinate representation change must reload, not switch: %+v", verdict.Reader.Desired)
	}
	if !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"db-0-green.abc.example"}) {
		t.Fatalf("the reload must publish the selected canonical coordinate: %v", verdict.Reader.Desired.BackendHosts)
	}
}

func TestBlueGreenSuppressionKeepsFailoverCursorAndSilent(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Endpoints["db-2"] = "db-2.abc.example"
	})
	blueGreen := BlueGreenVerdict{OwnsWriter: true, Source: "db-1.abc.example"}
	writer := chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), blueGreen, decideHealthSnapshot(s))
	if writer.Phase != v1alpha1.FailoverStable || writer.Target.Publish {
		t.Fatalf("a blue/green-owned writer movement must not surface as failover: %+v", writer)
	}

	s.Resource.Status.Failover = v1alpha1.FailoverStatus{
		Phase: v1alpha1.FailoverWaiting, OldWriter: "db-0", NewWriter: "db-1",
		SwitchedAt: &metav1.Time{Time: s.Now.Add(-time.Second)},
	}
	writer = chooseWriter(productionSnapshot(s), decideEvidenceSnapshot(s), blueGreen, decideHealthSnapshot(s))
	if writer.Phase != v1alpha1.FailoverWaiting || !writer.WindowOpen || writer.OldWriter != "db-0" || writer.NewWriter != "db-1" {
		t.Fatalf("suppression must preserve the open failover cursor and coordinates: %+v", writer)
	}

	next := s.Resource.Status
	next.Failover = failoverStatus(writer)
	next.BlueGreen.Source = blueGreen.Source
	for _, event := range allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, writer.Suppressed)) {
		if event.Source == logging.SourceFailover {
			t.Fatalf("a suppressed failover must not emit a phase event: %#v", event)
		}
	}

	s.Resource.Status.Failover = v1alpha1.FailoverStatus{Phase: v1alpha1.FailoverStable}
	next = s.Resource.Status
	next.BlueGreen.Source = blueGreen.Source
	next.BlueGreen.Phase = v1alpha1.BlueGreenSuspected
	next.Failover.Phase = v1alpha1.FailoverSwitching
	events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	found := false
	for _, event := range events {
		if event.Summary == "phase changed: Stable -> Switching" {
			found = true
		}
	}
	if !found {
		t.Fatalf("an unsuppressed failover must remain visible during suspicion: %#v", events)
	}
}

func TestMetadataFuncProjectionUsesProducedAnswerOnly(t *testing.T) {
	s := writerSnapshot(nil)
	s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncEmpty,
	}
	s.Discovery.Source = observe.DiscoverySourceCached
	s.MetadataFunc = nil
	held := reportBlueGreenSnapshot(s, BlueGreenVerdict{})
	if held.MetadataFunc == nil || held.MetadataFunc.State != v1alpha1.BlueGreenMetadataFuncEmpty {
		t.Fatalf("a pass without a produced answer must preserve the durable state: %+v", held.MetadataFunc)
	}
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInProgress}
	advanced := reportBlueGreenSnapshot(s, BlueGreenVerdict{})
	if advanced.MetadataFunc == nil || advanced.MetadataFunc.State != v1alpha1.BlueGreenMetadataFuncInProgress {
		t.Fatalf("a produced answer must advance the durable state even on a cached discovery pass: %+v", advanced.MetadataFunc)
	}

	s.Discovery.Source = observe.DiscoverySourceLive
	live := reportBlueGreenSnapshot(s, BlueGreenVerdict{})
	if live.MetadataFunc == nil || live.MetadataFunc.State != v1alpha1.BlueGreenMetadataFuncInProgress {
		t.Fatalf("changing the discovery source must not change the produced-answer projection: %+v", live.MetadataFunc)
	}
}

// The TARGET row's endpoint/port persist with the metadata result: they are
// the primary target-discovery bootstrap and must survive Skipped passes and
// restarts like every other durable observation.
func TestMetadataFuncProjectionCarriesTargetEndpoint(t *testing.T) {
	s := writerSnapshot(nil)
	s.Discovery.Source = observe.DiscoverySourceLive
	s.MetadataFunc = &observe.MetadataFuncCheck{
		Checked: true, Capable: true, Status: "AVAILABLE",
		TargetEndpoint: "green.cluster.example", TargetPort: 32133,
	}
	live := reportBlueGreenSnapshot(s, BlueGreenVerdict{})
	if live.MetadataFunc == nil || live.MetadataFunc.TargetEndpoint != "green.cluster.example" ||
		live.MetadataFunc.TargetPort != 32133 {
		t.Fatalf("the TARGET endpoint must persist with the metadata result: %+v", live.MetadataFunc)
	}

	// A cached pass keeps the persisted endpoint untouched.
	s.Resource.Status.BlueGreen.MetadataFunc = live.MetadataFunc
	s.Discovery.Source = observe.DiscoverySourceCached
	cached := reportBlueGreenSnapshot(s, BlueGreenVerdict{})
	if cached.MetadataFunc == nil || cached.MetadataFunc.TargetEndpoint != "green.cluster.example" {
		t.Fatalf("a cached pass must keep the persisted endpoint: %+v", cached.MetadataFunc)
	}
}

func TestMetadataFuncLifecycleVocabularyAndCompletedLatch(t *testing.T) {
	tests := []struct {
		raw  string
		want v1alpha1.BlueGreenMetadataFuncState
	}{
		{raw: "SWITCHOVER_INITIATED", want: v1alpha1.BlueGreenMetadataFuncInitiated},
		{raw: "SWITCHOVER_IN_PROGRESS", want: v1alpha1.BlueGreenMetadataFuncInProgress},
		{raw: "SWITCHOVER_IN_POST_PROCESSING", want: v1alpha1.BlueGreenMetadataFuncPostProcess},
		{raw: "SWITCHOVER_COMPLETED", want: v1alpha1.BlueGreenMetadataFuncCompleted},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			s := writerSnapshot(func(s *scenarioSnapshot) {
				if tt.want == v1alpha1.BlueGreenMetadataFuncCompleted {
					s.Resource.Status.BlueGreen.DeploymentIdentifier = "bgd-test-1"
					s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
				}
				s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: tt.raw}
			})
			got := reportMetadataFuncSnapshot(s)
			if got == nil || got.State != tt.want {
				t.Fatalf("metadataFunc %s = %+v, want %s", tt.raw, got, tt.want)
			}
		})
	}

	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Resource.Status.BlueGreen.DeploymentIdentifier = "bgd-test-1"
		s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-test-1",
			State:                v1alpha1.BlueGreenMetadataFuncCompleted,
			RawStatus:            blueGreenCompleted,
		}
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Err: "metadata unavailable after completion"}
	})
	got := reportMetadataFuncSnapshot(s)
	if got == nil || got.State != v1alpha1.BlueGreenMetadataFuncCompleted {
		t.Fatalf("a completed deployment must ignore a later metadataFunc error: %+v", got)
	}
}

func TestBlueGreenCompletedEpochRecoveryRequiresLiveCanonicalSQL(t *testing.T) {
	build := func(live bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{DeploymentIdentifier: "bgd-test-1"}
			s.RDS = observe.RDSObservation{
				Outcome: observe.RDSOutcomeSuccess,
				BlueGreen: observe.BlueGreenObservation{
					DeploymentIdentifier: "bgd-test-1",
					Checked:              true,
					Exists:               true,
					Status:               blueGreenCompleted,
				},
			}
			if !live {
				s.Discovery = observe.DiscoveryObservation{Source: observe.DiscoverySourceCached}
				return
			}
			s.Discovery = observe.DiscoveryObservation{
				Ran: true, Source: observe.DiscoverySourceLive, ObservedAt: s.Now,
				Writer: "db-1", Readers: []string{"db-0"},
				Endpoints: map[string]string{"db-1": "db-1.abc.example", "db-0": "db-0.abc.example"},
				Port:      5432,
			}
		})
	}

	withoutSQL := decideSnapshot(build(false))
	if withoutSQL.Report.BlueGreen.Phase == v1alpha1.BlueGreenCompleted {
		t.Fatalf("RDS completion alone must not recover an unseen epoch: %+v", withoutSQL.Report.BlueGreen)
	}

	withSQL := decideSnapshot(build(true))
	if withSQL.Report.BlueGreen.Phase != v1alpha1.BlueGreenCompleted ||
		withSQL.Report.BlueGreen.LastCompletedDeploymentIdentifier != "bgd-test-1" ||
		withSQL.Report.BlueGreen.CompletionSource != completionStartupRDS {
		t.Fatalf("live canonical SQL must recover the completed epoch once: %+v", withSQL.Report.BlueGreen)
	}
	for role, target := range map[string]RoleTarget{"writer": withSQL.Writer, "reader": withSQL.Reader} {
		if target.Desired.ApplyMode == contract.ApplyModeSwitch || target.Desired.ApplyMode == contract.ApplyModeResume {
			t.Fatalf("startup recovery replayed a destructive %s transition: %+v", role, target)
		}
	}
}

func TestMetadataFuncCompletedLatchIsDeploymentScoped(t *testing.T) {
	t.Run("same deployment error remains completed", func(t *testing.T) {
		s := canonicalReturnSnapshot(t)
		s.Discovery.Source = observe.DiscoverySourceLive
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Err: "metadata unavailable after completion"}
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if verdict.ReturnMode != v1alpha1.BlueGreenReturnReload || !verdict.Observation.TargetDiscovery.NotBefore.IsZero() {
			t.Fatalf("same-deployment completion must survive a later function error and stop target discovery: %+v", verdict)
		}
		if got := reportMetadataFuncSnapshot(s); got == nil || got.State != v1alpha1.BlueGreenMetadataFuncCompleted {
			t.Fatalf("same-deployment completion report must remain terminal: %+v", got)
		}
	})

	t.Run("new deployment does not inherit completion", func(t *testing.T) {
		s := writerSnapshot(func(s *scenarioSnapshot) {
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				DeploymentIdentifier: "bgd-old",
				MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
					State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted,
				},
			}
			view := blueGreenView("AVAILABLE")
			view.DeploymentIdentifier = "bgd-new"
			s.RDS.BlueGreen = view
			s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInitiated}
		})
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if verdict.Phase != v1alpha1.BlueGreenPrepared || verdict.Observation.TargetDiscovery.NotBefore.IsZero() {
			t.Fatalf("a new deployment must start Prepared with target discovery enabled: %+v", verdict)
		}
		if got := reportMetadataFuncSnapshot(s); got == nil || got.State != v1alpha1.BlueGreenMetadataFuncInitiated {
			t.Fatalf("a new deployment must report its own lifecycle: %+v", got)
		}
	})
}

func TestBlueGreenConfirmedWindowSurvivesMetadataGapAndPostProcessing(t *testing.T) {
	for _, check := range []observe.MetadataFuncCheck{
		{Checked: true, Capable: true},
		{Checked: true, Capable: true, Status: "SWITCHOVER_IN_POST_PROCESSING"},
	} {
		s := writerSnapshot(func(s *scenarioSnapshot) {
			confirmedAt := metav1.NewTime(s.Now.Add(-time.Second))
			s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
				DeploymentIdentifier: "bgd-test-1",
				Source:               "db-1.abc.example",
				ConfirmedAt:          &confirmedAt,
			}
			s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
			if check.Checked {
				seeded := check
				s.MetadataFunc = &seeded
			}
		})
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if !verdict.OwnsWriter || !verdict.OwnsReader || verdict.Phase == v1alpha1.BlueGreenPrepared {
			t.Fatalf("a confirmed window must retain ownership through metadata gaps: check=%+v verdict=%+v", check, verdict)
		}
	}
}

func TestMetadataFuncLifecyclePriority(t *testing.T) {
	initiated := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenInitiated}
	})
	verdict := decideBlueGreenSnapshot(initiated, decideEvidenceSnapshot(initiated), decideHealthSnapshot(initiated))
	if verdict.OwnsWriter || verdict.OwnsReader || verdict.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("INITIATED must prepare observation without owning traffic: %+v", verdict)
	}

	post := canonicalReturnSnapshot(t)
	post.Resource.Status.BlueGreen.MetadataFunc = nil
	post.Discovery = observe.DiscoveryObservation{
		Ran: true, Source: observe.DiscoverySourceLive, ObservedAt: post.Now,
		Writer: "db-1", Readers: []string{"db-0"},
		Endpoints: map[string]string{"db-1": "db-1.canonical.example", "db-0": "db-0.canonical.example"}, Port: 5432,
	}
	post.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: blueGreenPostProcessing}
	post.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Immediate: true, BlueGreen: blueGreenView(blueGreenCompleted)}
	verdict = decideBlueGreenSnapshot(post, decideEvidenceSnapshot(post), decideHealthSnapshot(post))
	if verdict.ReturnMode != "" || verdict.Target.Desired.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("POST_PROCESSING must override RDS COMPLETED and keep the committed wire: %+v", verdict)
	}
}

func canonicalReturnSnapshot(t *testing.T) scenarioSnapshot {
	t.Helper()
	s := writerSnapshot(nil)
	completedAt := metav1.NewTime(s.Now.Add(-2 * time.Second))
	confirmedAt := metav1.NewTime(s.Now.Add(-20 * time.Second))
	switchedAt := metav1.NewTime(s.Now.Add(-15 * time.Second))
	discoveredAt := metav1.NewTime(s.Now.Add(-time.Second))
	s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase:                v1alpha1.BlueGreenSettling,
		DeploymentIdentifier: "bgd-test-1",
		Source:               "db-1.abc.example",
		ConfirmedAt:          &confirmedAt,
		CommittedCoordinate:  "192.0.2.10",
		SwitchedAt:           &switchedAt,
		MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
			State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted, ObservedAt: &completedAt,
		},
		TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
			DeploymentIdentifier: "bgd-test-1", Writer: "db-1-green",
			Endpoints: map[string]string{"db-1-green": "db-1-green.example"}, Port: 5432, ObservedAt: &switchedAt,
		},
	}
	s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer: "db-1", Readers: []string{"db-0"},
		Endpoints: map[string]string{"db-1": "db-1.canonical.example", "db-0": "db-0.canonical.example"},
		Port:      5432, ObservedAt: &discoveredAt,
	}
	s.Discovery = observe.DiscoveryObservation{
		Ran: true, Source: observe.DiscoverySourceCached, ObservedAt: discoveredAt.Time,
		Writer: "db-1", Readers: []string{"db-0"},
		Endpoints: map[string]string{"db-1": "db-1.canonical.example", "db-0": "db-0.canonical.example"}, Port: 5432,
	}
	s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	s.Published.Writer.Desired.BackendHosts = []string{"192.0.2.10"}
	s.Published.Reader.Desired.BackendHosts = []string{"192.0.2.20"}
	s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-1":                 {Reachable: true, Address: "192.0.2.10", Port: 5432},
		"db-0":                 {Reachable: true, ReadOnly: true, InRecovery: true, Address: "192.0.2.20", Port: 5432},
		clusterWriterProbeName: {Reachable: true, Address: "192.0.2.10", Port: 5432},
		clusterReaderProbeName: {Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.20", Port: 5432},
	}}
	setMonitorLanesFromMerged(&s)
	seedEstablishedHealth(&s)
	return s
}

func TestBlueGreenCanonicalReturnRequiresPostCompletionSQLAndHealthyRoles(t *testing.T) {
	t.Run("checkpoint before completion holds", func(t *testing.T) {
		s := canonicalReturnSnapshot(t)
		before := metav1.NewTime(s.Now.Add(-3 * time.Second))
		s.Resource.Status.Topology.LastDiscovery.ObservedAt = &before
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if verdict.ReturnMode != "" || verdict.Target.Desired.BackendHosts[0] != "192.0.2.10" {
			t.Fatalf("pre-completion SQL must hold the committed Green wire: %+v", verdict)
		}
	})

	for _, tc := range []struct {
		name    string
		address string
		port    int32
	}{
		{name: "different IP", address: "192.0.2.99", port: 5432},
		{name: "different port", address: "192.0.2.10", port: 6432},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := canonicalReturnSnapshot(t)
			check := s.Monitor.Hosts["db-1"]
			check.Address, check.Port = tc.address, tc.port
			s.Monitor.Hosts["db-1"] = check
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.ReturnMode != v1alpha1.BlueGreenReturnReload || verdict.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
				t.Fatalf("canonical health must allow return regardless of observed address: %+v", verdict)
			}
		})
	}

	t.Run("post-completion match returns both roles with reload", func(t *testing.T) {
		s := canonicalReturnSnapshot(t)
		verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
		if verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
			!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1.canonical.example"}) ||
			!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"db-0.canonical.example"}) ||
			verdict.Target.Desired.ApplyMode != contract.ApplyModeReload ||
			verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
			t.Fatalf("matching canonical SQL and monitor facts must publish reload-only targets: %+v", verdict)
		}
	})
}

// Jump 2 rejects direct facts that do not prove post-completion observation time.
func TestJumpTwoRejectsPreCompletionDirectSample(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	syncLegacyObservation(&s)
	preCompletion := s.Now.Add(-3 * time.Second)
	for key, sample := range s.DirectLevels.Samples {
		sample.StartedAt = preCompletion
		sample.ObservedAt = preCompletion
		s.DirectLevels.Samples[key] = sample
	}
	for index := range s.DirectEdges {
		s.DirectEdges[index].StartedAt = preCompletion
		s.DirectEdges[index].ObservedAt = preCompletion
	}
	s.Monitor = observe.MonitorObservation{}
	s.SourceMonitor = observe.MonitorObservation{}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.ReturnMode != "" || verdict.Target.Desired.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("a direct sample without post-completion provenance opened Jump 2: %+v", verdict)
	}
}

func TestMetadataFuncEventsAreChangeOnly(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		s.Resource.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
			State: v1alpha1.BlueGreenMetadataFuncEmpty,
		}
		s.MetadataFunc = &observe.MetadataFuncCheck{
			Checked:    true,
			Capable:    true,
			Status:     blueGreenInProgress,
			GreenRetry: true,
			SourceErr:  "source connection refused",
		}
	})
	next := s.Resource.Status
	next.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncInProgress, RawStatus: blueGreenInProgress,
	}
	events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	if len(events) != 1 || events[0].Summary != "metadataFunc state changed: Empty -> InProgress" || events[0].Err != nil {
		t.Fatalf("metadataFunc state change event = %#v", events)
	}
	if got := events[0].Attrs; !reflect.DeepEqual(got, []any{
		"rawStatus", blueGreenInProgress,
		"metadataSource", "green-writer-fallback",
	}) {
		t.Fatalf("fallback success must expose only the final Green source: %#v", got)
	}

	s.Resource.Status = next
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)); len(events) != 0 {
		t.Fatalf("an unchanged metadataFunc state must be silent: %#v", events)
	}
	completed := next
	completed.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted,
	}
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), completed, false))
	if len(events) != 1 || events[0].Summary != "metadataFunc state changed: InProgress -> Completed" || events[0].Err != nil {
		t.Fatalf("metadataFunc completion event = %#v", events)
	}

	s.Resource.Status = completed
	failed := completed
	failed.BlueGreen.DeploymentIdentifier = "bgd-test-1"
	failed.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncError, Error: "permission denied",
	}
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), failed, false))
	if len(events) != 1 || events[0].Err == nil {
		t.Fatalf("the first metadataFunc error must emit one ERROR event: %#v", events)
	}
	// Without a known deployment the same error is the normal post-deletion
	// steady state: the transition stays informational.
	quietFailed := completed
	quietFailed.BlueGreen.DeploymentIdentifier = ""
	quietFailed.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncError, Error: "metadata gone",
	}
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), quietFailed, false))
	if len(events) != 1 || events[0].Err != nil {
		t.Fatalf("a metadata error without a deployment must stay INFO: %#v", events)
	}
	s.Resource.Status = failed
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), failed, false)); len(events) != 0 {
		t.Fatalf("the same metadataFunc error must not repeat: %#v", events)
	}

	recovered := failed
	recovered.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted}
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), recovered, false))
	if len(events) != 1 || events[0].Summary != "metadataFunc state changed: Error -> Completed" || events[0].Err != nil {
		t.Fatalf("metadataFunc recovery must emit one INFO event: %#v", events)
	}
}

func TestBlueGreenOwnershipFreezesOrdinaryReaderState(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.Resource.Status.Topology.Readers = []string{"db-0"}
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example"}
		s.Discovery = observe.DiscoveryObservation{
			Ran: true, Source: observe.DiscoverySourceLive, Writer: "db-1",
			Endpoints: map[string]string{"db-1": "db-1.abc.example"}, Port: 5432,
		}
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS")
	})

	decision := decideSnapshot(s)
	if !reflect.DeepEqual(decision.Report.Topology.Readers, []string{"db-0"}) {
		t.Fatalf("blue/green ownership must preserve durable ordinary reader members: %v", decision.Report.Topology.Readers)
	}
	for name := range decision.Observation.Monitor.Targets {
		if name == "192.0.2.20" {
			t.Fatalf("an IP coordinate must never become a monitor identity key: %v", decision.Observation.Monitor.Targets)
		}
	}
}

// SQL discovery can fail while RDS and monitor report a new writable writer.
// Neither auxiliary source may replace the missing SQL topology truth.
func TestWriterRDSAndMonitorNeverSwitchWithoutSQL(t *testing.T) {
	build := func(monitorConfirms bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			// SQL discovery failed; RDS stands in with a new writer db-2.
			s.Discovery = observe.DiscoveryObservation{Ran: true, Err: "connect timeout",
				Endpoints: map[string]string{"db-2": "db-2.abc.example"}, Port: 5432}
			s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-2",
				Instances: map[string]observe.RDSInstance{"db-2": {Endpoint: "db-2.abc.example", Port: 5432, Status: "available"}}}
			if monitorConfirms {
				s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{"db-2": {Reachable: true}}}
			} else {
				s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
			}
		})
	}
	for _, snapshot := range []scenarioSnapshot{build(false), build(true)} {
		verdict := decideWriter(productionSnapshot(snapshot), decideEvidenceSnapshot(snapshot), decideHealthSnapshot(snapshot))
		if verdict.Target.Publish || verdict.Phase != v1alpha1.FailoverStable || verdict.Tick != 0 {
			t.Fatalf("RDS-only writer must remain invisible to failover: %+v", verdict)
		}
	}
}

func TestEvidenceRDSOnlyAlwaysAbstains(t *testing.T) {
	build := func(check *observe.HostCheck) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			s.Discovery = observe.DiscoveryObservation{}
			s.RDS = observe.RDSObservation{
				Outcome: observe.RDSOutcomeSuccess,
				Writer:  "db-2",
				Instances: map[string]observe.RDSInstance{
					"db-0": {Endpoint: "db-0.abc.example", Port: 5432, Status: "available"},
					"db-2": {Endpoint: "db-2.abc.example", Port: 5432, Status: "available"},
				},
			}
			s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
			if check != nil {
				s.Monitor.Hosts["db-2"] = *check
			}
		})
	}

	for _, snapshot := range []scenarioSnapshot{
		build(nil),
		build(&observe.HostCheck{Reachable: false, Err: "timeout"}),
		build(&observe.HostCheck{Reachable: true, ReadOnly: true}),
		build(&observe.HostCheck{Reachable: true}),
	} {
		verdict := decideEvidenceSnapshot(snapshot)
		if proceedable(verdict) {
			t.Fatalf("an unconfirmed RDS-only writer must not become actionable topology: %+v", verdict)
		}
		if len(verdict.Readers) != 0 {
			t.Fatalf("an RDS-only writer must not contribute reader membership: %+v", verdict)
		}
	}
}

func TestMonitorOnlyPassContinuesOpenFailoverWithoutRDSRearbitration(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery = observe.DiscoveryObservation{}
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
		s.Published.Reader.Desired.BackendHosts = []string{"db-0.abc.example", "db-2.abc.example"}
		s.Resource.Status.Topology = v1alpha1.TopologyStatus{
			Confidence: ConfidenceConfirmed,
			Writer:     "db-2",
			Readers:    []string{"db-0", "db-2"},
		}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		// The periodic RDS cache still carries the pre-failover writer. This
		// monitor-only pass must use it only as auxiliary metadata, never as a
		// replacement topology observation.
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-0": {Endpoint: "db-0.abc.example", Port: 5432, Status: "available"},
				"db-1": {Endpoint: "db-1.abc.example", Port: 5432, Status: "available"},
				"db-2": {Endpoint: "db-2.abc.example", Port: 5432, Status: "available"},
			},
		}
		s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"db-0": {Reachable: true, ReadOnly: true},
			"db-1": {Reachable: true, ReadOnly: true},
			"db-2": {Reachable: true},
		}}
	})

	d := decideSnapshot(s)
	if got := d.Writer.Desired.BackendHosts; !d.Writer.Publish || !reflect.DeepEqual(got, []string{"db-2.abc.example"}) {
		t.Fatalf("monitor-only continuation moved the established writer: %+v", d.Writer)
	}
	if d.Report.Failover.Phase != v1alpha1.FailoverSettling {
		t.Fatalf("the durable window must settle from direct monitor facts: %+v", d.Report.Failover)
	}
	if got := d.Reader.Desired.BackendHosts; !d.Reader.Publish || !reflect.DeepEqual(got, []string{"db-0.abc.example", "db-1.abc.example"}) {
		t.Fatalf("the window's one reader swap was not preserved: %+v", d.Reader)
	}
	if d.Report.Topology.Writer != "db-2" || d.Report.Topology.Confidence != ConfidenceUnknown {
		t.Fatalf("monitor-only pass must preserve routing but report missing evidence: %+v", d.Report.Topology)
	}
}

func TestFailoverWindowKeepsPromotedWriterAsReaderFallbackUntilOldWriterHealthy(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery.Writer = "db-2"
		s.Discovery.Readers = []string{"db-0"}
		s.Published.Writer.Desired.BackendHosts = []string{"db-2.abc.example"}
		s.Published.Reader.Desired.BackendHosts = []string{"db-1.abc.example"}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverWaiting,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"db-1": {Reachable: false},
			"db-2": {Reachable: true},
			"db-0": {Reachable: true, ReadOnly: true},
		}}
	})

	d := decideSnapshot(s)
	if got := d.Reader.Desired.BackendHosts; !d.Reader.Publish || !reflect.DeepEqual(got, []string{"db-0.abc.example", "db-2.abc.example"}) {
		t.Fatalf("failover must retain unrelated readers and overlay the promoted writer: %+v", d.Reader)
	}
}

func TestMonitorOnlyPassReissuesCheckpointedFailoverBeforePublish(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.Discovery = observe.DiscoveryObservation{}
		switchedAt := metav1.NewTime(s.Now.Add(-time.Second))
		s.Resource.Status.Failover = v1alpha1.FailoverStatus{
			Phase:      v1alpha1.FailoverSwitching,
			OldWriter:  "db-1",
			NewWriter:  "db-2",
			SwitchedAt: &switchedAt,
		}
		// The checkpoint is durable but the ConfigMap still names db-1.
		s.Published.Writer.Desired.BackendHosts = []string{"db-1.abc.example"}
		s.RDS = observe.RDSObservation{
			Outcome:   observe.RDSOutcomeSuccess,
			FromCache: true,
			Writer:    "db-1",
			Instances: map[string]observe.RDSInstance{
				"db-1": {Endpoint: "db-1.abc.example", Port: 5432, Status: "available"},
				"db-2": {Endpoint: "db-2.abc.example", Port: 5432, Status: "available"},
			},
		}
		s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"db-1": {Reachable: true, ReadOnly: true},
		}}
	})

	d := decideSnapshot(s)
	if !d.Writer.Publish || d.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(d.Writer.Desired.BackendHosts, []string{"db-2.abc.example"}) {
		t.Fatalf("checkpointed failover command was not reissued: %+v", d.Writer)
	}
	if d.Report.Failover.Phase != v1alpha1.FailoverSwitching || d.Report.Failover.NewWriter != "db-2" {
		t.Fatalf("checkpointed failover record was not preserved: %+v", d.Report.Failover)
	}
}

// An unacked reader one-shot must not be overwritten by a new
// switch generation when the coordinate is momentarily unknown.
func TestBlueGreenReaderUnackedOneShotSurvivesCoordinateBlip(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// A reader jump is on the wire (switch mode, gen 4) but not acked.
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 4, Role: contract.RoleReader,
			BackendHosts: []string{"db-0-green.abc.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeSwitch,
		}}
		s.Workloads.Reader = observe.RoleWorkload{Pods: []observe.PodFact{{Name: "r0", HasAck: true, Ack: contract.Ack{AppliedGeneration: 3}}}}
		// Coordinate momentarily unknown: RDS Skipped, no durable green.
		s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Reader.Desired.ApplyMode != contract.ApplyModeSwitch || verdict.Reader.Desired.DesiredGeneration != 4 {
		t.Fatalf("an unacked one-shot must survive a coordinate blip, not be re-issued: %+v", verdict.Reader.Desired)
	}
}

// With no green reader, a partial publish (readers still on old
// blue) re-issues the green WRITER fallback rather than normalizing blue.
func TestBlueGreenZeroGreenReaderPartialPublishReissuesFallback(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		// Readers still on old blue (partial publish); only the green writer
		// exists (no green reader).
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 1, Role: contract.RoleReader,
			BackendHosts: []string{"db-0.abc.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		s.RDS.BlueGreen = blueGreenView("SWITCHOVER_IN_PROGRESS") // only db-1-green (writer)
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Reader.Desired.BackendHosts[0] != "db-1-green.abc.example" || verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("a zero-green-reader partial publish must re-issue the writer fallback jump: %+v", verdict.Reader.Desired)
	}
}

// After a zero-green-reader writer fallback lands, a
// later-appearing green reader must upgrade the reader list — the writer
// fallback must not read as "landed" once a real green reader exists.
func TestBlueGreenReaderFallbackUpgradesWhenGreenReaderAppears(t *testing.T) {
	// State: readers currently on the green WRITER fallback (a prior pass
	// with no green reader), reloaded (acked one-shot already normalized).
	s := writerSnapshot(func(s *scenarioSnapshot) {
		openWindow(s, "db-1-green.abc.example")
		s.Published.Reader = observe.RolePublished{Exists: true, Desired: contract.Desired{
			ContractVersion: 1, DesiredGeneration: 2, Role: contract.RoleReader,
			BackendHosts: []string{"db-1-green.abc.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
		}}
		// Now a green reader appears in the view.
		view := blueGreenView("SWITCHOVER_IN_PROGRESS")
		view.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0"}
		s.RDS.BlueGreen = view
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Reader.Desired.BackendHosts[0] != "db-0-green.abc.example" {
		t.Fatalf("a newly-appeared green reader must upgrade the fallback to the reader list: %+v", verdict.Reader.Desired)
	}
	// After landing on Green, every membership change is a plain reload. Only
	// the first source-to-Green jump is a pause-kill one-shot.
	if verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("an in-green upgrade must be a plain reload: %+v", verdict.Reader.Desired)
	}
}

// (T2 reclaim): a serving Pod that has not acked the published
// generation within T2 is reclaimed; a converged Pod, a holding Pod, and a
// Pod younger than T2 are all left alone.
func TestDecideReclaimTargetsOnlyStuckPods(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-time.Minute)).Time   // older than T2
	young := metav1.NewTime(now.Add(-time.Second)).Time // younger than T2
	s := scenarioSnapshot{
		Now:      now,
		Resource: &v1alpha1.PgBouncerAurora{},
		Published: observe.PublishedObservation{
			Writer: observe.RolePublished{Exists: true, PublishedAt: old, Desired: contract.Desired{DesiredGeneration: 5}},
		},
		Workloads: observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
			{Name: "stuck-old", CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 4}},                                // old gen -> reclaim
			{Name: "no-ack-old", CreatedAt: old, HasAck: false},                                                                       // no ack -> reclaim
			{Name: "error-old", CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 5, State: contract.AckStateError}}, // error -> reclaim
			{Name: "converged", CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 5, State: contract.AckStateReady}}, // keep
			{Name: "holding", CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 5, State: contract.AckStateHolding}}, // keep
			{Name: "young-stuck", CreatedAt: young, HasAck: false},                                                                    // too young -> keep
			{Name: "deleting", CreatedAt: old, Deleting: true},                                                                        // already going -> keep
		}}},
	}
	got, _ := decideReclaim(productionSnapshot(s))
	want := map[string]bool{"stuck-old": true, "no-ack-old": true, "error-old": true}
	if len(got) != len(want) {
		t.Fatalf("reclaim set = %v, want %v", got, want)
	}
	for _, target := range got {
		if !want[target.Name] {
			t.Fatalf("reclaimed a Pod that should be kept: %s (all: %v)", target.Name, got)
		}
	}
}

// T2 runs from the LATER of Pod creation and generation-publish time: a
// long-serving Pod that acked the previous generation is NOT reclaimed the
// instant a new generation is published.
func TestDecideReclaimGivesGraceFromPublishTime(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-time.Hour)).Time // long-serving, age >> T2
	base := func(publishedAt time.Time) scenarioSnapshot {
		return scenarioSnapshot{
			Now:      now,
			Resource: &v1alpha1.PgBouncerAurora{},
			Published: observe.PublishedObservation{
				Writer: observe.RolePublished{Exists: true, PublishedAt: publishedAt,
					Desired: contract.Desired{DesiredGeneration: 6}},
			},
			Workloads: observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
				// old Pod, still on the previous generation (5), not yet 6.
				{Name: "old-lagging", CreatedAt: old, HasAck: true,
					Ack: contract.Ack{AppliedGeneration: 5, State: contract.AckStateReady}},
			}}},
		}
	}

	// Generation 6 published just now: the old Pod gets its grace — not reclaimed.
	if got, _ := decideReclaim(productionSnapshot(base(now))); len(got) != 0 {
		t.Fatalf("a just-published generation must grace the lagging Pod: %v", got)
	}
	// Published more than T2 ago and still lagging: reclaimed.
	if got, _ := decideReclaim(productionSnapshot(base(now.Add(-time.Minute)))); len(got) != 1 || got[0].Name != "old-lagging" {
		t.Fatalf("past T2 from publish a lagging Pod must be reclaimed: %v", got)
	}
}

// Fail-closed: a role with no known publish time is not
// reclaimed at all — the destructive T2 clock cannot be trusted without it,
// even for a Pod whose age is well past T2.
func TestDecideReclaimFailClosedWithoutPublishTime(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-time.Hour)).Time
	s := scenarioSnapshot{
		Now:      now,
		Resource: &v1alpha1.PgBouncerAurora{},
		Published: observe.PublishedObservation{
			// Exists but PublishedAt is the zero time (annotation missing/unparsable).
			Writer: observe.RolePublished{Exists: true, Desired: contract.Desired{DesiredGeneration: 5}},
		},
		Workloads: observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
			{Name: "ancient-stuck", CreatedAt: old, HasAck: false},
		}}},
	}
	if got, _ := decideReclaim(productionSnapshot(s)); len(got) != 0 {
		t.Fatalf("without a publish time nothing must be reclaimed (fail-closed): %v", got)
	}
}

// Availability: when every Pod in a role is stuck past
// T2, the last Ready Pod is kept so a common failure never drops the role to
// zero Ready. A not-Ready stuck Pod is still reclaimed.
func TestDecideReclaimKeepsLastReadyPod(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-time.Hour)).Time
	s := scenarioSnapshot{
		Now:      now,
		Resource: &v1alpha1.PgBouncerAurora{},
		Published: observe.PublishedObservation{
			Writer: observe.RolePublished{Exists: true, PublishedAt: old, Desired: contract.Desired{DesiredGeneration: 9}},
		},
		Workloads: observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
			// Two Ready-but-stuck Pods (serving old config, never acked gen 9)
			// and one not-Ready stuck Pod.
			{Name: "ready-a", UID: "ua", Ready: true, CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 8, State: contract.AckStateReady}},
			{Name: "ready-b", UID: "ub", Ready: true, CreatedAt: old, HasAck: true, Ack: contract.Ack{AppliedGeneration: 8, State: contract.AckStateReady}},
			{Name: "down-c", UID: "uc", Ready: false, CreatedAt: old, HasAck: false},
		}}},
	}
	got, _ := decideReclaim(productionSnapshot(s))
	names := map[string]bool{}
	for _, target := range got {
		names[target.Name] = true
		if target.UID == "" {
			t.Fatalf("reclaim target must carry a UID: %+v", target)
		}
	}
	// One Ready Pod is kept; the other Ready Pod and the down Pod are reclaimed.
	if len(got) != 2 || !names["down-c"] {
		t.Fatalf("expected the down Pod and exactly one Ready Pod reclaimed, keeping one Ready: %v", got)
	}
	if names["ready-a"] == names["ready-b"] {
		t.Fatalf("exactly one of the two Ready Pods must be kept: %v", got)
	}
}

// Deadline requeue: an unconverged Pod that has not yet
// crossed T2 makes control requeue right after its deadline, even when the
// discovery interval is much longer.
func TestDecideReclaimRequeuesBeforeDeadline(t *testing.T) {
	now := time.Unix(1752300000, 0)
	// Published 20s ago; T2 default is 30s, so ~10s of grace remains.
	publishedAt := now.Add(-20 * time.Second)
	s := scenarioSnapshot{
		Now:      now,
		Resource: &v1alpha1.PgBouncerAurora{},
		Published: observe.PublishedObservation{
			Writer: observe.RolePublished{Exists: true, PublishedAt: publishedAt, Desired: contract.Desired{DesiredGeneration: 3}},
		},
		Workloads: observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
			{Name: "lagging", CreatedAt: publishedAt, HasAck: false},
		}}},
	}
	got, requeue := decideReclaim(productionSnapshot(s))
	if len(got) != 0 {
		t.Fatalf("Pod still within T2 must not be reclaimed yet: %v", got)
	}
	if requeue <= 0 || requeue > 10*time.Second {
		t.Fatalf("requeue must fire around the ~10s remaining until T2, got %v", requeue)
	}
}

// The reclaim deadline is a control output: an unconverged Pod still within T2
// makes Decide requeue right after its deadline, even when the discovery
// interval is much longer.
func TestDecideRequeuesAtReclaimDeadline(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		// A discovery interval much longer than the T2 deadline.
		s.DiscoveryInterval = 5 * time.Minute
		// Published 20s ago; default T2 is 30s, so ~10s of grace remains.
		publishedAt := s.Now.Add(-20 * time.Second)
		s.Published = observe.PublishedObservation{
			Writer: observe.RolePublished{Exists: true, PublishedAt: publishedAt,
				Desired: contract.Desired{DesiredGeneration: 2}},
		}
		s.Workloads = observe.WorkloadObservation{Writer: observe.RoleWorkload{Pods: []observe.PodFact{
			{Name: "lagging", CreatedAt: publishedAt, HasAck: false},
		}}}
	})
	d := decideSnapshot(s)
	if len(d.ReclaimPods) != 0 {
		t.Fatalf("a Pod still within T2 must not be reclaimed yet: %v", d.ReclaimPods)
	}
	if d.RequeueAfter <= 0 || d.RequeueAfter > 10*time.Second {
		t.Fatalf("RequeueAfter must fire near the ~10s T2 deadline, not the 5m discovery interval: %v", d.RequeueAfter)
	}
}

func allStatusChangeEvents(events statusChangeEvents) []logging.Event {
	return append(append([]logging.Event(nil), events.Checkpoint...), events.Applied...)
}

// reportChangeEvents fires exactly once per durable state change: comparing
// the projection against what the pass read means an unchanged projection is
// silent, and empty prior phases normalize (""=Stable/Inactive) so a fresh CR
// never logs a fake transition.
func TestStatusChangeEventsFireOncePerChange(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
	})

	// Identical prior and next: silent.
	same := s.Resource.Status
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), same, false)); len(events) != 0 {
		t.Fatalf("an unchanged projection must be silent: %#v", events)
	}

	// A fresh CR whose projection lands on the normalized defaults: silent.
	next := v1alpha1.PgBouncerAuroraStatus{
		Failover: v1alpha1.FailoverStatus{Phase: v1alpha1.FailoverStable},
		Fallback: v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackInactive},
	}
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)); len(events) != 0 {
		t.Fatalf("normalized default phases must not log a transition: %#v", events)
	}

	// An absent health phase and explicit Unknown are the same semantic
	// state. Streak persistence may change, but INFO remains phase-change only.
	explicitUnknown := next
	explicitUnknown.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
		"db-0": {Phase: v1alpha1.HealthUnknown, FailureStreak: 1},
	}
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), explicitUnknown, false)); len(events) != 0 {
		t.Fatalf("empty -> explicit Unknown must not log a health transition: %#v", events)
	}
	s.Resource.Status = explicitUnknown
	nextUnknown := explicitUnknown
	nextUnknown.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
		"db-0": {Phase: v1alpha1.HealthUnknown, FailureStreak: 2},
	}
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), nextUnknown, false)); len(events) != 0 {
		t.Fatalf("Unknown streak changes must not log a health transition: %#v", events)
	}
	s.Resource.Status = v1alpha1.PgBouncerAuroraStatus{}

	// First topology, a health flip, and three phase movements: one each.
	healthy := v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, RecoveryStreak: 2}
	next = v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{
			Writer:  "db-1",
			Readers: []string{"db-0", "db-2"},
			Health:  map[string]v1alpha1.InstanceHealthStatus{"db-0": healthy},
		},
		Failover:  v1alpha1.FailoverStatus{Phase: v1alpha1.FailoverSwitching, OldWriter: "db-1", NewWriter: "db-2"},
		BlueGreen: v1alpha1.BlueGreenStatus{Phase: "Switching"},
		Fallback:  v1alpha1.FallbackStatus{Phase: v1alpha1.FallbackActive, TargetWriter: "db-1"},
	}
	events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	summaries := map[string]int{}
	for _, event := range events {
		summaries[event.Summary]++
	}
	for _, want := range []string{
		"topology established",
		"instance changed: db-0 Unknown -> Healthy",
		"phase changed: Stable -> Switching",
		"phase changed: None -> Switching",
		"phase changed: Inactive -> Active",
	} {
		if summaries[want] != 1 {
			t.Fatalf("expected exactly one %q, got %v (events=%#v)", want, summaries, events)
		}
	}

	// The change committed (prior = next): the same projection is silent.
	s.Resource.Status = next
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)); len(events) != 0 {
		t.Fatalf("a committed change must not log again: %#v", events)
	}

	// Observed topology moves after establishment: writer + readers events.
	moved := next
	moved.Topology.Writer = "db-2"
	moved.Topology.Readers = []string{"db-0"}
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), moved, false))
	summaries = map[string]int{}
	for _, event := range events {
		summaries[event.Summary]++
	}
	if summaries["observed writer changed"] != 1 || summaries["durable reader members changed"] != 1 {
		t.Fatalf("topology movement events = %v", summaries)
	}
}

func TestDurableReaderMembersEventOmitsZeroDiscoveryTime(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		s.Resource.Status.Topology.Readers = []string{"db-0", "db-1"}
	})
	next := s.Resource.Status
	next.Topology.Readers = []string{"db-0"}

	findEvent := func(events []logging.Event) logging.Event {
		t.Helper()
		for _, event := range events {
			if event.Summary == "durable reader members changed" {
				return event
			}
		}
		t.Fatalf("durable reader event missing: %#v", events)
		return logging.Event{}
	}
	hasAttr := func(event logging.Event, key string) bool {
		for i := 0; i+1 < len(event.Attrs); i += 2 {
			if event.Attrs[i] == key {
				return true
			}
		}
		return false
	}

	event := findEvent(allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)))
	if hasAttr(event, "discoveryObservedAt") {
		t.Fatalf("zero discovery time must be omitted: %#v", event.Attrs)
	}
	s.Discovery.ObservedAt = s.Now
	event = findEvent(allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)))
	if !hasAttr(event, "discoveryObservedAt") {
		t.Fatalf("valid discovery time must be retained: %#v", event.Attrs)
	}
}

func TestDebugEventReportsCapturedObservationProvenance(t *testing.T) {
	key := observe.DirectSubscriptionKey{Lane: observe.DirectLaneSource, Member: "db-1", Coordinate: "instance"}
	s := scenarioSnapshot{
		Monitor: observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"legacy-only": {Reachable: true},
		}},
		DirectEdges: []observe.DirectSample{{Key: key, Sequence: 1, Revision: 7}},
		DirectLevels: observe.DirectLevelView{Revision: 7, Samples: map[observe.DirectSubscriptionKey]observe.DirectSample{
			key: {Key: key, Sequence: 1, Revision: 7},
		}},
		ObservationToken: observe.ObservationToken{
			DiscoveryAttempt:       2,
			TargetDiscoveryAttempt: 3,
			MetadataFuncAttempt:    4,
		},
	}
	event := reportDebugEvents(s.production(), Decision{})[0]
	attrs := map[string]any{}
	for i := 0; i+1 < len(event.Attrs); i += 2 {
		key, ok := event.Attrs[i].(string)
		if ok {
			attrs[key] = event.Attrs[i+1]
		}
	}
	want := map[string]any{
		"directEdgeCount":         1,
		"directLevelCount":        1,
		"discoveryCaptured":       true,
		"targetDiscoveryCaptured": true,
		"metadataCaptured":        true,
	}
	for key, value := range want {
		if attrs[key] != value {
			t.Fatalf("%s = %#v, want %#v (attrs=%#v)", key, attrs[key], value, attrs)
		}
	}
}

func TestTopologySourceDisagreementEventsFireOnChangeOnly(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		s.RDS.Writer = "db-stale"
	})
	next := s.Resource.Status
	next.Topology = v1alpha1.TopologyStatus{
		Writer:     "db-1",
		Confidence: ConfidenceConfirmed,
		Conflicts:  []string{"sql writer db-1 differs from auxiliary rds writer db-stale"},
	}

	events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	if len(events) != 2 || events[0].Summary != "topology established" ||
		events[1].Summary != "topology source disagreement detected" {
		t.Fatalf("disagreement entry events = %#v", events)
	}
	s.Resource.Status = next
	if events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false)); len(events) != 0 {
		t.Fatalf("unchanged disagreement must be silent: %#v", events)
	}

	resolved := next
	resolved.Topology.Conflicts = nil
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), resolved, false))
	if len(events) != 1 || events[0].Summary != "topology source disagreement resolved" {
		t.Fatalf("disagreement resolution events = %#v", events)
	}
}

// Reader membership edits log one event per direction, silent when nothing
// changed.
func TestReaderMembershipEventsPerDirection(t *testing.T) {
	if events := readerMembershipEvents(ReaderVerdict{}); len(events) != 0 {
		t.Fatalf("an unchanged membership must be silent: %#v", events)
	}
	events := readerMembershipEvents(ReaderVerdict{
		Added:   []string{"db-3"},
		Removed: []string{"db-2"},
		Phase:   v1alpha1.ReaderSetRemoved,
	})
	if len(events) != 2 || events[0].Summary != "Removed: readers added" || events[1].Summary != "Removed: readers removed" {
		t.Fatalf("membership events = %#v", events)
	}
}

func TestReaderSetPhaseEventsIncludeTransitionInSummary(t *testing.T) {
	s := snapshotWith(func(s *scenarioSnapshot) {
		s.Resource = &v1alpha1.PgBouncerAurora{}
		s.Resource.Status.ReaderSet.Phase = v1alpha1.ReaderSetStable
	})
	next := s.Resource.Status
	next.ReaderSet.Phase = v1alpha1.ReaderSetVerifying

	events := allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	if len(events) != 1 || events[0].Summary != "set phase changed: Stable -> Verifying" {
		t.Fatalf("reader-set phase event = %#v", events)
	}

	s.Resource.Status = next
	next.ReaderSet.Phase = v1alpha1.ReaderSetStable
	events = allStatusChangeEvents(reportChangeEvents(productionSnapshot(s), next, false))
	if len(events) != 1 || events[0].Summary != "set phase changed: Verifying -> Stable" {
		t.Fatalf("reader-set completion event = %#v", events)
	}
}

// Demotion needs both count and duration. Three failures inside a 100ms
// window do not demote, while the same streak past the duration floor does.
// Recovery uses the same count-and-duration rule.
func TestHealthDemotionNeedsCountAndDurationTogether(t *testing.T) {
	s := snapshotWith(nil)
	s.Resource = &v1alpha1.PgBouncerAurora{}
	s.MonitorInterval = 10 * time.Second
	s.Monitor.Hosts = map[string]observe.HostCheck{"db-2": {Reachable: false, Err: "dip"}}

	// Three failures 100ms apart (a fast window): count satisfied, duration
	// not — the phase must stay Unknown.
	for pass := 0; pass < 3; pass++ {
		verdict := decideHealthSnapshot(s)
		s.Resource.Status.Topology.Health = verdict.Status
		s.Now = s.Now.Add(100 * time.Millisecond)
	}
	if got := s.Resource.Status.Topology.Health["db-2"]; got.Phase != v1alpha1.HealthUnknown || got.FailureStreak != 3 {
		t.Fatalf("300ms of failures must not demote: %+v", got)
	}

	// One more failure past the duration floor: now count AND duration hold.
	s.Now = s.Now.Add(defaultUnhealthyAfter)
	verdict := decideHealthSnapshot(s)
	if got := verdict.Status["db-2"]; got.Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("count+duration satisfied must demote: %+v", got)
	}
	s.Resource.Status.Topology.Health = verdict.Status

	// Recovery is symmetric — count AND floor: two successes 100ms apart
	// must NOT promote (a deleting instance can briefly answer probes),
	// but the same streak past the duration floor returns it.
	s.Monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	for pass := 0; pass < 2; pass++ {
		s.Now = s.Now.Add(100 * time.Millisecond)
		verdict = decideHealthSnapshot(s)
		s.Resource.Status.Topology.Health = verdict.Status
	}
	if got := s.Resource.Status.Topology.Health["db-2"]; got.Phase != v1alpha1.HealthUnhealthy || got.FailingSince != nil {
		t.Fatalf("200ms of successes must not promote yet (and must clear failingSince): %+v", got)
	}
	s.Now = s.Now.Add(defaultHealthyAfter)
	verdict = decideHealthSnapshot(s)
	if got := verdict.Status["db-2"]; got.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("count+floor satisfied must promote: %+v", got)
	}
}

// blueGreenViewWithReaders adds two Green readers for health-gate tests.
func blueGreenViewWithReaders(status string) observe.BlueGreenObservation {
	view := blueGreenView(status)
	view.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.abc.example", Port: 5432, DBI: "db-GRN0", Status: "available"}
	view.TargetMembers["db-2-green"] = observe.RDSInstance{Endpoint: "db-2-green.abc.example", Port: 5432, DBI: "db-GRN2", Status: "available"}
	return view
}

// The jump list is health-gated: only a monitor-confirmed Healthy
// target reader enters. Unhealthy and Unknown targets stay out.
func TestBlueGreenJumpExcludesConfirmedUnhealthyGreenReader(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenViewWithReaders("SWITCHOVER_IN_PROGRESS")
		s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
		s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: false}
		s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
		// db-0-green is confirmed Unhealthy; db-2-green is established Healthy.
		observedAt := metav1.NewTime(s.Now)
		s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
			"db-0-green": {Phase: v1alpha1.HealthUnhealthy, FailureStreak: 3, LastObservedAt: &observedAt},
		}
		setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("the jump must own and publish the readers: %+v", verdict.Reader)
	}
	hosts := verdict.Reader.Desired.BackendHosts
	if len(hosts) != 1 || hosts[0] != "db-2-green.abc.example" {
		t.Fatalf("only the confirmed-Healthy green reader may enter: %v", hosts)
	}
}

// Through the window, Green reader health keeps steering the list:
// an Unhealthy member leaves as a PLAIN RELOAD, its recovery re-admits it,
// and with no healthy green reader the list falls back to the green writer.
func TestBlueGreenWindowTracksGreenReaderHealth(t *testing.T) {
	serving := func(mutate func(s *scenarioSnapshot)) scenarioSnapshot {
		s := writerSnapshot(func(s *scenarioSnapshot) {
			view := blueGreenViewWithReaders("SWITCHOVER_IN_PROGRESS")
			s.RDS.BlueGreen = view
			s.Monitor.Hosts["db-0-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
			s.Monitor.Hosts["db-2-green"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
			openWindow(s, "db-1-green.abc.example")
			s.Resource.Status.BlueGreen.DeploymentIdentifier = view.DeploymentIdentifier
			confirmedAt := metav1.NewTime(s.Now.Add(-time.Minute))
			s.Resource.Status.BlueGreen.ConfirmedAt = &confirmedAt
			// The reader jump has landed and normalized: both green readers
			// are the published (acked) reload payload.
			s.Published.Reader.Desired.BackendHosts = []string{"db-0-green.abc.example", "db-2-green.abc.example"}
			s.Published.Reader.Desired.ApplyMode = contract.ApplyModeReload
			setTargetDiscoveryFromView(s, s.RDS.BlueGreen)
		})
		initial := decideSnapshot(s)
		s.Resource.Status = initial.Report
		if mutate != nil {
			mutate(&s)
		}
		return s
	}

	// One member confirmed Unhealthy: republished without it, plain reload.
	s := serving(func(s *scenarioSnapshot) {
		observedAt := metav1.NewTime(s.Now)
		setBlueGreenCoordinateHealth(t, s, "db-0-green", v1alpha1.InstanceHealthStatus{
			Phase: v1alpha1.HealthUnhealthy, FailureStreak: 3, LastObservedAt: &observedAt,
		})
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsReader || !verdict.Reader.Publish {
		t.Fatalf("window must keep owning the readers: %+v", verdict.Reader)
	}
	desired := verdict.Reader.Desired
	if len(desired.BackendHosts) != 1 || desired.BackendHosts[0] != "db-2-green.abc.example" {
		t.Fatalf("an Unhealthy green reader must leave the list: phase=%s writer=%+v hosts=%v certain=%v groups=%+v coordinates=%+v", verdict.Phase, verdict.Target, desired.BackendHosts, verdict.RolesCertain, verdict.RoleGroups, verdict.Coordinates)
	}
	if desired.ApplyMode != contract.ApplyModeReload || desired.DrainMillis != 0 {
		t.Fatalf("health reshapes must be a plain reload, never another pause-kill: %+v", desired)
	}

	// Both members confirmed Unhealthy: fall back to the green writer.
	s = serving(func(s *scenarioSnapshot) {
		observedAt := metav1.NewTime(s.Now)
		for _, name := range []string{"db-0-green", "db-2-green"} {
			setBlueGreenCoordinateHealth(t, s, name, v1alpha1.InstanceHealthStatus{
				Phase: v1alpha1.HealthUnhealthy, FailureStreak: 3, LastObservedAt: &observedAt,
			})
		}
	})
	verdict = decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if hosts := verdict.Reader.Desired.BackendHosts; len(hosts) != 1 || hosts[0] != "db-1-green.abc.example" {
		t.Fatalf("no healthy green reader must fall back to the green writer: %v", hosts)
	}

	// Recovery: with the fallback published, a recovered member re-admits.
	s = serving(func(s *scenarioSnapshot) {
		s.Published.Reader.Desired.BackendHosts = []string{"db-1-green.abc.example"}
		observedAt := metav1.NewTime(s.Now)
		since := metav1.NewTime(s.Now.Add(-time.Minute))
		setBlueGreenCoordinateHealth(t, s, "db-0-green", v1alpha1.InstanceHealthStatus{
			Phase: v1alpha1.HealthHealthy, RecoveryStreak: 2, RecoveringSince: &since, LastObservedAt: &observedAt,
		})
		setBlueGreenCoordinateHealth(t, s, "db-2-green", v1alpha1.InstanceHealthStatus{
			Phase: v1alpha1.HealthUnhealthy, FailureStreak: 3, LastObservedAt: &observedAt,
		})
	})
	verdict = decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if hosts := verdict.Reader.Desired.BackendHosts; len(hosts) != 1 || hosts[0] != "db-0-green.abc.example" {
		t.Fatalf("a recovered green reader must be re-admitted off the fallback: %v", hosts)
	}
	if verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("re-admission must be a plain reload: %+v", verdict.Reader.Desired)
	}
}

// Green instances are transient Blue/Green monitor targets rather than
// canonical topology members. Their health streaks still have to survive the
// status projection; otherwise every fast pass restarts at streak one and the
// window can never confirm an Unhealthy reader.
func TestBlueGreenGreenHealthPersistsAcrossDecisionPasses(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.BlueGreenTargetMonitor.Hosts["green-reader"] = observe.HostCheck{
		Identity: "green-reader", Port: 5432, Err: "probe failed",
	}
	rebuildCompatibilityMonitor(&s)

	for pass := int32(1); pass <= defaultUnhealthyThreshold; pass++ {
		decision := decideSnapshot(s)
		status := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader").MemberHealth
		if status.FailureStreak != pass {
			t.Fatalf("pass %d failure streak = %d, want %d", pass, status.FailureStreak, pass)
		}
		s.Resource.Status = decision.Report
		s.Now = s.Now.Add(100 * time.Millisecond)
	}

	s.Now = s.Now.Add(defaultUnhealthyAfter)
	decision := decideSnapshot(s)
	if status := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader").MemberHealth; status.Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("count+duration must demote the persisted green reader: %+v", status)
	}
	if hosts := decision.Reader.Desired.BackendHosts; !reflect.DeepEqual(hosts, []string{"10.0.1.11"}) {
		t.Fatalf("the last Unhealthy green reader must fall back to the writer: %v", hosts)
	}
	if decision.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("green health reshaping must stay a plain reload: %+v", decision.Reader.Desired)
	}

	// Model apply and the next fast pass. The excluded member must retain its
	// Unhealthy verdict instead of returning as Unknown and being re-admitted.
	s.Resource.Status = decision.Report
	s.Published.Reader.Desired = decision.Reader.Desired
	s.Now = s.Now.Add(100 * time.Millisecond)
	next := decideSnapshot(s)
	if status := blueGreenCoordinateMember(t, next.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader").MemberHealth; status.Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("the next pass must retain excluded green health: %+v", status)
	}
	if hosts := next.Reader.Desired.BackendHosts; !reflect.DeepEqual(hosts, []string{"10.0.1.11"}) {
		t.Fatalf("the next pass must not re-admit the excluded green reader: %v", hosts)
	}
}

// A confirmed window with an unresolved target freezes the reader payload;
// ordinary membership cannot publish through the ownership boundary.
func TestBlueGreenConfirmedWindowFreezesReaderPayload(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	prepared := decideSnapshot(s)
	members := prepared.Report.BlueGreen.Coordinates.Members[:0]
	for _, member := range prepared.Report.BlueGreen.Coordinates.Members {
		if member.Lane != v1alpha1.BlueGreenLaneTarget || member.ObservedLabel != "green-writer" {
			members = append(members, member)
		}
	}
	prepared.Report.BlueGreen.Coordinates.Members = members
	s.Resource.Status = prepared.Report
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenConfirmed
	s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
	confirmedAt := metav1.NewTime(s.Now)
	s.Resource.Status.BlueGreen.ConfirmedAt = &confirmedAt
	s.Now = s.Now.Add(time.Second)
	source := s.SourceMonitor.Hosts["db-1"]
	source.ReadOnly = true
	s.SourceMonitor.Hosts["db-1"] = source
	delete(s.BlueGreenTargetMonitor.Hosts, "green-writer")
	s.Discovery.Readers = []string{"db-0", "db-2", "db-3"}
	s.SourceMonitor.Hosts["db-3"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true,
		Identity: "db-3", Address: "10.0.0.13", Port: 5432,
	}
	rebuildCompatibilityMonitor(&s)

	d := decideSnapshot(s)
	if d.Report.BlueGreen.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("the unresolved target must hold the durable Confirmed cursor: %+v", d.Report.BlueGreen)
	}
	if !reflect.DeepEqual(d.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("a confirmed window changed the frozen reader payload: %+v", d.Reader)
	}
}

// Returning to the source coordinate needs the durable health
// state machine, not one writable probe — a single good check on a source
// that has not re-earned Healthy keeps settling.
func TestBlueGreenReturnGatedByDurableHealth(t *testing.T) {
	base := func(healthy bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			openWindow(s, "db-1-green.abc.example")
			s.RDS.BlueGreen = blueGreenView("SWITCHOVER_COMPLETED")
			// The source answers writable THIS pass either way.
			s.Monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true}
			if !healthy {
				// No durable Healthy yet: the probe dips right after a
				// switchover mean one good answer is not enough.
				delete(s.Resource.Status.Topology.Health, "db-1")
				observedAt := metav1.NewTime(s.Now)
				s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
					"db-1": {Phase: v1alpha1.HealthUnknown, RecoveryStreak: 1, LastObservedAt: &observedAt},
				}
			}
		})
	}
	notReady := decideBlueGreenSnapshot(base(false), decideEvidenceSnapshot(base(false)), decideHealthSnapshot(base(false)))
	if notReady.Phase != v1alpha1.BlueGreenSettling {
		t.Fatalf("a source without durable Healthy must keep settling: %+v", notReady.Phase)
	}
	ready := base(true)
	readyVerdict := decideBlueGreenSnapshot(ready, decideEvidenceSnapshot(ready), decideHealthSnapshot(ready))
	if readyVerdict.Phase != v1alpha1.BlueGreenSettling || !readyVerdict.Target.Publish {
		t.Fatalf("durable Healthy + writable must begin the durable return: %+v", readyVerdict)
	}
}

func TestReaderSetActionProjectsOnlyWhenOrdinaryReaderOwnsMutation(t *testing.T) {
	build := func(blueGreenOwns, suppress bool) scenarioSnapshot {
		return writerSnapshot(func(s *scenarioSnapshot) {
			s.Discovery.Readers = []string{"db-0"}
			if blueGreenOwns {
				openWindow(s, "db-1-green.abc.example")
				s.RDS = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
			}
			if suppress {
				s.Published.Err = "configmap read failed"
			}
		})
	}

	for _, tc := range []struct {
		name string
		s    scenarioSnapshot
	}{
		{name: "blue green owns reader", s: build(true, false)},
		{name: "mutation suppressed", s: build(false, true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decision := decideSnapshot(tc.s)
			if decision.Report.ReaderSet.Phase == v1alpha1.ReaderSetRemoved || len(decision.Report.ReaderSet.Removed) != 0 {
				t.Fatalf("an unexecuted ordinary reader removal leaked into status: %+v", decision.Report.ReaderSet)
			}
		})
	}
}

func blueGreenStartSnapshotFixture() scenarioSnapshot {
	s := writerSnapshot(nil)
	s.RDS.BlueGreen = observe.BlueGreenObservation{
		DeploymentIdentifier: "bgd-snapshot-1",
		Checked:              true,
		Exists:               true,
		Status:               "AVAILABLE",
	}
	s.Discovery = observe.DiscoveryObservation{
		Ran:        true,
		Source:     observe.DiscoverySourceLive,
		ObservedAt: s.Now.Add(-time.Second),
		Writer:     "db-1",
		Readers:    []string{"db-0", "db-2"},
		Endpoints: map[string]string{
			"db-0": "db-0.abc.example",
			"db-1": "db-1.abc.example",
			"db-2": "db-2.abc.example",
		},
		Port: 5432,
	}
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{
		Ran:                  true,
		Source:               observe.DiscoverySourceLive,
		ObservedAt:           s.Now.Add(-time.Second),
		DeploymentIdentifier: "bgd-snapshot-1",
		Writer:               "green-writer",
		Readers:              []string{"green-reader"},
		Endpoints: map[string]string{
			"green-reader": "green-reader.example",
			"green-writer": "green-writer.example",
		},
		Port: 5432,
	}
	s.SourceMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-0": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "db-0", Address: "10.0.0.10", Port: 5432},
		"db-1": {Reachable: true, Identity: "db-1", Address: "10.0.0.11", Port: 5432},
		"db-2": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "db-2", Address: "10.0.0.12", Port: 5432},
	}}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"green-reader": {
			Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
			Address: "10.0.1.10", Port: 5432, AddressVerified: true,
		},
		"green-writer": {
			Reachable: true, ReadOnly: true, Identity: "green-writer",
			Address: "10.0.1.11", Port: 5432, AddressVerified: true,
		},
	}}
	s.Monitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
	for name, check := range s.SourceMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
	for name, check := range s.BlueGreenTargetMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
	return s
}

func TestBlueGreenAddressMismatchKeepsPreparedFacts(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	prepared := decideSnapshot(s)
	s.Resource.Status = prepared.Report
	s.Now = s.Now.Add(time.Second)
	moved := observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1", Address: "10.0.0.99", Port: 5432,
	}
	s.SourceMonitor.Hosts["db-1"] = moved
	s.Monitor.Hosts["db-1"] = moved
	delete(s.BlueGreenTargetMonitor.Hosts, "green-reader")
	delete(s.Monitor.Hosts, "green-reader")
	resumed := decideSnapshot(s)
	if resumed.Report.BlueGreen.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("a different physical address must retain Prepared: phase=%q", resumed.Report.BlueGreen.Phase)
	}

	// A real switch after the mismatch still consumes the retained Prepared
	// facts, but source 1 must checkpoint Suspected before RDS can confirm it.
	s.Resource.Status = resumed.Report
	s.Now = s.Now.Add(time.Second)
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	locked := s.SourceMonitor.Hosts["db-1"]
	locked.Address = "10.0.0.11"
	locked.ReadOnly = true
	s.SourceMonitor.Hosts["db-1"] = locked
	rebuildCompatibilityMonitor(&s)
	suspected := decideSnapshot(s)
	if suspected.Report.BlueGreen.Phase != v1alpha1.BlueGreenSuspected ||
		suspected.Writer.Publish || !reflect.DeepEqual(suspected.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("the exact frozen Source lock did not open Suspected: %+v", suspected)
	}

	s.Resource.Status = suspected.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.RDS.Immediate = true
	s.RDS.ImmediateScope = observe.RDSImmediateBlueGreen
	s.RDS.ImmediateReason = observe.RDSImmediateBlueGreenSuspectedStart
	s.RDS.Outcome = observe.RDSOutcomeSuccess
	s.RDS.ObservedAt = s.Now
	s.RDS.BlueGreen.Status = blueGreenInProgress
	confirmed := decideSnapshot(s)
	if confirmed.Report.BlueGreen.Phase != v1alpha1.BlueGreenConfirmed || confirmed.Writer.Publish ||
		!reflect.DeepEqual(confirmed.Reader.Desired, s.Published.Reader.Desired) {
		t.Fatalf("confirmation after partial resume failed: phase=%s writer=%+v",
			confirmed.Report.BlueGreen.Phase, confirmed.Writer.Desired)
	}
	s.Resource.Status = confirmed.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	switched := decideSnapshot(s)
	if switched.Report.BlueGreen.Phase != v1alpha1.BlueGreenSwitching ||
		switched.Writer.Desired.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("the pass after confirmation did not publish HOLD: phase=%s writer=%+v",
			switched.Report.BlueGreen.Phase, switched.Writer.Desired)
	}
}

func TestBlueGreenCoordinatesColdStartUsesVerifiedIP(t *testing.T) {
	s := blueGreenCoordinateFixture()

	decision := decideSnapshot(s)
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
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	decision := decideSnapshot(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.ActiveCoordinate != "10.0.1.11" || writer.Candidate != nil {
		t.Fatalf("a read-only writer observation must not replace or propose a writable coordinate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesPreserveStateOnFastAndWatchPasses(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(100 * time.Millisecond)

	fast := decideSnapshot(s)
	initialCoordinates := copyCoordinateSet(initial.Report.BlueGreen.Coordinates)
	fastCoordinates := copyCoordinateSet(fast.Report.BlueGreen.Coordinates)
	for _, coordinates := range []*v1alpha1.BlueGreenCoordinateSetStatus{initialCoordinates, fastCoordinates} {
		for index := range coordinates.Members {
			coordinates.Members[index].WriterRoleGate = v1alpha1.BlueGreenWriterRoleGateStatus{}
			coordinates.Members[index].ObservedAt = nil
		}
	}
	if !reflect.DeepEqual(fastCoordinates, initialCoordinates) {
		t.Fatalf("an unchanged fast observation must preserve the coordinate state: initial=%+v fast=%+v", initial.Report.BlueGreen.Coordinates, fast.Report.BlueGreen.Coordinates)
	}

	s.Resource.Status = fast.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.Discovery = observe.DiscoveryObservation{}
	s.BlueGreenTargetDiscovery = observe.DiscoveryObservation{}
	s.SourceMonitor = observe.MonitorObservation{}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	s.Monitor = observe.MonitorObservation{}

	watch := decideSnapshot(s)
	if !reflect.DeepEqual(watch.Report.BlueGreen.Coordinates, fast.Report.BlueGreen.Coordinates) {
		t.Fatalf("a watch-only pass must preserve every durable coordinate fact: fast=%+v watch=%+v", fast.Report.BlueGreen.Coordinates, watch.Report.BlueGreen.Coordinates)
	}
}

func TestBlueGreenCoordinatesSameIPAliasPreservesActiveAndHealth(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := decideSnapshot(s)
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

	second := decideSnapshot(s)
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
	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	controlSnapshot := blueGreenCoordinateFixture()
	controlSnapshot.Resource.Status = first.Report
	controlSnapshot.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	controlSnapshot.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	controlSnapshot.Now = s.Now
	controlDecision := decideSnapshot(controlSnapshot)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	firstVote := decideSnapshot(s)
	if !reflect.DeepEqual(firstVote.Writer, controlDecision.Writer) || !reflect.DeepEqual(firstVote.Reader, controlDecision.Reader) {
		t.Fatalf("coordinate candidate observation changed wire intent: control writer=%+v reader=%+v candidate writer=%+v reader=%+v", controlDecision.Writer, controlDecision.Reader, firstVote.Writer, firstVote.Reader)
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
	restarted.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	restarted.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	restarted.Now = s.Now.Add(6 * time.Second)
	setTargetCoordinateCheck(&restarted, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})

	secondVote := decideSnapshot(restarted)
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

	decision := decideSnapshot(s)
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
	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := decideSnapshot(s)
	firstCandidate := blueGreenCoordinateMember(t, firstVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer").Candidate

	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.22", Port: 5432, AddressVerified: true,
	})
	secondVote := decideSnapshot(s)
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
	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetDiscovery.Readers = append(s.BlueGreenTargetDiscovery.Readers, "green-reused")
	s.BlueGreenTargetDiscovery.Endpoints["green-reused"] = "green-reused.example"
	s.BlueGreenTargetMonitor.Hosts["green-reused"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reused",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	decision := decideSnapshot(s)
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
	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-reader", observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
		Address: "10.0.1.20", Port: 5432, AddressVerified: true,
	})
	failedActive := decideSnapshot(s)

	s.Resource.Status = failedActive.Report
	s.Now = s.Now.Add(2 * time.Second)
	failedActive = decideSnapshot(s)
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
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := decideSnapshot(s)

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

	secondVote := decideSnapshot(s)
	member := blueGreenCoordinateMember(t, secondVote.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.ActiveCoordinate != "10.0.1.11" || member.AddressHealth.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("candidate verification must not demote the healthy active coordinate: %+v", member)
	}
	if member.Candidate == nil || member.Candidate.Gate.SuccessStreak != 2 || !blueGreenCoordinateCandidateReady(productionSnapshot(s), member.Candidate) {
		t.Fatalf("the independently verified candidate must finish its durable gate: %+v", member.Candidate)
	}
}

func TestBlueGreenCoordinatesDNSReturnToActiveBreaksCandidateContinuity(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := decideSnapshot(s)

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

	decision := decideSnapshot(s)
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
	initial := decideSnapshot(s)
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

	decision := decideSnapshot(s)
	writer := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if writer.Candidate != nil || writer.ActiveCoordinate != "10.0.1.11" {
		t.Fatalf("an unbound direct result must not create a replacement candidate: %+v", writer)
	}
}

func TestBlueGreenCoordinatesDropFailedCandidateWithoutTouchingActive(t *testing.T) {
	s := blueGreenCoordinateFixture()
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 5
	s.Now = s.Now.Add(time.Second)
	setTargetCoordinateCheck(&s, "green-writer", observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	})
	firstVote := decideSnapshot(s)

	active := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	failedCandidate := observe.HostCheck{Err: "candidate unreachable"}
	s.Resource.Status = firstVote.Report
	s.Now = s.Now.Add(time.Second)
	setTargetDualCoordinateChecks(&s, "green-writer", active, failedCandidate)
	firstFailure := decideSnapshot(s)
	member := blueGreenCoordinateMember(t, firstFailure.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.Candidate == nil || member.Candidate.Gate.FailureStreak != 1 {
		t.Fatalf("a transient candidate failure must be retained behind its floor: %+v", member.Candidate)
	}

	s.Resource.Status = firstFailure.Report
	s.Now = s.Now.Add(6 * time.Second)
	secondFailure := decideSnapshot(s)
	member = blueGreenCoordinateMember(t, secondFailure.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.Candidate != nil {
		t.Fatalf("a candidate that crossed failure count and duration must be discarded: %+v", member.Candidate)
	}
	if member.ActiveCoordinate != "10.0.1.11" || member.AddressHealth.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("candidate failure must not perturb the healthy active coordinate: %+v", member)
	}
}

func TestBlueGreenTargetReaderOnePassMissingHoldsCoordinateAndWire(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.BlueGreenTargetDiscovery.Readers = nil
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-reader")

	missing := decideSnapshot(s)
	blueGreenCoordinateMember(t, missing.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if got, want := missing.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("one omission changed the published reader wire: got=%v want=%v", got, want)
	}

	s.Resource.Status = missing.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetDiscovery.Readers = []string{"green-reader"}
	s.BlueGreenTargetDiscovery.Endpoints["green-reader"] = "green-reader.example"
	reappeared := decideSnapshot(s)
	blueGreenCoordinateMember(t, reappeared.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if got, want := reappeared.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
		t.Fatalf("missing cancellation republished the reader wire: got=%v want=%v", got, want)
	}
}

func TestBlueGreenTargetReaderReplacementCommitsReadyCandidate(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	active := observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
		Address: "10.0.1.10", Port: 5432, AddressVerified: true,
	}
	candidate := observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
		Address: "10.0.1.20", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-reader", active, candidate)

	first := decideSnapshot(s)
	firstMember := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if firstMember.Candidate == nil || firstMember.ActiveCoordinate != active.Address ||
		!reflect.DeepEqual(first.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("first replacement vote must hold the active reader: member=%+v reader=%+v", firstMember, first.Reader)
	}

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	setTargetDualCoordinateChecks(&s, "green-reader", active, candidate)
	second := decideSnapshot(s)
	secondMember := blueGreenCoordinateMember(t, second.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if secondMember.ActiveCoordinate != candidate.Address || secondMember.Candidate != nil {
		t.Fatalf("ready reader candidate did not become active: %+v", secondMember)
	}
	if got := second.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, []string{candidate.Address}) {
		t.Fatalf("ready reader replacement must publish one final host set: %v", got)
	}
}

func TestBlueGreenCachedTargetPassDoesNotAdvanceMissingOrRoleGates(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.BlueGreenTargetDiscovery.Readers = nil
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-reader")
	live := decideSnapshot(s)
	before := copyCoordinateSet(live.Report.BlueGreen.Coordinates)

	s.Resource.Status = live.Report
	s.Now = s.Now.Add(100 * time.Millisecond)
	s.BlueGreenTargetDiscovery.Source = observe.DiscoverySourceCached
	s.SourceMonitor = observe.MonitorObservation{}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{}
	s.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	s.Monitor = observe.MonitorObservation{}
	cached := decideSnapshot(s)
	if !reflect.DeepEqual(cached.Report.BlueGreen.Coordinates, before) {
		t.Fatalf("a cached/watch target pass advanced durable gates: before=%+v after=%+v", before, cached.Report.BlueGreen.Coordinates)
	}
}

func TestBlueGreenTargetWriterHandoffUsesRoleGatesNotPhysicalFailure(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	s.BlueGreenTargetDiscovery.Writer = "green-reader"
	s.BlueGreenTargetDiscovery.Readers = []string{"green-writer"}
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	s.BlueGreenTargetMonitor.Hosts["green-reader"] = observe.HostCheck{
		Reachable: true, Identity: "green-reader",
		Address: "10.0.1.10", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	first := decideSnapshot(s)
	if first.Writer.Publish && !reflect.DeepEqual(first.Writer.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) {
		t.Fatalf("the first role vote switched the writer before the duration floor: %+v", first.Writer)
	}
	oldWriter := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	newWriter := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-reader")
	if oldWriter.WriterRoleGate.NonWritableStreak != 1 || newWriter.WriterRoleGate.WritableStreak != 1 {
		t.Fatalf("writer role votes were not persisted independently: old=%+v new=%+v", oldWriter.WriterRoleGate, newWriter.WriterRoleGate)
	}

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	second := decideSnapshot(s)
	if !second.Writer.Publish || second.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(second.Writer.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("reachable/read-only old writer plus durable writable new writer must switch once: %+v", second.Writer)
	}
	if second.Report.BlueGreen.CommittedCoordinate != "10.0.1.10" {
		t.Fatalf("writer handoff did not commit the verified new coordinate: %+v", second.Report.BlueGreen)
	}
}

// The switchover's canonical rename briefly presents the target writer
// under a new label whose coordinate is not verified yet. That gap is not
// a writer-coordinate change proposal: the window must stay Settling on
// the committed coordinate instead of backstepping to Holding with a
// blocked reason (measured 3.3s per switchover on the live cluster).
func TestBlueGreenWriterRenameGapDoesNotProposeCoordinateChange(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	// Post-rename target SQL: a canonical label replaced green-writer; the
	// monitor has not probed the new label yet.
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-writer")
	s.BlueGreenTargetDiscovery.Endpoints["db-9"] = "db-9.abc.example"
	s.BlueGreenTargetDiscovery.Writer = "db-9"
	rebuildCompatibilityMonitor(&s)

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase == v1alpha1.BlueGreenHolding || verdict.BlockedReason != "" {
		t.Fatalf("an unverified renamed writer label must not backstep the window: phase=%s blocked=%q",
			verdict.Phase, verdict.BlockedReason)
	}
	if verdict.Target.Publish && !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"10.0.1.11"}) {
		t.Fatalf("the committed writer wire must hold through the rename gap: %+v", verdict.Target.Desired)
	}
}

func TestBlueGreenSameNameWriterReplacementCommitsReadyCandidate(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 2
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	oldWriter := observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	newWriter := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-writer", oldWriter, newWriter)

	first := decideSnapshot(s)
	firstMember := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if firstMember.Candidate == nil || firstMember.ActiveCoordinate != oldWriter.Address ||
		firstMember.Candidate.Gate.SuccessStreak != 1 || firstMember.WriterRoleGate.NonWritableStreak != 1 ||
		firstMember.WriterRoleGate.WritableStreak < 1 {
		t.Fatalf("the first same-name writer vote must hold the committed coordinate: %+v", firstMember)
	}
	if !reflect.DeepEqual(first.Writer.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) {
		t.Fatalf("the first same-name writer vote changed the writer wire: %+v", first.Writer)
	}

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	setTargetDualCoordinateChecks(&s, "green-writer", oldWriter, newWriter)
	second := decideSnapshot(s)
	secondMember := blueGreenCoordinateMember(t, second.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if secondMember.ActiveCoordinate != newWriter.Address || secondMember.Candidate != nil {
		t.Fatalf("the committed writer coordinate did not move to the ready candidate: %+v", secondMember)
	}
	if !second.Writer.Publish || second.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(second.Writer.Desired.BackendHosts, []string{newWriter.Address}) {
		t.Fatalf("same-name writer replacement must publish one destructive switch: %+v", second.Writer)
	}
}

func TestBlueGreenPreparedWriterReplacementAdvancesCoordinateWithoutPublishing(t *testing.T) {
	s := blueGreenStartSnapshotFixture()
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	oldWriter := observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	newWriter := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-writer", oldWriter, newWriter)
	first := decideSnapshot(s)

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	setTargetDualCoordinateChecks(&s, "green-writer", oldWriter, newWriter)
	decision := decideSnapshot(s)
	member := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if member.ActiveCoordinate != newWriter.Address || member.Candidate != nil {
		t.Fatalf("Prepared current topology did not advance its verified writer coordinate: %+v", member)
	}
	if !reflect.DeepEqual(decision.Writer.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) {
		t.Fatalf("Prepared coordinate maintenance changed the service writer payload: got=%v want=%v",
			decision.Writer.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts)
	}
}

func TestBlueGreenSameNameWriterReplacementSplitBrainHolds(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	previousSwitch := metav1.NewTime(s.Now.Add(-30 * time.Second))
	s.Resource.Status.BlueGreen.Phase = v1alpha1.BlueGreenSettling
	s.Resource.Status.BlueGreen.SwitchedAt = &previousSwitch
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 0
	oldWriter := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	newWriter := observe.HostCheck{
		Reachable: true, Identity: "green-writer",
		Address: "10.0.1.21", Port: 5432, AddressVerified: true,
	}
	setTargetDualCoordinateChecks(&s, "green-writer", oldWriter, newWriter)

	decision := decideSnapshot(s)
	if decision.Report.BlueGreen.BlockedReason != blueGreenBlockedSplitBrain ||
		decision.Report.BlueGreen.Phase != v1alpha1.BlueGreenSettling ||
		decision.Report.BlueGreen.SwitchedAt == nil || !decision.Report.BlueGreen.SwitchedAt.Equal(&previousSwitch) ||
		!reflect.DeepEqual(decision.Writer.Desired.BackendHosts, s.Published.Writer.Desired.BackendHosts) {
		t.Fatalf("same-name writable coordinates must hold the committed writer: writer=%+v bluegreen=%+v", decision.Writer, decision.Report.BlueGreen)
	}
}

func TestBlueGreenWriterAliasesAtSameCoordinateAreNotSplitBrain(t *testing.T) {
	s := blueGreenCoordinateFixture()
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"green-writer":   {Reachable: true, Identity: "green-writer", Address: "10.0.1.11", Port: 5432},
		"renamed-writer": {Reachable: true, Identity: "renamed-writer", Address: "10.0.1.11", Port: 5432},
	}}
	oldWriter := v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "green-writer", Endpoint: "10.0.1.11",
		Address: "10.0.1.11", Port: 5432, ActiveCoordinate: "10.0.1.11",
	}

	for _, tt := range []struct {
		name     string
		writer   v1alpha1.BlueGreenMemberCoordinateStatus
		proposed string
	}{
		{
			name: "renamed active coordinate",
			writer: v1alpha1.BlueGreenMemberCoordinateStatus{
				ObservedLabel: "renamed-writer", Endpoint: "renamed-writer.example",
				Address: "10.0.1.11", Port: 5432, ActiveCoordinate: "renamed-writer.example",
			},
			proposed: "renamed-writer.example",
		},
		{
			name: "candidate coordinate",
			writer: v1alpha1.BlueGreenMemberCoordinateStatus{
				ObservedLabel: "renamed-writer", Endpoint: "renamed-writer.example",
				Address: "10.0.1.21", Port: 5432, ActiveCoordinate: "10.0.1.21",
				Candidate: &v1alpha1.BlueGreenCoordinateCandidateStatus{Address: "10.0.1.11", Port: 5432},
			},
			proposed: "10.0.1.11",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if targetWriterSplitBrain(productionSnapshot(s), oldWriter, tt.writer, tt.proposed) {
				t.Fatal("aliases that answer from the same Address:Port are one writer, not split brain")
			}
		})
	}
}

func TestBlueGreenTargetHealthLivesOnlyInCoordinates(t *testing.T) {
	s := blueGreenCoordinateFixture()
	decision := decideSnapshot(s)

	for _, name := range []string{"green-reader", "green-writer"} {
		if _, found := decision.Report.Topology.Health[name]; found {
			t.Fatalf("target Green health leaked into canonical topology.health: %s=%+v", name, decision.Report.Topology.Health[name])
		}
		member := blueGreenCoordinateMember(t, decision.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, name)
		if member.MemberHealth.Phase != v1alpha1.HealthHealthy {
			t.Fatalf("target Green member health was not persisted in coordinates: %s=%+v", name, member.MemberHealth)
		}
	}
	if _, found := decision.Report.Topology.Health["db-1"]; !found {
		t.Fatalf("source health must remain in topology.health: %+v", decision.Report.Topology.Health)
	}
}

func TestBlueGreenMonitorSignalsStayWithinTheirLanes(t *testing.T) {
	s := writerSnapshot(func(*scenarioSnapshot) {})
	coordinates := &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
		Lane:          v1alpha1.BlueGreenLaneSource,
		ObservedLabel: "db-1",
		Address:       "10.0.0.11",
		Port:          5432,
	}}}
	s.SourceMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-1": {Reachable: true, Identity: "db-1", Address: "10.0.0.11", Port: 5432},
	}}
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"db-1": {Reachable: true, ReadOnly: true, Identity: "db-1", Address: "10.0.1.11", Port: 5432},
	}}
	s.Monitor = s.BlueGreenTargetMonitor
	syncLegacyObservation(&s)

	if blueWriteLocked(productionSnapshot(s), coordinates) {
		t.Fatal("a target-lane read-only result must not lock the source writer")
	}
	if greenWriterOpenNow(productionSnapshot(s), "db-1") {
		t.Fatal("a target-lane read-only result must not report the Green writer open")
	}

	s.SourceMonitor.Hosts["db-1"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1", Address: "10.0.1.11", Port: 5432,
	}
	syncLegacyObservation(&s)
	if blueWriteLockState(productionSnapshot(s), coordinates) != blueWriteLockUnchecked {
		t.Fatal("the same label at a different address is not the frozen Source writer")
	}

	s.SourceMonitor.Hosts["db-1"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1", Address: "10.0.0.11", Port: 5432,
	}
	s.BlueGreenTargetMonitor.Hosts["db-1"] = observe.HostCheck{
		Reachable: true, Identity: "db-1", Address: "10.0.1.11", Port: 5432,
	}
	s.Monitor = s.BlueGreenTargetMonitor
	syncLegacyObservation(&s)

	if !blueWriteLocked(productionSnapshot(s), coordinates) {
		t.Fatal("the source-lane read-only result must lock the source writer")
	}
	if !greenWriterOpenNow(productionSnapshot(s), "db-1") {
		t.Fatal("the target-lane writable result must report the Green writer open")
	}
}

func TestBlueGreenMissingOldWriterAdvancesRoleLossGate(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 3
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 3
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	s.BlueGreenTargetDiscovery.Writer = "green-reader"
	s.BlueGreenTargetDiscovery.Readers = nil
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	s.BlueGreenTargetMonitor.Hosts["green-reader"] = observe.HostCheck{
		Reachable: true, Identity: "green-reader",
		Address: "10.0.1.10", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	first := decideSnapshot(s)
	oldWriter := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if oldWriter.WriterRoleGate.NonWritableStreak != 1 {
		t.Fatalf("a missing committed writer must retain its probe and start the role-loss gate: %+v", oldWriter)
	}

	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	second := decideSnapshot(s)
	oldWriter = blueGreenCoordinateMember(t, second.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")
	if oldWriter.WriterRoleGate.NonWritableStreak != 2 {
		t.Fatalf("the role-loss gate must keep advancing while the writer is unlisted: %+v", oldWriter)
	}
	if second.Writer.Publish && reflect.DeepEqual(second.Writer.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("writer handoff must wait for the slower role-loss gate: %+v", second.Writer)
	}

	s.Resource.Status = second.Report
	s.Now = s.Now.Add(2 * time.Second)
	third := decideSnapshot(s)
	if !third.Writer.Publish || third.Writer.Desired.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(third.Writer.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("continued probing must let the slower role-loss gate complete one handoff: %+v", third.Writer)
	}
}

func TestBlueGreenCompletionPreemptsTargetWriterHandoff(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.TopologyPolicy.UnhealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.HealthyThreshold = 1
	s.Resource.Spec.TopologyPolicy.UnhealthyAfterSeconds = 1
	s.Resource.Spec.TopologyPolicy.HealthyAfterSeconds = 1
	s.BlueGreenTargetDiscovery.Writer = "green-reader"
	s.BlueGreenTargetDiscovery.Readers = []string{"green-writer"}
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-writer",
		Address: "10.0.1.11", Port: 5432, AddressVerified: true,
	}
	s.BlueGreenTargetMonitor.Hosts["green-reader"] = observe.HostCheck{
		Reachable: true, Identity: "green-reader",
		Address: "10.0.1.10", Port: 5432, AddressVerified: true,
	}
	rebuildCompatibilityMonitor(&s)

	first := decideSnapshot(s)
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(2 * time.Second)
	s.Discovery.ObservedAt = s.Now
	s.MetadataFunc = &observe.MetadataFuncCheck{
		Checked: true, Capable: true, Status: "SWITCHOVER_COMPLETED",
	}
	second := decideSnapshot(s)
	if second.Report.BlueGreen.CommittedCoordinate != "10.0.1.11" {
		t.Fatalf("completion must keep the committed Green writer until source return: %+v", second.Report.BlueGreen)
	}
	if second.Writer.Publish && reflect.DeepEqual(second.Writer.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("completion must preempt an in-progress target writer handoff: %+v", second.Writer)
	}
}

func servingGreenCoordinateFixture(t *testing.T) scenarioSnapshot {
	t.Helper()
	s := blueGreenCoordinateFixture()
	initial := decideSnapshot(s)
	s.Resource.Status = initial.Report
	s.Resource.Status.BlueGreen.DeploymentIdentifier = "bgd-snapshot-1"
	s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
	s.Resource.Status.BlueGreen.CommittedCoordinate = "10.0.1.11"
	confirmedAt := metav1.NewTime(s.Now.Add(-time.Minute))
	s.Resource.Status.BlueGreen.ConfirmedAt = &confirmedAt
	s.Published.Writer.Desired.BackendHosts = []string{"10.0.1.11"}
	s.Published.Writer.Desired.ApplyMode = contract.ApplyModeReload
	s.Published.Reader.Desired.BackendHosts = []string{"10.0.1.10"}
	s.Published.Reader.Desired.ApplyMode = contract.ApplyModeReload
	s.BlueGreenTargetDiscovery.Source = observe.DiscoverySourceLive
	s.BlueGreenTargetDiscovery.ObservedAt = s.Now
	rebuildCompatibilityMonitor(&s)
	return s
}

func blueGreenCoordinateFixture() scenarioSnapshot {
	s := blueGreenStartSnapshotFixture()
	s.Resource.Status.BlueGreen.DeploymentIdentifier = "bgd-snapshot-1"
	writer := s.BlueGreenTargetMonitor.Hosts["green-writer"]
	writer.ReadOnly = false
	s.BlueGreenTargetMonitor.Hosts["green-writer"] = writer
	rebuildCompatibilityMonitor(&s)
	return s
}

func setTargetCoordinateCheck(s *scenarioSnapshot, name string, check observe.HostCheck) {
	s.BlueGreenTargetMonitor.Ran = true
	if s.BlueGreenTargetMonitor.Hosts == nil {
		s.BlueGreenTargetMonitor.Hosts = map[string]observe.HostCheck{}
	}
	s.BlueGreenTargetMonitor.Hosts[name] = check
	rebuildCompatibilityMonitor(s)
}

func rebuildCompatibilityMonitor(s *scenarioSnapshot) {
	s.Monitor = observe.MonitorObservation{Ran: s.SourceMonitor.Ran || s.BlueGreenTargetMonitor.Ran, Hosts: map[string]observe.HostCheck{}}
	for name, check := range s.SourceMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
	for name, check := range s.BlueGreenTargetMonitor.Hosts {
		s.Monitor.Hosts[name] = check
	}
}

func setTargetDualCoordinateChecks(s *scenarioSnapshot, name string, active, candidate observe.HostCheck) {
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
					Checked: true, Dialed: candidate.Address, Check: candidate,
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

func setBlueGreenCoordinateHealth(t *testing.T, s *scenarioSnapshot, label string, health v1alpha1.InstanceHealthStatus) {
	t.Helper()
	coordinates := s.Resource.Status.BlueGreen.Coordinates
	if coordinates == nil {
		t.Fatalf("coordinates are missing while setting %s health", label)
	}
	for index := range coordinates.Members {
		member := &coordinates.Members[index]
		if member.Lane == v1alpha1.BlueGreenLaneTarget && member.ObservedLabel == label {
			member.MemberHealth = health
			return
		}
	}
	t.Fatalf("target coordinate %s is missing from %+v", label, coordinates)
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

func TestBlueGreenBlueDNSAnswerNeverStartsReturn(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.Discovery = v1alpha1.DiscoverySpec{ClusterName: "pg", EndpointDomain: "cozy.example"}
	s.Monitor.Hosts[clusterWriterProbeName] = observe.HostCheck{
		Reachable: true, Identity: "renamed-writer", Address: "10.0.1.11", Port: 5432,
	}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.ReturnMode != "" || verdict.CompletionSource != "" {
		t.Fatalf("the blue endpoint answering from the committed coordinate is observability, never return authority: %+v", verdict)
	}
	if verdict.Phase != v1alpha1.BlueGreenSettling {
		t.Fatalf("without the terminal deployment state the window keeps settling: %+v", verdict.Phase)
	}
	if verdict.Observation.Monitor.Targets[clusterWriterProbeName] == "" {
		t.Fatalf("an open committed window must keep probing the blue cluster endpoint: %+v", verdict.Observation.Monitor.Targets)
	}
}

func TestBlueGreenSettlingPollsRDSWhenMetadataFuncAbstains(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	corePass := s
	corePass.Trigger.RDSImmediate = observe.RDSImmediateCore
	corePass.RDS = observe.RDSObservation{
		Outcome:        observe.RDSOutcomeSuccess,
		Immediate:      true,
		ImmediateScope: observe.RDSImmediateCore,
	}
	coreVerdict := decideBlueGreenSnapshot(corePass, decideEvidenceSnapshot(corePass), decideHealthSnapshot(corePass))
	if coreVerdict.Observation.RDSImmediate.Scope != observe.RDSImmediateBlueGreen ||
		!coreVerdict.Observation.RDSImmediate.NotBefore.Equal(s.Now.Add(terminalRDSPollInterval)) {
		t.Fatalf("a Core immediate must not consume the future Blue/Green poll: %+v", coreVerdict.Observation.RDSImmediate)
	}

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Observation.RDSImmediate.Scope != observe.RDSImmediateBlueGreen ||
		verdict.Observation.RDSImmediate.Reason != observe.RDSImmediateBlueGreenTerminal ||
		!verdict.Observation.RDSImmediate.NotBefore.Equal(s.Now.Add(terminalRDSPollInterval)) {
		t.Fatalf("a settling window with a silent metadata function must poll RDS for the terminal state: %+v", verdict.Observation.RDSImmediate)
	}
}

func TestBlueGreenSettlingRearmsTerminalRDSAfterResult(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: false}
	s.Trigger.RDSImmediate = observe.RDSImmediateBlueGreen
	s.Trigger.RDSImmediateReason = observe.RDSImmediateBlueGreenTerminal
	s.RDS = observe.RDSObservation{
		Outcome:         observe.RDSOutcomeBusy,
		Immediate:       true,
		ImmediateScope:  observe.RDSImmediateBlueGreen,
		ImmediateReason: observe.RDSImmediateBlueGreenTerminal,
	}

	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	want := s.Now.Add(terminalRDSPollInterval)
	if verdict.Observation.RDSImmediate.Scope != observe.RDSImmediateBlueGreen ||
		!verdict.Observation.RDSImmediate.NotBefore.Equal(want) {
		t.Fatalf("terminal RDS result must re-arm at %s: %+v", want, verdict.Observation.RDSImmediate)
	}
}

func TestBlueGreenSwitchTimeoutReturnsNamesBeforeClosing(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	switchedAt := metav1.NewTime(s.Now.Add(-DefaultBlueGreenSwitchTimeout - time.Second))
	s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
	// The hard deadline ends endpoint validation, but it must not hand the
	// temporary IP wire to ordinary failover/readers.
	s.SourceMonitor = observe.MonitorObservation{}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling ||
		verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		verdict.CompletionSource != completionSwitchTimeout {
		t.Fatalf("the switch deadline must start the durable name return: %+v", verdict)
	}
	if !verdict.OwnsWriter || !verdict.OwnsReader ||
		!reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"db-1.abc.example"}) ||
		!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"db-0.abc.example", "db-2.abc.example"}) ||
		verdict.Target.Desired.ApplyMode != contract.ApplyModeReload ||
		verdict.Reader.Desired.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the timeout cleanup must reload the whole instance-name wire: %+v", verdict)
	}
}

func TestBlueGreenSwitchTimeoutClosesAfterBothNameReturnAcks(t *testing.T) {
	for _, tc := range []struct {
		name            string
		writerConverged bool
		readerConverged bool
		completed       bool
	}{
		{name: "writer pending", readerConverged: true},
		{name: "reader pending", writerConverged: true},
		{name: "both converged", writerConverged: true, readerConverged: true, completed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := servingGreenCoordinateFixture(t)
			switchedAt := metav1.NewTime(s.Now.Add(-DefaultBlueGreenSwitchTimeout - time.Second))
			s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
			s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
			s.Resource.Status.BlueGreen.CompletionSource = completionSwitchTimeout
			s.Resource.Status.BlueGreen.Source = "db-1.abc.example"
			s.SourceMonitor = observe.MonitorObservation{}

			writer := reloadWriterTarget(productionSnapshot(s), "db-1.abc.example")
			writer.Desired.ContractVersion = contract.Version
			writer.Desired.DesiredGeneration = 8
			reader := readerTargetFromHosts(productionSnapshot(s), []string{"db-0.abc.example", "db-2.abc.example"}, writer)
			reader.Desired.ContractVersion = contract.Version
			reader.Desired.DesiredGeneration = 9
			s.Published.Writer = observe.RolePublished{Exists: true, Desired: writer.Desired}
			s.Published.Reader = observe.RolePublished{Exists: true, Desired: reader.Desired}

			writerAck := writer.Desired
			if !tc.writerConverged {
				writerAck.DesiredGeneration--
			}
			readerAck := reader.Desired
			if !tc.readerConverged {
				readerAck.DesiredGeneration--
			}
			s.Workloads.Writer = upgradeReadyRole("agent:test", writerAck)
			s.Workloads.Reader = upgradeReadyRole("agent:test", readerAck)

			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if tc.completed {
				if verdict.Phase != v1alpha1.BlueGreenSettled ||
					verdict.CompletionSource != completionSwitchTimeout ||
					!verdict.OwnsWriter || !verdict.OwnsReader ||
					verdict.Target.Publish || verdict.Reader.Publish {
					t.Fatalf("both exact role acks must checkpoint the settled timeout cleanup: %+v", verdict)
				}
				return
			}
			if verdict.Phase != v1alpha1.BlueGreenSettling ||
				verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
				!verdict.OwnsWriter || !verdict.OwnsReader {
				t.Fatalf("either unacked role must keep timeout cleanup ownership: %+v", verdict)
			}
		})
	}
}

func TestBlueGreenSwitchTimeoutClosesWithoutANameCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name             string
		completionSource string
		metadataStatus   string
		immediateRDS     bool
		expect           string
	}{
		{name: "deadline is the only terminal fact", expect: completionSwitchTimeout},
		{name: "observed terminal fact wins", completionSource: completionImmediateRDS, expect: completionImmediateRDS},
		{name: "same-pass metadata completion wins", metadataStatus: blueGreenCompleted, expect: completionMetadataFunc},
		{name: "same-pass RDS completion wins", immediateRDS: true, expect: completionImmediateRDS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := servingGreenCoordinateFixture(t)
			switchedAt := metav1.NewTime(s.Now.Add(-DefaultBlueGreenSwitchTimeout - time.Second))
			s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
			s.Resource.Status.BlueGreen.CompletionSource = tc.completionSource
			s.Resource.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{}
			s.Discovery = observe.DiscoveryObservation{}
			if tc.metadataStatus != "" {
				s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: tc.metadataStatus}
			}
			if tc.immediateRDS {
				s.Resource.Status.BlueGreen.MetadataFunc = nil
				view := blueGreenView(blueGreenCompleted)
				view.DeploymentIdentifier = s.Resource.Status.BlueGreen.DeploymentIdentifier
				s.RDS = observe.RDSObservation{
					Outcome: observe.RDSOutcomeSuccess, Immediate: true,
					ImmediateScope: observe.RDSImmediateBlueGreen, ImmediateReason: observe.RDSImmediateBlueGreenTerminal,
					BlueGreen: view,
				}
			}
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.Phase != v1alpha1.BlueGreenCompleted ||
				verdict.CompletionSource != tc.expect ||
				verdict.OwnsWriter || verdict.OwnsReader {
				t.Fatalf("the hard deadline must close without replacing a real terminal fact: %+v", verdict)
			}
		})
	}
}

// The 2026-07-23 live incident, pinned: right after the switchover the
// reader endpoint answers from the writer while the green readers still
// serve on their IPs — a propagation gap, not a one-member cluster. The
// reader wire must hold instead of bouncing through the writer.
func TestBlueGreenReturnWriterAnswerHoldsWhileGreenReadersServe(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.Discovery = v1alpha1.DiscoverySpec{ClusterName: "pg", EndpointDomain: "cozy.example"}
	s.Monitor.Hosts[clusterWriterProbeName] = observe.HostCheck{
		Reachable: true, Identity: "renamed-writer", Address: "10.0.1.11", Port: 5432,
	}
	s.Monitor.Hosts[clusterReaderProbeName] = observe.HostCheck{
		Reachable: true, Identity: "renamed-writer", Address: "10.0.1.11", Port: 5432,
	}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Observation.Monitor.Targets[clusterReaderProbeName] == "" {
		t.Fatalf("an open committed window must probe the reader endpoint: %+v", verdict.Observation.Monitor.Targets)
	}
	if verdict.ReturnMode != "" &&
		!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("a writer answer with green readers still serving must hold the reader wire: %+v", verdict.Reader)
	}
}

func TestBlueGreenReturnHoldsReadersUntilReaderEndpointRestores(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Spec.Discovery = v1alpha1.DiscoverySpec{ClusterName: "pg", EndpointDomain: "cozy.example"}
	s.Monitor.Hosts[clusterWriterProbeName] = observe.HostCheck{
		Reachable: true, Identity: "renamed-writer", Address: "10.0.1.11", Port: 5432,
	}
	// The reader endpoint still answers from an instance outside the fresh
	// checkpoint: the reader names have not handed over yet, so the readers
	// hold their serving coordinates while the writer may proceed.
	s.Monitor.Hosts[clusterReaderProbeName] = observe.HostCheck{
		Reachable: true, Identity: "old-blue-reader", Address: "192.0.2.77", Port: 5432, InRecovery: true,
	}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.ReturnMode != "" &&
		!reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unrestored reader endpoint must hold the published reader wire: %+v", verdict.Reader.Desired.BackendHosts)
	}
}

func TestBlueGreenDNSJumpDoesNotCloseTheWindow(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	switchedAt := metav1.NewTime(s.Now.Add(-time.Minute))
	s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
	// The return is published and every workload acked, but the only
	// completion evidence so far was the blue DNS answer: the wire is
	// correct, and the record must stay open for conclusive evidence.
	s.Published.Writer.Desired.BackendHosts = []string{"db-1.abc.example"}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase == v1alpha1.BlueGreenCompleted {
		t.Fatalf("a DNS-authorized jump alone must not close the window: %+v", verdict)
	}
}

func TestSpentOneShotPodReplacementDoesNotFlapFailoverPhase(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		// The writer wire carries a long-spent switch one-shot; an upgrade
		// campaign replaces the pod, whose ack has not landed yet.
		s.Published.Writer.Desired.ApplyMode = contract.ApplyModeSwitch
		s.Published.Writer.Desired.DesiredGeneration = 7
		s.Workloads.Writer.Pods = []observe.PodFact{{Name: "writer-1", Ready: false}}
	})
	got := decideWriterOn(s)
	if got.Phase != v1alpha1.FailoverStable {
		t.Fatalf("a pod re-acking a spent one-shot must not project Switching: %+v", got.Phase)
	}
	if !got.Target.Publish || got.Target.Desired.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("the spent one-shot must stay on the wire while the pod re-acks: %+v", got.Target)
	}
}

func TestMetadataFuncMonitorSourceDrivesLifecycle(t *testing.T) {
	s := writerSnapshot(func(s *scenarioSnapshot) {
		s.RDS.BlueGreen = blueGreenView("AVAILABLE")
		// The paced monitor-wire check is the production source: discovery
		// carries no metadata answer at all.
		s.MetadataFunc = nil
		s.MetadataFunc = &observe.MetadataFuncCheck{
			Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS",
			TargetEndpoint: "pg-green.cluster-abc.example", TargetPort: 5432,
		}
	})
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.OwnsWriter || verdict.Phase == v1alpha1.BlueGreenPrepared {
		t.Fatalf("a monitor-sourced InProgress answer must claim the window: %+v", verdict.Phase)
	}
	report := reportMetadataFuncSnapshot(s)
	if report == nil || report.State != v1alpha1.BlueGreenMetadataFuncInProgress {
		t.Fatalf("the monitor-sourced answer must reach durable status: %+v", report)
	}
}

func TestBlueGreenReturnHoldsReadersWithoutReaderEndpointProof(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(s *scenarioSnapshot)
	}{
		{name: "unanswered", seed: func(s *scenarioSnapshot) {
			delete(s.Monitor.Hosts, clusterReaderProbeName)
		}},
		{name: "probe error", seed: func(s *scenarioSnapshot) {
			s.Monitor.Hosts[clusterReaderProbeName] = observe.HostCheck{Err: "probe query: connection refused"}
		}},
		{name: "timeout", seed: func(s *scenarioSnapshot) {
			s.Monitor.Hosts[clusterReaderProbeName] = observe.HostCheck{Err: "context deadline exceeded"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := canonicalReturnSnapshot(t)
			tc.seed(&s)
			verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
			if verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
				verdict.Target.Desired.BackendHosts[0] != "db-1.canonical.example" {
				t.Fatalf("the writer return must proceed without reader proof: %+v", verdict.Target)
			}
			if got, want := verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts; !reflect.DeepEqual(got, want) {
				t.Fatalf("silence is not proof: the reader wire must hold its serving coordinates, got %v want %v", got, want)
			}
		})
	}
}

// An Aurora IN_PROGRESS claim cannot extend endpoint validation past the
// operator deadline. Only the existing apply acknowledgement barrier remains.
func TestBlueGreenSwitchTimeoutReturnsNamesWhileClaimed(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	switchedAt := metav1.NewTime(s.Now.Add(-DefaultBlueGreenSwitchTimeout - time.Minute))
	s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
	s.SourceMonitor = observe.MonitorObservation{}
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling ||
		verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		verdict.CompletionSource != completionSwitchTimeout {
		t.Fatalf("a claimed switchover must use the timeout name cleanup: %+v", verdict)
	}
}

func TestBlueGreenSwitchTimeoutUsesOperatorSetting(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	s.BlueGreenSwitchTimeout = 2 * time.Minute
	s.Resource.Status.BlueGreen.ReturnMode = v1alpha1.BlueGreenReturnReload
	s.SourceMonitor = observe.MonitorObservation{}
	s.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	switchedAt := metav1.NewTime(s.Now.Add(-time.Minute))
	s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase == v1alpha1.BlueGreenCompleted {
		t.Fatalf("the configured deadline must not close early: %+v", verdict)
	}
	switchedAt = metav1.NewTime(s.Now.Add(-2*time.Minute - time.Second))
	s.Resource.Status.BlueGreen.SwitchedAt = &switchedAt
	verdict = decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase != v1alpha1.BlueGreenSettling ||
		verdict.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		verdict.CompletionSource != completionSwitchTimeout {
		t.Fatalf("the operator timeout must start the name cleanup at its configured deadline: %+v", verdict)
	}
}

func TestBlueGreenTerminalWaitsForClusterWriterEndpointHandoff(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	s.Monitor.Hosts[clusterWriterProbeName] = observe.HostCheck{
		Reachable: true, Address: "192.0.2.99", Port: 5432,
	}
	setMonitorLanesFromMerged(&s)
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.ReturnMode != "" || !reflect.DeepEqual(verdict.Target.Desired.BackendHosts, []string{"192.0.2.10"}) {
		t.Fatalf("terminal state must hold until the writer endpoint serves Green: %+v", verdict)
	}
}

// The reader return counts, never maps: with one healthy green reader still
// serving, the restored name group may jump only once as many restored
// names are durably healthy.
func TestBlueGreenReturnWaitsForServingReaderCount(t *testing.T) {
	build := func(nameHealthy bool) scenarioSnapshot {
		s := canonicalReturnSnapshot(t)
		observedAt := metav1.NewTime(s.Now)
		s.Resource.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
			DeploymentIdentifier: "bgd-test-1",
			Lane:                 v1alpha1.BlueGreenLaneTarget,
			ObservedLabel:        "green-reader",
			Endpoint:             "green-reader.example",
			Address:              "192.0.2.20",
			Port:                 5432,
			InRecovery:           true,
			MemberHealth:         v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthHealthy, LastObservedAt: &observedAt},
		}}}
		if !nameHealthy {
			// The restored name has no durable health yet: name propagation
			// is still catching up while the green IP keeps serving.
			s.Resource.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{}
			delete(s.SourceMonitor.Hosts, "db-0")
			delete(s.Monitor.Hosts, "db-0")
		}
		return s
	}

	lagging := build(false)
	held := decideBlueGreenSnapshot(lagging, decideEvidenceSnapshot(lagging), decideHealthSnapshot(lagging))
	if held.ReturnMode == v1alpha1.BlueGreenReturnReload &&
		!reflect.DeepEqual(held.Reader.Desired.BackendHosts, lagging.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("fewer healthy names than serving readers must hold the wire: %+v", held.Reader)
	}

	ready := build(true)
	jump := decideBlueGreenSnapshot(ready, decideEvidenceSnapshot(ready), decideHealthSnapshot(ready))
	if jump.ReturnMode != v1alpha1.BlueGreenReturnReload ||
		!reflect.DeepEqual(jump.Reader.Desired.BackendHosts, []string{"db-0.canonical.example"}) {
		t.Fatalf("matching healthy counts must jump the whole name group once: %+v", jump.Reader)
	}
}

// The serving wire moves only on durable group-truth changes: nothing for a
// verification gap, one reload out for a Confirmed Unhealthy member, one
// reload back for its confirmed recovery. (Real IP replacement has its own
// pinned test: TestBlueGreenTargetReaderReplacementCommitsReadyCandidate.)
func TestBlueGreenServingWireFollowsDurableHealthOnly(t *testing.T) {
	base := func() scenarioSnapshot { return servingGreenCoordinateFixture(t) }

	// (a) An unobserved pass — no probe answered for the member — publishes
	// nothing: silence is not a health verdict.
	wobble := base()
	delete(wobble.BlueGreenTargetMonitor.Hosts, "green-reader")
	delete(wobble.Monitor.Hosts, "green-reader")
	wobble.BlueGreenCoordinateMonitor = observe.BlueGreenCoordinateMonitorObservation{}
	held := decideBlueGreenSnapshot(wobble, decideEvidenceSnapshot(wobble), decideHealthSnapshot(wobble))
	if !reflect.DeepEqual(held.Reader.Desired.BackendHosts, wobble.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unobserved member must not move the serving wire: %+v", held.Reader.Desired.BackendHosts)
	}

	// (b) A Confirmed Unhealthy member leaves with exactly one reload.
	dead := base()
	deadSince := metav1.NewTime(dead.Now.Add(-time.Minute))
	for i := range dead.Resource.Status.BlueGreen.Coordinates.Members {
		member := &dead.Resource.Status.BlueGreen.Coordinates.Members[i]
		if member.ObservedLabel == "green-reader" {
			member.MemberHealth = v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthUnhealthy, LastObservedAt: &deadSince}
		}
	}
	dead.Monitor.Hosts["green-reader"] = observe.HostCheck{Reachable: false, Err: "down"}
	removed := decideBlueGreenSnapshot(dead, decideEvidenceSnapshot(dead), decideHealthSnapshot(dead))
	if !removed.Reader.Publish || !reflect.DeepEqual(removed.Reader.Desired.BackendHosts, []string{"10.0.1.11"}) {
		t.Fatalf("a confirmed death must republish the group without the member: %+v", removed.Reader)
	}

	// (c) Its confirmed recovery rejoins with exactly one reload.
	recovered := base()
	recovered.Published.Reader.Desired.BackendHosts = []string{"10.0.1.11"}
	rejoined := decideBlueGreenSnapshot(recovered, decideEvidenceSnapshot(recovered), decideHealthSnapshot(recovered))
	if !rejoined.Reader.Publish || !reflect.DeepEqual(rejoined.Reader.Desired.BackendHosts, []string{"10.0.1.10"}) {
		t.Fatalf("a confirmed recovery must republish the group with the member: %+v", rejoined.Reader)
	}
}

// A two-reader group with one member not yet identity-verified must hold the
// WHOLE wire: publishing the verified half would shrink the group on a
// verification gap. Partial publishes are forbidden.
func TestBlueGreenPartialVerificationHoldsWholeGroup(t *testing.T) {
	s := servingGreenCoordinateFixture(t)
	observedAt := metav1.NewTime(s.Now)
	coords := s.Resource.Status.BlueGreen.Coordinates
	coords.Members = append(coords.Members, v1alpha1.BlueGreenMemberCoordinateStatus{
		DeploymentIdentifier: "bgd-snapshot-1",
		Lane:                 v1alpha1.BlueGreenLaneTarget,
		ObservedLabel:        "green-second",
		Endpoint:             "green-second.example",
		Port:                 5432,
		IdentityVerified:     false,
		MemberHealth:         v1alpha1.InstanceHealthStatus{Phase: v1alpha1.HealthUnknown, LastObservedAt: &observedAt},
	})
	s.BlueGreenTargetDiscovery.Readers = append(s.BlueGreenTargetDiscovery.Readers, "green-second")
	s.BlueGreenTargetDiscovery.Endpoints["green-second"] = "green-second.example"
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unverified member must hold the whole group wire: %+v", verdict.Reader.Desired.BackendHosts)
	}
}

// A restored name answering as ANOTHER instance is name propagation, never
// death: even a durably Unhealthy record for that name must classify as
// unresolved and hold, not as an exclusion that would jump without the
// living member.
// A durably Unhealthy sole reader resolves the restored group to empty,
// and an empty group under a reader-answering endpoint holds: the durable
// law alone classifies, and the hold protects the served wire.
func TestBlueGreenReturnSoleUnhealthyReaderResolvesToEmptyAndHolds(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	deadSince := metav1.NewTime(s.Now.Add(-time.Minute))
	observedAt := metav1.NewTime(s.Now)
	s.Resource.Status.Topology.Health["db-0"] = v1alpha1.InstanceHealthStatus{
		Phase: v1alpha1.HealthUnhealthy, LastObservedAt: &observedAt, FailingSince: &deadSince,
	}
	delete(s.SourceMonitor.Hosts, "db-0")
	delete(s.Monitor.Hosts, "db-0")
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if verdict.Phase == v1alpha1.BlueGreenCompleted ||
		(verdict.Reader.Publish && !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts)) {
		t.Fatalf("an unprobed pass must hold as unresolved, never exclude as dead: %+v", verdict.Reader)
	}
}

func TestHealthTimestampRefreshSharesOneBoundary(t *testing.T) {
	interval := 10 * time.Second
	base := time.Date(2026, 7, 22, 12, 0, 0, 0, time.UTC)
	a := metav1.NewTime(base.Add(2 * time.Second))
	b := metav1.NewTime(base.Add(7 * time.Second))
	within := base.Add(9 * time.Second)
	if shouldRefreshHealthTimestamp(&a, within, interval) || shouldRefreshHealthTimestamp(&b, within, interval) {
		t.Fatal("no record refreshes inside the boundary bucket")
	}
	after := base.Add(10*time.Second + 500*time.Millisecond)
	if !shouldRefreshHealthTimestamp(&a, after, interval) || !shouldRefreshHealthTimestamp(&b, after, interval) {
		t.Fatal("every record observed by the pass must refresh together after the boundary")
	}
}

// The reader endpoint answering from an address the wire never served is
// the old world still routing: the name jump holds even when every
// restored name is durably Healthy.
func TestBlueGreenReturnHoldsWhileReaderEndpointAnswersUnservedAddress(t *testing.T) {
	s := canonicalReturnSnapshot(t)
	check := s.Monitor.Hosts[clusterReaderProbeName]
	check.Address = "203.0.113.9"
	s.Monitor.Hosts[clusterReaderProbeName] = check
	s.SourceMonitor.Hosts[clusterReaderProbeName] = check
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, s.Published.Reader.Desired.BackendHosts) {
		t.Fatalf("an unserved answering address must hold the published reader wire: %+v", verdict.Reader.Desired.BackendHosts)
	}
	if verdict.Phase == v1alpha1.BlueGreenCompleted {
		t.Fatalf("the window cannot close before the held jump: %+v", verdict.Phase)
	}
}

// The rename residue counterexample: the renamed label's first pass has no
// probe answer, which used to mint an empty placeholder that shadowed the
// alias forever — the old coordinate lingered unhealthy and kept eating
// probes. The verified pass must absorb the placeholder and inherit the
// unique same-address coordinate whole.
func TestBlueGreenCoordinatesRenameAcrossUncheckedPassInheritsCoordinate(t *testing.T) {
	s := blueGreenCoordinateFixture()
	first := decideSnapshot(s)
	before := blueGreenCoordinateMember(t, first.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer")

	// Pass 2: the rename lands in target discovery before any probe answers.
	s.Resource.Status = first.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetDiscovery.Writer = "renamed-green-writer"
	delete(s.BlueGreenTargetDiscovery.Endpoints, "green-writer")
	s.BlueGreenTargetDiscovery.Endpoints["renamed-green-writer"] = "renamed-green-writer.example"
	delete(s.BlueGreenTargetMonitor.Hosts, "green-writer")
	rebuildCompatibilityMonitor(&s)
	second := decideSnapshot(s)

	// Pass 3: the renamed label verifies on the same address.
	s.Resource.Status = second.Report
	s.Now = s.Now.Add(time.Second)
	s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
		"renamed-green-writer": {
			Reachable: true, Identity: "renamed-green-writer",
			Address: "10.0.1.11", Port: 5432, AddressVerified: true,
		},
		"green-reader": s.BlueGreenTargetMonitor.Hosts["green-reader"],
	}}
	rebuildCompatibilityMonitor(&s)
	third := decideSnapshot(s)

	after := blueGreenCoordinateMember(t, third.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "renamed-green-writer")
	if after.ActiveCoordinate != before.ActiveCoordinate || after.Address != before.Address {
		t.Fatalf("the verified rename must inherit the coordinate whole: before=%+v after=%+v", before, after)
	}
	if _, found := findBlueGreenCoordinateMember(third.Report.BlueGreen.Coordinates, v1alpha1.BlueGreenLaneTarget, "green-writer"); found {
		t.Fatalf("the old label must not linger as a probed residue: %+v", third.Report.BlueGreen.Coordinates)
	}
	total := 0
	for _, member := range third.Report.BlueGreen.Coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneTarget && member.Address == "10.0.1.11" {
			total++
		}
	}
	if total != 1 {
		t.Fatalf("exactly one coordinate may own the address after the rename: %+v", third.Report.BlueGreen.Coordinates)
	}
}

// The DNS-fallback counterexample: a green reader may legitimately serve
// its DNS endpoint while its verified IP is down. The group proof must
// then accept the coordinate that representation actually answers from —
// and still hold when the reader endpoint answers from anywhere else.
func TestBlueGreenReturnProvesDNSFallbackWireByItsAnsweredCoordinate(t *testing.T) {
	dnsFallbackReturnSnapshot := func() scenarioSnapshot {
		s := canonicalReturnSnapshot(t)
		s.Published.Reader.Desired.BackendHosts = []string{"green-reader.example"}
		s.Resource.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{
			Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
				Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "green-reader",
				Endpoint: "green-reader.example", ActiveCoordinate: "green-reader.example",
				Address: "192.0.2.99", Port: 5432,
				CoordinatePhase: v1alpha1.BlueGreenCoordinateDNSFallback,
			}},
		}
		s.BlueGreenTargetMonitor = observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{
			"green-reader": {
				Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-reader",
				Address: "192.0.2.20", Port: 5432,
			},
		}}
		return s
	}

	s := dnsFallbackReturnSnapshot()
	verdict := decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !verdict.Reader.Publish || !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"db-0.canonical.example"}) {
		t.Fatalf("the DNS representation answering from the same coordinate must release the jump: %+v", verdict.Reader.Desired.BackendHosts)
	}

	s = dnsFallbackReturnSnapshot()
	check := s.Monitor.Hosts[clusterReaderProbeName]
	check.Address = "203.0.113.9"
	s.Monitor.Hosts[clusterReaderProbeName] = check
	s.SourceMonitor.Hosts[clusterReaderProbeName] = check
	verdict = decideBlueGreenSnapshot(s, decideEvidenceSnapshot(s), decideHealthSnapshot(s))
	if !reflect.DeepEqual(verdict.Reader.Desired.BackendHosts, []string{"green-reader.example"}) {
		t.Fatalf("an unserved answering address must hold the DNS-fallback wire: %+v", verdict.Reader.Desired.BackendHosts)
	}
}

// A latched Completed with no open window keeps only the completion latch:
// coordinates (including rename fossils) and the target discovery
// checkpoint drop the moment the scenario completes, which also ends
// their probes.
func TestBlueGreenTerminalCompletedDropsWindowScopedResidue(t *testing.T) {
	s := writerSnapshot(nil)
	observedAt := metav1.NewTime(s.Now.Add(-time.Minute))
	s.Resource.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase:                             v1alpha1.BlueGreenCompleted,
		DeploymentIdentifier:              "bgd-test-1",
		LastCompletedDeploymentIdentifier: "bgd-test-1",
		MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
			State: v1alpha1.BlueGreenMetadataFuncCompleted, RawStatus: blueGreenCompleted,
			ObservedAt: &observedAt, DeploymentIdentifier: "bgd-test-1",
		},
		Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
			DeploymentIdentifier: "bgd-test-1", Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "db-0-green-x",
			Endpoint: "db-0-green-x.example", Address: "192.0.2.20", Port: 5432,
		}}},
		TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
			DeploymentIdentifier: "bgd-test-1", Writer: "db-1-green",
			Endpoints: map[string]string{"db-1-green": "db-1-green.example"}, Port: 5432, ObservedAt: &observedAt,
		},
	}
	decision := decideSnapshot(s)
	if decision.Report.BlueGreen.Coordinates != nil || decision.Report.BlueGreen.TargetDiscovery != nil {
		t.Fatalf("a latched Completed keeps no window-scoped residue: %+v", decision.Report.BlueGreen)
	}
	if decision.Report.BlueGreen.LastCompletedDeploymentIdentifier != "bgd-test-1" {
		t.Fatalf("the completion latch survives the cleanup: %+v", decision.Report.BlueGreen)
	}
}
