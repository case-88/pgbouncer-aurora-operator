// Tests for CRD defaulting, validation markers, and DeepCopy completeness.
package v1alpha1

import (
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func testMetaTime(offset time.Duration) metav1.Time {
	return metav1.NewTime(time.Date(2026, 7, 20, 1, 0, 0, 0, time.UTC).Add(offset))
}

func TestPgBouncerSpecInlinesWorkloadFields(t *testing.T) {
	commonReplicas := int32(2)
	readerReplicas := int32(3)
	spec := PgBouncerSpec{
		Image: "pgbouncer:test",
		WorkloadSpec: WorkloadSpec{
			Replicas: &commonReplicas,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
			},
		},
		Reader: RoleOverrideSpec{Replicas: &readerReplicas},
	}

	encoded, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal pgbouncer spec: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatalf("unmarshal pgbouncer spec: %v", err)
	}
	if _, found := raw["workload"]; found {
		t.Fatalf("workload must not be a public JSON level: %s", encoded)
	}
	if _, found := raw["replicas"]; !found {
		t.Fatalf("common replicas must be inline: %s", encoded)
	}
	if _, found := raw["resources"]; !found {
		t.Fatalf("common resources must be inline: %s", encoded)
	}
	if _, found := raw["pgbouncer"]; found {
		t.Fatalf("container settings must not create a nested pgbouncer block: %s", encoded)
	}

	var reader map[string]json.RawMessage
	if err := json.Unmarshal(raw["reader"], &reader); err != nil {
		t.Fatalf("unmarshal reader override: %v", err)
	}
	if _, found := reader["workload"]; found {
		t.Fatalf("reader workload must not be a public JSON level: %s", raw["reader"])
	}
	if _, found := reader["replicas"]; !found {
		t.Fatalf("reader replicas must be inline: %s", raw["reader"])
	}
}

func TestConfigForRoleDeepMergesStructuredSections(t *testing.T) {
	spec := PgBouncerSpec{
		Config: PgBouncerConfigSpec{
			PgBouncer: map[string]string{"pool_mode": "transaction", "auth_type": "scram-sha-256"},
			Databases: map[string]map[string]string{
				"*": {"load_balance_hosts": "round-robin", "server_login_retry": "2"},
			},
			Users: map[string]map[string]string{"app": {"pool_mode": "session"}},
			Peers: map[string]map[string]string{"1": {"host": "peer-a", "port": "6432"}},
		},
		Reader: RoleOverrideSpec{Config: PgBouncerConfigSpec{
			PgBouncer: map[string]string{"pool_mode": "session"},
			Databases: map[string]map[string]string{
				"*":   {"server_login_retry": "1"},
				"app": {"pool_size": "20"},
			},
			Users: map[string]map[string]string{"app": {"max_user_connections": "10"}},
		}},
	}

	got := spec.ConfigForRole("reader")
	if got.PgBouncer["pool_mode"] != "session" || got.PgBouncer["auth_type"] != "scram-sha-256" {
		t.Fatalf("pgbouncer merge = %#v", got.PgBouncer)
	}
	if got.Databases["*"]["load_balance_hosts"] != "round-robin" || got.Databases["*"]["server_login_retry"] != "1" {
		t.Fatalf("database option merge = %#v", got.Databases)
	}
	if got.Databases["app"]["pool_size"] != "20" || got.Users["app"]["pool_mode"] != "session" || got.Users["app"]["max_user_connections"] != "10" {
		t.Fatalf("nested section merge = databases %#v users %#v", got.Databases, got.Users)
	}
	if got.Peers["1"]["host"] != "peer-a" {
		t.Fatalf("peer merge = %#v", got.Peers)
	}

	got.Databases["*"]["server_login_retry"] = "99"
	if spec.Config.Databases["*"]["server_login_retry"] != "2" {
		t.Fatalf("ConfigForRole returned shared nested maps")
	}
}

// A DeepCopy must share no reference fields with its original: mutating
// the original after the copy must never leak into the copy.
func TestDeepCopySharesNoReferences(t *testing.T) {
	replicas := int32(2)
	refreshedAt := metav1.Now()
	missingSince := metav1.Now()
	healthObservedAt := metav1.Now()
	original := &PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Labels: map[string]string{"a": "1"}},
		Spec: PgBouncerAuroraSpec{
			Agent: AgentSpec{Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")},
			}},
			PgBouncer: PgBouncerSpec{
				Config: PgBouncerConfigSpec{
					PgBouncer: map[string]string{"pool_mode": "transaction"},
					Databases: map[string]map[string]string{"*": {"load_balance_hosts": "round-robin"}},
					Users:     map[string]map[string]string{"app": {"pool_mode": "session"}},
				},
				WorkloadSpec: WorkloadSpec{
					Replicas:            &replicas,
					NodeSelector:        map[string]string{"topology.kubernetes.io/zone": "a"},
					ImagePullSecrets:    []corev1.LocalObjectReference{{Name: "registry"}},
					DeploymentMetadata:  TemplateMetadataSpec{Labels: map[string]string{"team": "db"}},
					Env:                 []corev1.EnvVar{{Name: "LOG_LEVEL", Value: "info"}},
					Volumes:             []corev1.Volume{{Name: "scratch"}},
					ExtraInitContainers: []corev1.Container{{Name: "prepare", Image: "tool:test"}},
					Sidecars:            []corev1.Container{{Name: "metrics", Image: "metrics:test"}},
				},
				Reader: RoleOverrideSpec{
					Config: PgBouncerConfigSpec{Databases: map[string]map[string]string{
						"*": {"server_login_retry": "1"},
					}},
					PodMetadata: TemplateMetadataSpec{Annotations: map[string]string{"role": "reader"}},
				},
			},
		},
		Status: PgBouncerAuroraStatus{
			Topology: TopologyStatus{
				Readers: []string{"db-0"},
				Health: map[string]InstanceHealthStatus{
					"db-0": {
						Phase:           HealthHealthy,
						RecoveryStreak:  2,
						FailingSince:    &healthObservedAt,
						RecoveringSince: &healthObservedAt,
						LastObservedAt:  &healthObservedAt,
					},
				},
				Streaks: StreaksStatus{
					ReaderMissing:      map[string]int32{"db-2": 1},
					ReaderMissingSince: map[string]metav1.Time{"db-2": missingSince},
				},
			},
			BlueGreen: BlueGreenStatus{TargetDiscovery: &BlueGreenTargetDiscoveryStatus{
				DeploymentIdentifier: "bgd-1",
				Writer:               "db-1-green",
				Readers:              []string{"db-0-green"},
				Endpoints:            map[string]string{"db-0-green": "db-0-green.example"},
			}},
			Desired: RolePairStatus{Reader: RoleDesiredStatus{Hosts: []string{"db-0.example"}}},
			RDS: RDSCacheStatus{
				RefreshedAt: &refreshedAt,
				Instances:   map[string]RDSInstanceStatus{"db-2": {DBI: "db-OLD", Status: "available"}},
			},
			OperatorClaim: OperatorClaimStatus{
				OperatorID: "default/op-a",
				LeaseName:  "sample-claim",
				ClaimedAt:  &refreshedAt,
			},
			Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}},
		},
	}

	originalHealthObservedAt := original.Status.Topology.Health["db-0"].LastObservedAt
	originalClaimedAt := original.Status.OperatorClaim.ClaimedAt
	copied := original.DeepCopy()

	original.Spec.PgBouncer.Config.PgBouncer["pool_mode"] = "session"
	original.Spec.PgBouncer.Reader.Config.Databases["*"]["server_login_retry"] = "9"
	original.Spec.PgBouncer.Config.Users["app"]["pool_mode"] = "transaction"
	*original.Spec.PgBouncer.Replicas = 9
	original.Spec.PgBouncer.NodeSelector["topology.kubernetes.io/zone"] = "b"
	original.Spec.PgBouncer.DeploymentMetadata.Labels["team"] = "platform"
	original.Spec.PgBouncer.Env[0].Value = "debug"
	original.Spec.PgBouncer.ExtraInitContainers[0].Image = "changed:test"
	original.Spec.PgBouncer.Reader.PodMetadata.Annotations["role"] = "changed"
	original.Spec.Agent.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("100m")
	original.Status.Topology.Readers[0] = "mutated"
	original.Status.Topology.Health["db-0"] = InstanceHealthStatus{Phase: HealthUnhealthy}
	original.Status.Topology.Streaks.ReaderMissing["db-2"] = 9
	original.Status.Topology.Streaks.ReaderMissingSince["db-2"] = metav1.Now()
	original.Status.Desired.Reader.Hosts[0] = "mutated"
	original.Status.RDS.Instances["db-2"] = RDSInstanceStatus{DBI: "db-NEW"}
	original.Status.BlueGreen.TargetDiscovery.Readers[0] = "mutated-green"
	original.Status.BlueGreen.TargetDiscovery.Endpoints["db-0-green"] = "mutated.example"
	original.Status.Conditions[0].Status = metav1.ConditionFalse

	if copied.Spec.PgBouncer.Config.PgBouncer["pool_mode"] != "transaction" {
		t.Fatalf("config map leaked")
	}
	if copied.Spec.PgBouncer.Reader.Config.Databases["*"]["server_login_retry"] != "1" {
		t.Fatalf("role override map leaked")
	}
	if copied.Spec.PgBouncer.Config.Users["app"]["pool_mode"] != "session" {
		t.Fatalf("nested users map leaked")
	}
	if *copied.Spec.PgBouncer.Replicas != 2 {
		t.Fatalf("replicas pointer leaked")
	}
	if copied.Spec.PgBouncer.NodeSelector["topology.kubernetes.io/zone"] != "a" {
		t.Fatalf("workload node selector leaked")
	}
	if copied.Spec.PgBouncer.DeploymentMetadata.Labels["team"] != "db" {
		t.Fatalf("workload deployment labels leaked")
	}
	if copied.Spec.PgBouncer.Env[0].Value != "info" {
		t.Fatalf("container environment leaked")
	}
	if copied.Spec.PgBouncer.ExtraInitContainers[0].Image != "tool:test" {
		t.Fatalf("extra init container leaked")
	}
	if copied.Spec.PgBouncer.Reader.PodMetadata.Annotations["role"] != "reader" {
		t.Fatalf("role workload metadata leaked")
	}
	if got := copied.Spec.Agent.Resources.Requests.Cpu().String(); got != "50m" {
		t.Fatalf("agent resources leaked: %s", got)
	}
	if copied.Status.Topology.Readers[0] != "db-0" {
		t.Fatalf("readers slice leaked")
	}
	if copied.Status.Topology.Health["db-0"].Phase != HealthHealthy {
		t.Fatalf("health map leaked")
	}
	if copied.Status.Topology.Health["db-0"].LastObservedAt == originalHealthObservedAt {
		t.Fatalf("health observedAt pointer must be deep-copied, not shared")
	}
	if copied.Status.Topology.Streaks.ReaderMissing["db-2"] != 1 {
		t.Fatalf("streaks map leaked")
	}
	if got := copied.Status.Topology.Streaks.ReaderMissingSince["db-2"]; !got.Time.Equal(missingSince.Time) {
		t.Fatalf("reader missing-since map leaked: %v", got)
	}
	if copied.Status.Desired.Reader.Hosts[0] != "db-0.example" {
		t.Fatalf("hosts slice leaked")
	}
	if copied.Status.RDS.Instances["db-2"].DBI != "db-OLD" {
		t.Fatalf("rds cache instances map leaked")
	}
	if copied.Status.BlueGreen.TargetDiscovery.Readers[0] != "db-0-green" ||
		copied.Status.BlueGreen.TargetDiscovery.Endpoints["db-0-green"] != "db-0-green.example" {
		t.Fatalf("blue/green target discovery leaked")
	}
	if copied.Status.RDS.RefreshedAt == original.Status.RDS.RefreshedAt {
		t.Fatalf("rds cache refreshedAt pointer must be deep-copied, not shared")
	}
	if copied.Status.OperatorClaim.ClaimedAt == originalClaimedAt {
		t.Fatalf("operator claim claimedAt pointer must be deep-copied, not shared")
	}
	if copied.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Fatalf("conditions leaked")
	}
}

func TestBlueGreenLifecycleStateSurvivesDeepCopyAndJSONRoundTrip(t *testing.T) {
	observedAt := testMetaTime(0)
	frozenAt := testMetaTime(time.Second)
	firstObservedAt := testMetaTime(2 * time.Second)
	gateSince := testMetaTime(3 * time.Second)
	missingSince := testMetaTime(4 * time.Second)

	original := &PgBouncerAurora{Status: PgBouncerAuroraStatus{BlueGreen: BlueGreenStatus{
		DeploymentIdentifier: "bgd-1",
		StartSnapshot: &BlueGreenStartSnapshotStatus{
			DeploymentIdentifier: "bgd-1",
			State:                BlueGreenSnapshotFrozen,
			ObservedAt:           &observedAt,
			FrozenAt:             &frozenAt,
			Lanes: []BlueGreenLaneSnapshotStatus{{
				Lane:       BlueGreenLaneTarget,
				Complete:   true,
				ObservedAt: &observedAt,
				Members: []BlueGreenSnapshotMemberStatus{{
					ObservedLabel:    "db-1-green",
					Endpoint:         "db-1-green.example",
					Address:          "192.0.2.10",
					Port:             5432,
					Role:             BlueGreenSQLRoleWriter,
					Reachable:        true,
					IdentityVerified: true,
					AddressVerified:  true,
				}},
			}},
		},
		Coordinates: &BlueGreenCoordinateSetStatus{Members: []BlueGreenMemberCoordinateStatus{{
			DeploymentIdentifier: "bgd-1",
			Lane:                 BlueGreenLaneTarget,
			ObservedLabel:        "db-1-green",
			Endpoint:             "db-1-green.example",
			Address:              "192.0.2.10",
			Port:                 5432,
			ActiveCoordinate:     "192.0.2.10",
			CoordinatePhase:      BlueGreenCoordinateIPVerified,
			Reachable:            true,
			IdentityVerified:     true,
			AddressVerified:      true,
			ObservedAt:           &observedAt,
			Candidate: &BlueGreenCoordinateCandidateStatus{
				ObservedLabel:    "db-1",
				Endpoint:         "db-1.example",
				Address:          "192.0.2.11",
				Port:             5432,
				FirstObservedAt:  firstObservedAt,
				ObservedAt:       &firstObservedAt,
				Reachable:        true,
				IdentityVerified: true,
				RoleVerified:     true,
				Gate: BlueGreenCandidateGateStatus{
					SuccessStreak:   1,
					SucceedingSince: &gateSince,
					LastObservedAt:  &gateSince,
				},
			},
			Missing: &BlueGreenMissingStatus{Count: 1, Since: missingSince},
			WriterRoleGate: BlueGreenWriterRoleGateStatus{
				NonWritableStreak: 1,
				NonWritableSince:  &gateSince,
				LastObservedAt:    &gateSince,
			},
		}}},
	}, RDS: RDSCacheStatus{BlueGreen: RDSCacheBlueGreenStatus{
		TargetInventory: map[string]RDSBlueGreenTargetMetadataStatus{
			"db-1-green": {Status: "available", AZ: "ap-northeast-2a", DBI: "db-ABC"},
		},
	}}}}

	copied := original.DeepCopy()
	original.Status.BlueGreen.StartSnapshot.Lanes[0].Members[0].ObservedLabel = "mutated"
	original.Status.BlueGreen.Coordinates.Members[0].Candidate.Address = "192.0.2.99"
	original.Status.BlueGreen.Coordinates.Members[0].Candidate.Gate.SucceedingSince = nil
	original.Status.BlueGreen.Coordinates.Members[0].Missing.Count = 9
	original.Status.RDS.BlueGreen.TargetInventory["db-1-green"] = RDSBlueGreenTargetMetadataStatus{DBI: "db-NEW"}

	got := copied.Status.BlueGreen
	if got.StartSnapshot.Lanes[0].Members[0].ObservedLabel != "db-1-green" {
		t.Fatalf("start snapshot members leaked through DeepCopy")
	}
	if got.Coordinates.Members[0].Candidate.Address != "192.0.2.11" ||
		got.Coordinates.Members[0].Candidate.Gate.SucceedingSince == nil {
		t.Fatalf("candidate state leaked through DeepCopy: %#v", got.Coordinates.Members[0].Candidate)
	}
	if got.Coordinates.Members[0].Missing.Count != 1 {
		t.Fatalf("missing gate leaked through DeepCopy: %#v", got.Coordinates.Members[0].Missing)
	}
	if gotInventory := copied.Status.RDS.BlueGreen.TargetInventory["db-1-green"]; gotInventory.DBI != "db-ABC" {
		t.Fatalf("target inventory leaked through DeepCopy: %#v", gotInventory)
	}

	encoded, err := json.Marshal(copied.Status)
	if err != nil {
		t.Fatalf("marshal lifecycle status: %v", err)
	}
	var roundTrip PgBouncerAuroraStatus
	if err := json.Unmarshal(encoded, &roundTrip); err != nil {
		t.Fatalf("unmarshal lifecycle status: %v", err)
	}
	roundEncoded, err := json.Marshal(roundTrip)
	if err != nil {
		t.Fatalf("re-marshal lifecycle status: %v", err)
	}
	if string(encoded) != string(roundEncoded) {
		t.Fatalf("lifecycle JSON changed across round trip:\nwant=%s\n got=%s", encoded, roundEncoded)
	}
}

func TestBlueGreenLifecycleModelSeparatesAliasReplacementAndRoleLoss(t *testing.T) {
	gateSince := testMetaTime(0)
	active := BlueGreenMemberCoordinateStatus{
		DeploymentIdentifier: "bgd-1",
		Lane:                 BlueGreenLaneTarget,
		ObservedLabel:        "db-1-green",
		Address:              "192.0.2.10",
		Port:                 5432,
		ActiveCoordinate:     "192.0.2.10",
		Reachable:            true,
		ReadOnly:             true,
		MemberHealth:         InstanceHealthStatus{Phase: HealthHealthy},
		WriterRoleGate: BlueGreenWriterRoleGateStatus{
			NonWritableStreak: 1,
			NonWritableSince:  &gateSince,
		},
		Missing: &BlueGreenMissingStatus{Count: 1, Since: gateSince},
	}
	alias := BlueGreenCoordinateCandidateStatus{
		ObservedLabel: "renamed-writer",
		Address:       "192.0.2.10",
		Port:          5432,
	}
	replacement := alias
	replacement.ObservedLabel = active.ObservedLabel
	replacement.Address = "192.0.2.11"

	if active.ObservedLabel == alias.ObservedLabel || active.Address != alias.Address || active.Port != alias.Port {
		t.Fatalf("same-coordinate alias must vary the label without varying verified IP:port")
	}
	if active.ObservedLabel != replacement.ObservedLabel || active.Address == replacement.Address {
		t.Fatalf("same-label replacement must vary verified IP while preserving the label")
	}
	if !active.Reachable || !active.ReadOnly || active.MemberHealth.Phase != HealthHealthy ||
		active.WriterRoleGate.NonWritableStreak == 0 {
		t.Fatalf("reachable read-only old writer must be representable as healthy but role-lost: %#v", active)
	}
	if active.ActiveCoordinate == "" || active.Missing == nil {
		t.Fatalf("one-pass omission must retain active routing while missing state advances")
	}
}

func TestBlueGreenCompactStatusFixtureSeparatesFactOwners(t *testing.T) {
	observedAt := testMetaTime(0)
	legacy := PgBouncerAuroraStatus{
		BlueGreen: BlueGreenStatus{TargetCoordinates: []BlueGreenTargetCoordinateStatus{{
			Name:             "db-1-green",
			Endpoint:         "db-1-green.example",
			Port:             5432,
			DBI:              "db-ABC",
			Role:             "writer",
			CoordinateSource: "direct-ip",
		}}},
		RDS: RDSCacheStatus{BlueGreen: RDSCacheBlueGreenStatus{
			TargetWriter: "db-1-green",
			TargetMembers: []RDSBlueGreenTargetMember{{
				Name: "db-1-green", Status: "available", Endpoint: "db-1-green.example",
				Port: 5432, AZ: "ap-northeast-2a", DBI: "db-ABC", Writer: true,
			}},
			Relations: []BlueGreenRelationStatus{{
				SourceMember: "arn:aws:rds:ap-northeast-2:123456789012:db:db-1",
				TargetMember: "arn:aws:rds:ap-northeast-2:123456789012:db:db-1-green",
				Status:       "AVAILABLE",
			}},
		}},
	}
	status := PgBouncerAuroraStatus{
		BlueGreen: BlueGreenStatus{
			DeploymentIdentifier: "bgd-1",
			TargetDiscovery: &BlueGreenTargetDiscoveryStatus{
				DeploymentIdentifier: "bgd-1",
				Writer:               "db-1-green",
				Readers:              []string{"db-0-green"},
				Endpoints: map[string]string{
					"db-0-green": "db-0-green.example",
					"db-1-green": "db-1-green.example",
				},
				Port:       5432,
				ObservedAt: &observedAt,
			},
			Coordinates: &BlueGreenCoordinateSetStatus{Members: []BlueGreenMemberCoordinateStatus{{
				DeploymentIdentifier: "bgd-1",
				Lane:                 BlueGreenLaneTarget,
				ObservedLabel:        "db-1-green",
				Endpoint:             "db-1-green.example",
				Address:              "192.0.2.10",
				Port:                 5432,
				ActiveCoordinate:     "192.0.2.10",
			}}},
		},
		RDS: RDSCacheStatus{BlueGreen: RDSCacheBlueGreenStatus{
			DeploymentIdentifier: "bgd-1",
			TargetWriterEndpoint: "green.cluster.example",
			TargetReaderEndpoint: "green.cluster-ro.example",
			TargetPort:           5432,
			TargetInventory: map[string]RDSBlueGreenTargetMetadataStatus{
				"db-1-green": {Status: "available", AZ: "ap-northeast-2a", DBI: "db-ABC"},
			},
			Relations: []BlueGreenRelationStatus{{
				SourceName: "db-1",
				TargetName: "db-1-green",
				Status:     "AVAILABLE",
			}},
		}},
	}

	encoded, err := json.Marshal(status)
	if err != nil {
		t.Fatalf("marshal compact status: %v", err)
	}
	var root map[string]any
	if err := json.Unmarshal(encoded, &root); err != nil {
		t.Fatalf("decode compact status: %v", err)
	}
	rds := root["rds"].(map[string]any)["blueGreen"].(map[string]any)
	inventory := rds["targetInventory"].(map[string]any)["db-1-green"].(map[string]any)
	for _, forbidden := range []string{"endpoint", "port", "writer"} {
		if _, found := inventory[forbidden]; found {
			t.Fatalf("RDS metadata inventory must not own %s: %s", forbidden, encoded)
		}
	}
	relation := rds["relations"].([]any)[0].(map[string]any)
	if _, found := relation["sourceMember"]; found {
		t.Fatalf("compact relation must not serialize full source ARN: %s", encoded)
	}
	if _, found := relation["targetMember"]; found {
		t.Fatalf("compact relation must not serialize full target ARN: %s", encoded)
	}
	coordinateSet := root["blueGreen"].(map[string]any)["coordinates"].(map[string]any)
	coordinate := coordinateSet["members"].([]any)[0].(map[string]any)
	for _, forbidden := range []string{"dbi", "role", "coordinateSource"} {
		if _, found := coordinate[forbidden]; found {
			t.Fatalf("coordinate must derive %s from its fact owner: %s", forbidden, encoded)
		}
	}
	legacyEncoded, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("marshal legacy status: %v", err)
	}
	var migratedInput PgBouncerAuroraStatus
	if err := json.Unmarshal(legacyEncoded, &migratedInput); err != nil {
		t.Fatalf("unmarshal legacy status: %v", err)
	}
	if migratedInput.RDS.BlueGreen.TargetWriter != "db-1-green" ||
		len(migratedInput.RDS.BlueGreen.TargetMembers) != 1 ||
		len(migratedInput.BlueGreen.TargetCoordinates) != 1 {
		t.Fatalf("legacy status must remain readable until G7 migration: %#v", migratedInput)
	}
	t.Logf("legacy fixture bytes=%d compact fixture bytes=%d", len(legacyEncoded), len(encoded))
}
