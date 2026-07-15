// Tests for CRD defaulting, validation markers, and DeepCopy completeness.
package v1alpha1

import (
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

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
	writableObservedAt := metav1.Now()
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
			BlueGreen: BlueGreenStatus{WritableGreenWriter: &GreenWriterWritableStatus{
				Name: "db-1-green", Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GREEN", ObservedAt: writableObservedAt,
			}},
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
			Desired: RolePairStatus{Reader: RoleDesiredStatus{Hosts: []string{"db-0.example"}}},
			RDS: RDSCacheStatus{
				RefreshedAt: &refreshedAt,
				Instances:   map[string]RDSInstanceStatus{"db-2": {DBI: "db-OLD", Status: "available"}},
				BlueGreen: RDSCacheBlueGreenStatus{Mappings: []BlueGreenMappingStatus{{
					BlueInstance: "db-1", GreenInstance: "db-1-green", GreenRole: "writer",
				}}},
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
	originalWritableGreenWriter := original.Status.BlueGreen.WritableGreenWriter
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
	original.Status.BlueGreen.WritableGreenWriter.Name = "mutated"
	original.Status.RDS.Instances["db-2"] = RDSInstanceStatus{DBI: "db-NEW"}
	original.Status.RDS.BlueGreen.Mappings[0].GreenInstance = "mutated-green"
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
	if copied.Status.BlueGreen.WritableGreenWriter == originalWritableGreenWriter || copied.Status.BlueGreen.WritableGreenWriter.Name != "db-1-green" {
		t.Fatalf("blue/green writable writer pointer leaked: %+v", copied.Status.BlueGreen.WritableGreenWriter)
	}
	if copied.Status.RDS.Instances["db-2"].DBI != "db-OLD" {
		t.Fatalf("rds cache instances map leaked")
	}
	if copied.Status.RDS.BlueGreen.Mappings[0].GreenInstance != "db-1-green" {
		t.Fatalf("rds blue/green mappings leaked")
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
