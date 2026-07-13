// Tests for CRD defaulting, validation markers, and DeepCopy completeness.
package v1alpha1

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// A DeepCopy must share no reference fields with its original: mutating
// the original after the copy must never leak into the copy.
func TestDeepCopySharesNoReferences(t *testing.T) {
	replicas := int32(2)
	refreshedAt := metav1.Now()
	missingSince := metav1.Now()
	original := &PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Labels: map[string]string{"a": "1"}},
		Spec: PgBouncerAuroraSpec{
			PgBouncer: PgBouncerSpec{
				Replicas: &replicas,
				Config: PgBouncerConfigSpec{
					PgBouncer: map[string]string{"pool_mode": "transaction"},
					Database:  map[string]string{"load_balance_hosts": "round-robin"},
				},
				Reader: RoleOverrideSpec{Config: PgBouncerConfigSpec{Database: map[string]string{"server_login_retry": "1"}}},
			},
		},
		Status: PgBouncerAuroraStatus{
			Topology: TopologyStatus{
				Readers: []string{"db-0"},
				Streaks: StreaksStatus{
					ReaderMissing:      map[string]int32{"db-2": 1},
					ReaderMissingSince: map[string]metav1.Time{"db-2": missingSince},
				},
			},
			Desired: RolePairStatus{Reader: RoleDesiredStatus{Hosts: []string{"db-0.example"}}},
			RDS: RDSCacheStatus{
				RefreshedAt: &refreshedAt,
				Instances:   map[string]RDSInstanceStatus{"db-2": {DBI: "db-OLD", Status: "available"}},
			},
			Conditions: []metav1.Condition{{Type: "Ready", Status: metav1.ConditionTrue}},
		},
	}

	copied := original.DeepCopy()

	original.Spec.PgBouncer.Config.PgBouncer["pool_mode"] = "session"
	original.Spec.PgBouncer.Reader.Config.Database["server_login_retry"] = "9"
	*original.Spec.PgBouncer.Replicas = 9
	original.Status.Topology.Readers[0] = "mutated"
	original.Status.Topology.Streaks.ReaderMissing["db-2"] = 9
	original.Status.Topology.Streaks.ReaderMissingSince["db-2"] = metav1.Now()
	original.Status.Desired.Reader.Hosts[0] = "mutated"
	original.Status.RDS.Instances["db-2"] = RDSInstanceStatus{DBI: "db-NEW"}
	original.Status.Conditions[0].Status = metav1.ConditionFalse

	if copied.Spec.PgBouncer.Config.PgBouncer["pool_mode"] != "transaction" {
		t.Fatalf("config map leaked")
	}
	if copied.Spec.PgBouncer.Reader.Config.Database["server_login_retry"] != "1" {
		t.Fatalf("role override map leaked")
	}
	if *copied.Spec.PgBouncer.Replicas != 2 {
		t.Fatalf("replicas pointer leaked")
	}
	if copied.Status.Topology.Readers[0] != "db-0" {
		t.Fatalf("readers slice leaked")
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
	if copied.Status.RDS.RefreshedAt == original.Status.RDS.RefreshedAt {
		t.Fatalf("rds cache refreshedAt pointer must be deep-copied, not shared")
	}
	if copied.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Fatalf("conditions leaked")
	}
}
