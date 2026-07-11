package control

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestPlanFreezesOnUntrustedDiscovery(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"old-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"old-reader"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "old-writer",
		Endpoint:             "old-writer.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		AvailabilityZone:     "ap-northeast-2a",
		Healthy:              true,
		DesiredReplicas:      2,
		ReadyReplicas:        2,
		ConsecutiveSuccesses: 4,
		Reason:               "healthy",
	}}

	out := Plan(Input{Resource: resource, DiscoveryTrusted: false})
	if !out.Frozen {
		t.Fatalf("expected frozen plan")
	}
	if got := out.Membership.Writer[0]; got != "old-writer" {
		t.Fatalf("writer membership = %s", got)
	}
	if got := out.Membership.Reader[0]; got != "old-reader" {
		t.Fatalf("reader membership = %s", got)
	}
	if len(out.Instances) != 1 || out.Instances[0].Name != "old-writer" || out.Instances[0].ReadyReplicas != 2 {
		t.Fatalf("frozen plan should preserve previous instance status: %#v", out.Instances)
	}
}

func TestPlanReaderEmptyFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-1",
			Role: domain.RoleWriter,
		}},
		Health: map[string]domain.HealthStatus{"db-1": {Healthy: true}},
	})
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("reader fallback should not contaminate reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanReaderFallbackDefaultsToWriter(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-1",
			Role: domain.RoleWriter,
		}},
		Health: map[string]domain.HealthStatus{"db-1": {Healthy: true}},
	})
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("reader fallback should not contaminate reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanProjectsFailureKindFromMonitorAndCachedStatus(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Spec.Monitor.RecoveryThreshold = 2
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:        "db-1",
		Role:                v1alpha1.RoleReader,
		Healthy:             true,
		FailureKind:         domain.FailureKindRoleMismatch,
		ConsecutiveFailures: 1,
		ReadyReplicas:       1,
		Reason:              "role mismatch",
	}}

	cached := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-1",
			Role: domain.RoleReader,
		}},
	})
	if len(cached.Instances) != 1 || cached.Instances[0].FailureKind != domain.FailureKindRoleMismatch {
		t.Fatalf("cached failure kind not preserved: %#v", cached.Instances)
	}

	fresh := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-1",
			Role: domain.RoleReader,
		}},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: false, FailureKind: domain.FailureKindConnectFailed, Reason: "direct db probe failed", ReadyReplicas: 1},
		},
	})
	if len(fresh.Instances) != 1 || fresh.Instances[0].FailureKind != domain.FailureKindConnectFailed {
		t.Fatalf("fresh failure kind not projected: %#v", fresh.Instances)
	}
}

func TestPlanRequiresAllPodsReadyForHealthyInstance(t *testing.T) {
	replicas := int32(2)
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Spec.PgBouncer.Replicas = &replicas

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-1",
			Role: domain.RoleReader,
		}},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true, Reason: "healthy", ReadyReplicas: 1},
		},
	})

	if len(out.Instances) != 1 {
		t.Fatalf("instance count mismatch: %#v", out.Instances)
	}
	instance := out.Instances[0]
	if instance.RawHealthy != true || instance.Healthy != false {
		t.Fatalf("probe-only success must wait for all pods ready: %#v", instance)
	}
	if instance.FailureKind != domain.FailureKindPodNotReady {
		t.Fatalf("failure kind = %q", instance.FailureKind)
	}
}

func TestPlanReplicaOverride(t *testing.T) {
	defaultReplicas := int32(1)
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.PgBouncer.Replicas = &defaultReplicas
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", PgBouncerWorkloadSpec: v1alpha1.PgBouncerWorkloadSpec{Replicas: int32Ptr(3)}}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-1", Role: domain.RoleWriter},
			{Name: "db-2", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true},
			"db-2": {Healthy: true},
		},
	})
	if out.Instances[0].Replicas != 1 || out.Instances[1].Replicas != 3 {
		t.Fatalf("replicas = %d/%d", out.Instances[0].Replicas, out.Instances[1].Replicas)
	}
}

func TestPlanDisabledInstanceOverrideExcludesMembership(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", Enabled: &disabled, PgBouncerWorkloadSpec: v1alpha1.PgBouncerWorkloadSpec{Replicas: int32Ptr(3)}}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-1", Role: domain.RoleWriter},
			{Name: "db-2", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true},
			"db-2": {Healthy: true},
		},
	})

	if len(out.Membership.Writer) != 1 || out.Membership.Writer[0] != "db-1" {
		t.Fatalf("writer membership = %#v", out.Membership.Writer)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("reader membership should stay empty when all discovered readers are disabled: %#v", out.Membership.Reader)
	}
	if !out.ReaderFallbackSuppressed || out.ReaderFallbackSuppressedReason != "AllDiscoveredReadersDisabledByOverride" {
		t.Fatalf("reader fallback suppression mismatch: %#v", out)
	}
	if !out.Instances[1].Disabled || out.Instances[1].Replicas != 0 || out.Instances[1].Reason != "disabled by spec.pgbouncer.instanceOverrides" {
		t.Fatalf("disabled instance status mismatch: %#v", out.Instances[1])
	}
}

func TestPlanPartialDisabledReaderUsesEnabledReader(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-3", Enabled: &disabled}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-1", Role: domain.RoleWriter},
			{Name: "db-2", Role: domain.RoleReader},
			{Name: "db-3", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true},
			"db-2": {Healthy: true},
			"db-3": {Healthy: true},
		},
	})

	if len(out.Membership.Reader) != 1 || out.Membership.Reader[0] != "db-2" {
		t.Fatalf("reader membership should use enabled reader only: %#v", out.Membership.Reader)
	}
	if out.ReaderFallbackSuppressed {
		t.Fatalf("reader fallback should not be suppressed when an enabled reader exists: %#v", out)
	}
}

func TestPlanDisabledWriterDoesNotSilentlyFallback(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-1", Enabled: &disabled}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-1", Role: domain.RoleWriter},
			{Name: "db-2", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true},
			"db-2": {Healthy: true},
		},
	})

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("disabled writer must not become writer membership: %#v", out.Membership.Writer)
	}
	if len(out.Membership.Reader) != 1 || out.Membership.Reader[0] != "db-2" {
		t.Fatalf("reader membership = %#v", out.Membership.Reader)
	}
	if !out.Instances[0].Disabled {
		t.Fatalf("writer should be marked disabled in status plan: %#v", out.Instances[0])
	}
}

func TestPlanAddsRoleMembershipWithoutHealth(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-1", Role: domain.RoleWriter},
			{Name: "db-2", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-1"}) {
		t.Fatalf("unknown writer health should still become writer role membership: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-2"}) {
		t.Fatalf("unknown reader health should keep reader role membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	if out.Instances[0].Healthy || out.Instances[1].Healthy {
		t.Fatalf("unknown health must be unhealthy by default: %#v", out.Instances)
	}
}

func TestPlanUsesDiscoveredWriterEvenWhenUnhealthy(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"old-writer"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "new-writer", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"new-writer": {Healthy: false, Reason: "pod not ready"}},
	})

	if !sameMembers(out.Membership.Writer, []string{"new-writer"}) {
		t.Fatalf("discovered writer should own writer membership independent of monitor health: %#v", out.Membership.Writer)
	}
}

func TestPlanKeepsObservedUnhealthyWriterMembershipAfterFailureThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-1",
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-1", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-1": {Healthy: false, Reason: "pod not ready"}},
	})

	if out.Instances[0].Healthy {
		t.Fatalf("writer instance should be unhealthy after failure threshold: %#v", out.Instances[0])
	}
	if !sameMembers(out.Membership.Writer, []string{"db-1"}) {
		t.Fatalf("observed unhealthy writer should remain writer membership: %#v", out.Membership.Writer)
	}
}

func TestPlanPreservesMissingWriterBeforeRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: false, Reason: "pod not ready"}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 2,
		}},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-new"}) {
		t.Fatalf("discovered writer should replace missing writer before threshold: %#v", out.Membership.Writer)
	}
}

func TestPlanDropsMissingWriterAtRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: false, Reason: "pod not ready"}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 3,
		}},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-new"}) {
		t.Fatalf("missing writer should be dropped at threshold while discovered writer remains: %#v", out.Membership.Writer)
	}
}

func TestPlanPreservesMissingWriterWhenNoWriterObserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-reader", Role: domain.RoleReader}},
		Health:           map[string]domain.HealthStatus{"db-reader": {Healthy: true}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 1,
		}},
	})

	if len(out.Membership.Writer) != 1 || out.Membership.Writer[0] != "db-old" {
		t.Fatalf("missing writer should be preserved when no writer is observed: %#v", out.Membership.Writer)
	}
}

func TestPlanPreservesPreviousWriterWhenWriterAmbiguous(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"p1"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "p1", Role: domain.RoleWriter},
			{Name: "p2", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"p1": {Healthy: true},
			"p2": {Healthy: true},
		},
	})

	if len(out.Membership.Writer) != 1 || out.Membership.Writer[0] != "p1" {
		t.Fatalf("ambiguous writer should preserve previous: %#v", out.Membership.Writer)
	}
}

func TestPlanDropsStalePreviousWriterWhenWriterAmbiguous(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"old-writer"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "p1", Role: domain.RoleWriter},
			{Name: "p2", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"p1": {Healthy: true},
			"p2": {Healthy: true},
		},
	})

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("stale previous writer must not be preserved during ambiguity: %#v", out.Membership.Writer)
	}
}

func TestPlanDropsStalePreviousReaderAndFallsBackToWriter(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"old-reader"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "writer", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"writer": {Healthy: true}},
	})

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("stale reader should be dropped without contaminating reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanDropsObservedUnhealthyPreviousReaderAfterFailureThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-2"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-2",
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-2", Role: domain.RoleReader}},
		Health:           map[string]domain.HealthStatus{"db-2": {Healthy: false, Reason: "pod not ready"}},
	})

	if out.Instances[0].Healthy {
		t.Fatalf("reader instance should be unhealthy after failure threshold: %#v", out.Instances[0])
	}
	if !sameMembers(out.Membership.Reader, []string{"db-2"}) {
		t.Fatalf("observed unhealthy reader should keep reader role membership: %#v", out.Membership.Reader)
	}
}

func TestPlanFallbacksWhenOnlyPreservedReaderIsUnconfirmed(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 3
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:        "db-old",
		Healthy:             true,
		ConsecutiveFailures: 1,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true},
			"db-old": {Healthy: false, Reason: "direct db probe failed"},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("reader should keep preserved reader role membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || !oldReader.ProbeObserved || oldReader.RawHealthy {
		t.Fatalf("raw probe state should retain unhealthy observation: %#v", oldReader)
	}
}

func TestPlanCachedHealthDoesNotReevaluateConfirmedFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-old",
		Role:         v1alpha1.RoleReader,
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("cached health should preserve previous reader without adding fallback: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthCarriesActiveReaderFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.ServiceSummary.Reader.FallbackFromWriter = true
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-new",
		Role:         v1alpha1.RoleWriter,
		Healthy:      true,
	}, {
		InstanceName: "db-old",
		Role:         v1alpha1.RoleReader,
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("cached health should keep reader role membership only: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanCachedHealthCarriesFallbackWhenReaderIsNotReady(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.ServiceSummary.Reader.FallbackFromWriter = true
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-old",
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 0,
		Reason:        "pod not ready",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("cached health should keep reader role membership while reader is not ready: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanCachedHealthClearsFallbackWhenReaderIsPreserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.ServiceSummary.Reader.FallbackFromWriter = true
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:         "db-old",
		Role:                 v1alpha1.RoleReader,
		Healthy:              true,
		ReadyReplicas:        1,
		ConsecutiveFailures:  1,
		ConsecutiveSuccesses: 0,
		Reason:               "different preserved wording is irrelevant",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("cached health should keep reader role membership while reader is preserved: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
}

func TestPlanCachedHealthClearsFallbackWhenReaderIsHealthyAndReady(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-old",
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 1,
		Reason:        "reader recovery fast path",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("cached health should clear carried writer fallback when reader is healthy and ready: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
}

func TestPlanFailoverWindowPinsActiveReaderFallback(t *testing.T) {
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.ServiceSummary.Reader.FallbackFromWriter = true
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true, ReadyReplicas: 1, Reason: "healthy", PodsReady: true},
			"db-old": {Healthy: true, ReadyReplicas: 1, Reason: "healthy", PodsReady: true},
		},
		Now: now,
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("healthy reader should be the declared reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanCachedHealthDoesNotGateReappearedReaderOnRDSMetadata(t *testing.T) {
	now := metav1.Now()
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleReader,
		DbiResourceId:    "dbi-old",
		MissingCount:     3,
		FirstMissingTime: &now,
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-old",
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 1,
		Reason:        "cached healthy before reappear",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader, DbiResourceId: "dbi-old"},
		},
		MissingInstances: resource.Status.MissingInstances,
		RDSMetadataFresh: false,
		Now:              now,
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("reappeared reader should keep declared reader membership: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
	reader := instancePlanByName(out.Instances, "db-old")
	if reader == nil || !reader.Healthy {
		t.Fatalf("cached monitor health remains the traffic signal while identity reconciles: %#v", reader)
	}
}

func TestPlanKeepsWriterTrafficOnMonitorFailure(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: false, ReadyReplicas: 1, Reason: "connect failed"},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-writer"}) {
		t.Fatalf("writer must stay in writer membership despite monitor failure: %#v", out.Membership.Writer)
	}
	if len(out.TrafficForceNone) != 0 {
		t.Fatalf("writer must not be traffic=none on monitor failure: %#v", out.TrafficForceNone)
	}
}

func TestPlanCachedHealthDoesNotRecontaminateAfterFallbackClears(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-old",
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 1,
		Reason:        "reader recovery fast path",
	}}
	discovered := []domain.InstanceObservation{
		{Name: "db-new", Role: domain.RoleWriter},
		{Name: "db-old", Role: domain.RoleReader},
	}

	first := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered:       discovered,
	})
	if !sameMembers(first.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("first cached plan should clear writer fallback: %#v", first.Membership.Reader)
	}
	expectReaderNormalMode(t, first)

	resource.Status.LastAppliedMembership.Reader = domain.CloneStrings(first.Membership.Reader)
	second := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered:       discovered,
	})
	if !sameMembers(second.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("second cached plan should not reintroduce writer fallback: %#v", second.Membership.Reader)
	}
	expectReaderNormalMode(t, second)
}

func TestPlanCachedHealthIntroducesFallbackForConfirmedUnhealthyReader(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-reader"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-writer",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:        "db-reader",
		Role:                v1alpha1.RoleReader,
		Healthy:             false,
		ReadyReplicas:       1,
		ConsecutiveFailures: 3,
		Reason:              "direct db probe failed: connection refused",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-reader"}) {
		t.Fatalf("cached health should keep reader role membership only: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanCachedHealthDoesNotIntroduceFallbackBelowFailureThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-reader"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-writer",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:        "db-reader",
		Role:                v1alpha1.RoleReader,
		Healthy:             true,
		ReadyReplicas:       1,
		ConsecutiveFailures: 1,
		Reason:              "preserved until failureThreshold 1/3: direct db probe failed",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-reader"}) {
		t.Fatalf("cached health should not introduce fallback below failureThreshold: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthDoesNotIntroduceFallbackForUnprobedReader(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-writer",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-new-reader", Role: domain.RoleReader},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-new-reader"}) {
		t.Fatalf("cached health should keep new reader role membership without fallback: %#v", out.Membership.Reader)
	}
}

func TestPlanStagesOldWriterAsReaderWithTrafficFalseDuringTransition(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-new", Role: v1alpha1.RoleReader},
	}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-old",
		Role:         v1alpha1.RoleWriter,
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: false, ReadyReplicas: 1, Reason: "new writer still recovering"},
			"db-old": {Healthy: false, Reason: "old writer restarting"},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-new"}) {
		t.Fatalf("new writer should enter writer membership independent of monitor health: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("old writer should be staged as reader membership during writer transition: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || oldReader.Healthy {
		t.Fatalf("transition exception must not hide monitor unhealthy state: %#v", oldReader)
	}
}

func TestPlanStagesMissingOldWriterAsReaderWithTrafficFalseDuringTransition(t *testing.T) {
	now := metav1.Now()
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-new", Role: v1alpha1.RoleReader},
	}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: false, ReadyReplicas: 1, Reason: "new writer still recovering"},
		},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName:     "db-old",
			Role:             v1alpha1.RoleWriter,
			MissingCount:     1,
			FirstMissingTime: &now,
			LastMissingTime:  &now,
		}},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-new"}) {
		t.Fatalf("new writer should enter writer membership independent of monitor health: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("missing old writer should be staged as reader membership during writer transition: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanStagesMissingOldWriterAsTrafficFalseReaderDuringFailoverWindow(t *testing.T) {
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
		},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName:     "db-old",
			Role:             v1alpha1.RoleWriter,
			MissingCount:     8,
			FirstMissingTime: &now,
			LastMissingTime:  &now,
		}},
		Now: now,
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("failover window should stage missing old writer as reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanKeepsActiveOldWriterReaderTrafficFalseUntilRecovery(t *testing.T) {
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
			"db-old": {Healthy: false, Reason: "old writer restarting"},
		},
		Now: now,
	})

	if !sameMembers(out.Membership.Writer, []string{"db-new"}) {
		t.Fatalf("new writer should stay in writer membership: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("old writer should be staged as reader membership during failover window: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || oldReader.Healthy {
		t.Fatalf("active old writer must stay unhealthy until recovery: %#v", oldReader)
	}
}

func TestPlanAllowsRecoveredOldWriterReaderTrafficDuringFailoverWindow(t *testing.T) {
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new"}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true, ReadyReplicas: 1, Reason: "healthy", PodsReady: true},
			"db-old": {Healthy: true, ReadyReplicas: 1, Reason: "healthy", PodsReady: true},
		},
		Now: now,
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("recovered old writer should become the serving reader membership: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
}

func TestPlanPreservesUnhealthyReaderMembershipAndAddsFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-reader"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-writer",
		Role:         v1alpha1.RoleWriter,
		Healthy:      true,
	}, {
		InstanceName: "db-reader",
		Role:         v1alpha1.RoleReader,
		Healthy:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
			"db-reader": {Healthy: false, Reason: "reader deleted"},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-writer"}) {
		t.Fatalf("writer should stay unchanged: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-reader"}) {
		t.Fatalf("unhealthy reader should keep role membership only: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanExcludesFreshRDSDeletingReaderFromTrafficMembership(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
			"db-reader": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-reader", Status: "deleting"},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-writer"}) {
		t.Fatalf("writer membership = %#v", out.Membership.Writer)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("deleting reader should be excluded from reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	if !sameMembers(out.TrafficForceNone, []string{"db-reader"}) {
		t.Fatalf("deleting reader should force traffic none: %#v", out.TrafficForceNone)
	}
}

func TestPlanKeepsRDSDeletingReaderSuppressedWithoutFreshMetadata(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-reader"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader},
		},
		CachedHealth: true,
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-reader",
			Role:         v1alpha1.RoleReader,
			MissingCount: 3,
			Reason:       v1alpha1.MissingInstanceReasonRDSDeleting,
		}},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-writer"}) {
		t.Fatalf("writer membership = %#v", out.Membership.Writer)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("rds-deleting reader should stay suppressed from reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
	if !sameMembers(out.TrafficForceNone, []string{"db-reader"}) {
		t.Fatalf("rds-deleting reader should keep traffic none without fresh metadata: %#v", out.TrafficForceNone)
	}
}

func TestPlanIgnoresStaleOrMissingRDSMetadataForActiveReaderTraffic(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1

	tests := []struct {
		name     string
		fresh    bool
		metadata []domain.RDSMetadataObservation
	}{
		{
			name:  "stale deleting metadata",
			fresh: false,
			metadata: []domain.RDSMetadataObservation{
				{InstanceName: "db-reader", Status: "deleting"},
			},
		},
		{
			name:     "fresh metadata missing active reader",
			fresh:    true,
			metadata: []domain.RDSMetadataObservation{{InstanceName: "db-writer", Status: "available"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			out := Plan(Input{
				Resource:         resource,
				DiscoveryTrusted: true,
				Discovered: []domain.InstanceObservation{
					{Name: "db-writer", Role: domain.RoleWriter},
					{Name: "db-reader", Role: domain.RoleReader},
				},
				Health: map[string]domain.HealthStatus{
					"db-writer": {Healthy: true},
					"db-reader": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
				},
				RDSMetadataFresh: tc.fresh,
				RDSMetadata:      tc.metadata,
			})

			if !sameMembers(out.Membership.Reader, []string{"db-reader"}) {
				t.Fatalf("active reader should stay in membership: %#v", out.Membership.Reader)
			}
			if len(out.TrafficForceNone) != 0 {
				t.Fatalf("traffic force none should stay empty: %#v", out.TrafficForceNone)
			}
		})
	}
}

func TestPlanDoesNotApplyRDSDeletingTrafficExclusionToWriter(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-writer", Status: "deleting"},
		},
	})

	if !sameMembers(out.Membership.Writer, []string{"db-writer"}) {
		t.Fatalf("writer membership should not be gated by RDS deleting metadata: %#v", out.Membership.Writer)
	}
	if len(out.TrafficForceNone) != 0 {
		t.Fatalf("writer should not force traffic none: %#v", out.TrafficForceNone)
	}
}

func TestPlanDoesNotGateReappearedReaderTrafficOnRDSMetadata(t *testing.T) {
	now := metav1.Now()
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-reader",
		Role:             v1alpha1.RoleReader,
		DbiResourceId:    "dbi-old",
		MissingCount:     3,
		FirstMissingTime: &now,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader, DbiResourceId: "dbi-old"},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
			"db-reader": {Healthy: true, ReadyReplicas: 1, PodsReady: true, Reason: "healthy"},
		},
		RDSMetadataFresh: false,
		MissingInstances: resource.Status.MissingInstances,
		Now:              now,
	})

	if !containsString(out.Membership.Reader, "db-reader") {
		t.Fatalf("reader role membership should remain declared: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
	reader := instancePlanByName(out.Instances, "db-reader")
	if reader == nil || !reader.Healthy {
		t.Fatalf("RDS identity is not a reader traffic admission condition: %#v", reader)
	}
}

func TestPlanDoesNotGateReaderTrafficAfterRequireBudgetExhaustion(t *testing.T) {
	now := metav1.Now()
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario: v1alpha1.RDSMetadataGateReaderReappearance,
		Target:   "db-reader",
		Policy:   v1alpha1.RDSMetadataRequire,
		Scope:    v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
		Phase:    v1alpha1.RDSMetadataGateExhausted,
	}}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:  "db-reader",
		Role:          v1alpha1.RoleReader,
		DbiResourceId: "dbi-old",
		MissingCount:  3,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader, DbiResourceId: "dbi-old"},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
			"db-reader": {Healthy: true, ReadyReplicas: 1, PodsReady: true, Reason: "healthy"},
		},
		RDSMetadataFresh: false,
		MissingInstances: resource.Status.MissingInstances,
		Now:              now,
	})

	expectReaderNormalMode(t, out)
	if reader := instancePlanByName(out.Instances, "db-reader"); reader == nil || !reader.Healthy {
		t.Fatalf("Require holds identity reconciliation, not traffic: %#v", reader)
	}
}

func TestPlanAppliesReaderReplacementTokenOncePerMissingEpisode(t *testing.T) {
	now := metav1.Now()
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:     "db-reader",
		Role:             v1alpha1.RoleReader,
		DbiResourceId:    "dbi-old",
		ReplacementToken: "missing-old",
	}}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-reader",
		Role:             v1alpha1.RoleReader,
		DbiResourceId:    "dbi-old",
		ReplacementToken: "missing-old",
		FirstMissingTime: &now,
	}}
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario:       v1alpha1.RDSMetadataGateReaderReappearance,
		Target:         "db-reader",
		TriggerId:      "missing-new",
		Policy:         v1alpha1.RDSMetadataPrefer,
		Dispatch:       v1alpha1.RDSMetadataDispatchUrgent,
		Scope:          v1alpha1.RDSMetadataScopeReaderIdentityReconcile,
		Phase:          v1alpha1.RDSMetadataGateExhausted,
		IdentityResult: v1alpha1.RDSMetadataIdentityReplacement,
	}}
	input := Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-reader", Role: domain.RoleReader, DbiResourceId: "dbi-old",
		}},
		Health: map[string]domain.HealthStatus{
			"db-reader": {Healthy: true, ReadyReplicas: 1, PodsReady: true, Reason: "healthy"},
		},
		MissingInstances: resource.Status.MissingInstances,
		Now:              now,
	}

	first := Plan(input)
	reader := instancePlanByName(first.Instances, "db-reader")
	if reader == nil || reader.ReplacementToken != "missing-new" {
		t.Fatalf("replacement token was not advanced: %#v", reader)
	}

	resource.Status.Instances[0].ReplacementToken = reader.ReplacementToken
	second := Plan(input)
	reader = instancePlanByName(second.Instances, "db-reader")
	if reader == nil || reader.ReplacementToken != "missing-new" {
		t.Fatalf("same missing episode must retain one stable token: %#v", reader)
	}
}

func TestPlanKeepsReaderReplacementTokenWhenIdentityIsSame(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-reader", Role: v1alpha1.RoleReader, DbiResourceId: "dbi-old", ReplacementToken: "missing-old",
	}}
	resource.Status.RDSMetadataGates = []v1alpha1.RDSMetadataGateStatus{{
		Scenario:       v1alpha1.RDSMetadataGateReaderReappearance,
		Target:         "db-reader",
		TriggerId:      "missing-new",
		Phase:          v1alpha1.RDSMetadataGateSatisfied,
		IdentityResult: v1alpha1.RDSMetadataIdentitySame,
	}}
	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{{
			Name: "db-reader", Role: domain.RoleReader, DbiResourceId: "dbi-old",
		}},
	})
	reader := instancePlanByName(out.Instances, "db-reader")
	if reader == nil || reader.ReplacementToken != "missing-old" {
		t.Fatalf("same physical reader must keep the existing rollout token: %#v", reader)
	}
}

func TestPlanAllowsReappearedReaderTrafficAfterFreshDbiChange(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:  "db-reader",
		Role:          v1alpha1.RoleReader,
		DbiResourceId: "dbi-old",
		MissingCount:  3,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-writer", Role: domain.RoleWriter},
			{Name: "db-reader", Role: domain.RoleReader, DbiResourceId: "dbi-new"},
		},
		Health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true},
			"db-reader": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
		},
		RDSMetadataFresh: true,
		MissingInstances: resource.Status.MissingInstances,
	})

	if !sameMembers(out.Membership.Reader, []string{"db-reader"}) {
		t.Fatalf("reader role membership should remain declared: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthDisabledOnlyReaderSuppressesFallback(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-old", Enabled: &disabled}}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-new",
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-old",
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 1,
		Disabled:      true,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
	})

	if !out.ReaderFallbackSuppressed {
		t.Fatalf("disabled-only reader should suppress fallback: %#v", out)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("disabled-only reader must not carry writer fallback: %#v", out.Membership.Reader)
	}
}

func TestPlanPreservesMissingReaderBeforeRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 2,
		}},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("missing reader should be preserved before threshold: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanFallbacksWhileMissingReaderIsPreserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 2,
		}},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("missing reader should stay in reader membership: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanDropsMissingReaderAtRemoveThreshold(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	past := metav1.NewTime(now.Add(-11 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		Now:              now,
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName:     "db-old",
			MissingCount:     3,
			FirstMissingTime: &past,
		}},
	})

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("missing reader should be dropped at threshold without writer contamination: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanPreservesMissingReaderUntilRemoveWindow(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		Now:              now,
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName:     "db-old",
			MissingCount:     3,
			FirstMissingTime: &now,
		}},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("missing reader should be preserved until removeAfterMissingSeconds passes: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanFallbacksToWriterAfterMissingReaderThreshold(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	past := metav1.NewTime(now.Add(-11 * time.Second))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		Now:              now,
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName:     "db-old",
			MissingCount:     3,
			FirstMissingTime: &past,
		}},
	})

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("reader membership should be empty after missing threshold: %#v", out.Membership.Reader)
	}
	expectReaderFallbackMode(t, out)
}

func TestPlanKeepsHealthyUntilFailureThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 3
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:        "db-1",
		Healthy:             true,
		ConsecutiveFailures: 1,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-1", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-1": {Healthy: false, Reason: "transient"}},
	})

	if !out.Instances[0].Healthy || out.Instances[0].ConsecutiveFailures != 2 {
		t.Fatalf("threshold should preserve health: %#v", out.Instances[0])
	}
	if len(out.Membership.Writer) != 1 || out.Membership.Writer[0] != "db-1" {
		t.Fatalf("membership should be preserved: %#v", out.Membership.Writer)
	}
}

func TestPlanDoesNotCarryHealthAcrossPhysicalReplacement(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 3
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-1",
		Healthy:              true,
		ConsecutiveSuccesses: 4,
		DbiResourceId:        "dbi-old",
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{{
			Name:          "db-1",
			Role:          domain.RoleWriter,
			DbiResourceId: "dbi-new",
		}},
		CachedHealth: true,
	})

	if out.Instances[0].Healthy || out.Instances[0].ConsecutiveSuccesses != 0 || out.Instances[0].Reason != "monitor unknown" {
		t.Fatalf("replacement must not inherit cached health: %#v", out.Instances[0])
	}
	if !sameMembers(out.Membership.Writer, []string{"db-1"}) {
		t.Fatalf("replacement should still keep writer role membership: %#v", out.Membership.Writer)
	}
}

func TestPlanWaitsForRecoveryThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 2
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-1",
		Healthy:      false,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-1", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-1": {Healthy: true, Reason: "healthy", ReadyReplicas: 1, PodsReady: true}},
	})

	if out.Instances[0].Healthy || out.Instances[0].ConsecutiveSuccesses != 1 {
		t.Fatalf("first recovery observation should stay unhealthy: %#v", out.Instances[0])
	}
	if !sameMembers(out.Membership.Writer, []string{"db-1"}) {
		t.Fatalf("writer role membership should not wait for recovery threshold: %#v", out.Membership.Writer)
	}
}

func TestPlanReaderRecoveryFastPathDuringFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 2
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-old",
		Role:         v1alpha1.RoleReader,
		Healthy:      false,
	}}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true},
			"db-old": {Healthy: true, Reason: "healthy", ReadyReplicas: 1, PodsReady: true},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("recovered reader should replace writer fallback on first raw success: %#v", out.Membership.Reader)
	}
	expectReaderNormalMode(t, out)
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || !oldReader.Healthy || oldReader.ConsecutiveSuccesses != 1 {
		t.Fatalf("reader fast path should bypass recovery threshold: %#v", oldReader)
	}
}

func TestPlanDisabledReaderSuppressesConfirmedFallbackAndFastPath(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 2
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-old", Enabled: &disabled}}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		Health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true},
			"db-old": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		},
	})

	if !out.ReaderFallbackSuppressed {
		t.Fatalf("disabled reader should suppress fallback: %#v", out)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("disabled reader must not be reintroduced by fast path or fallback: %#v", out.Membership.Reader)
	}
}

func sameMembers(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	expected := map[string]bool{}
	for _, value := range right {
		expected[value] = true
	}
	for _, value := range left {
		if !expected[value] {
			return false
		}
	}
	return true
}

func expectReaderFallbackMode(t *testing.T, out Output) {
	t.Helper()
	if out.ReaderServiceMode != ReaderServiceModeFallbackAny {
		t.Fatalf("expected reader fallback-any mode, got %q with reader membership %#v", out.ReaderServiceMode, out.Membership.Reader)
	}
}

func expectReaderNormalMode(t *testing.T, out Output) {
	t.Helper()
	if out.ReaderServiceMode != ReaderServiceModeNormal {
		t.Fatalf("expected reader normal mode, got %q with reader membership %#v", out.ReaderServiceMode, out.Membership.Reader)
	}
}

func instancePlanByName(instances []domain.InstancePlan, name string) *domain.InstancePlan {
	for i := range instances {
		if instances[i].Name == name {
			return &instances[i]
		}
	}
	return nil
}

func int32Ptr(v int32) *int32 { return &v }
