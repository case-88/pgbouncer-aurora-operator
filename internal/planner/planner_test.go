package planner

import (
	"testing"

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
	if len(out.Membership.Reader) != 1 || out.Membership.Reader[0] != "db-1" {
		t.Fatalf("reader fallback mismatch: %#v", out.Membership.Reader)
	}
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
	if len(out.Membership.Reader) != 1 || out.Membership.Reader[0] != "db-1" {
		t.Fatalf("reader fallback default mismatch: %#v", out.Membership.Reader)
	}
}

func TestPlanReaderEmptyFallbackPolicyOverridesDeprecatedServiceField(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = boolPtr(false)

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
		t.Fatalf("topology fallback policy should override deprecated service field: %#v", out.Membership.Reader)
	}
}

func TestPlanReplicaOverride(t *testing.T) {
	defaultReplicas := int32(1)
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.PgBouncer.Replicas = &defaultReplicas
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", Replicas: 3}}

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
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", Enabled: &disabled, Replicas: 3}}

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
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-3", Enabled: &disabled}}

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
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-1", Enabled: &disabled}}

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

func TestPlanAddsReaderRoleMembershipWithoutHealthButNotWriter(t *testing.T) {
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

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("unknown writer health must not become writer membership: %#v", out.Membership.Writer)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("unknown reader health must not become reader traffic membership: %#v", out.Membership.Reader)
	}
	if out.Instances[0].Healthy || out.Instances[1].Healthy {
		t.Fatalf("unknown health must be unhealthy by default: %#v", out.Instances)
	}
}

func TestPlanDropsStalePreviousWriterWhenNoHealthyWriter(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"old-writer"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "new-writer", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"new-writer": {Healthy: false, Reason: "pod not ready"}},
	})

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("stale writer without missing status should not be preserved: %#v", out.Membership.Writer)
	}
}

func TestPlanDropsObservedUnhealthyPreviousWriterAfterFailureThreshold(t *testing.T) {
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
	if len(out.Membership.Writer) != 0 {
		t.Fatalf("observed unhealthy writer should be removed from membership: %#v", out.Membership.Writer)
	}
}

func TestPlanPreservesMissingWriterBeforeRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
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

	if len(out.Membership.Writer) != 1 || out.Membership.Writer[0] != "db-old" {
		t.Fatalf("missing writer should be preserved before threshold: %#v", out.Membership.Writer)
	}
}

func TestPlanDropsMissingWriterAtRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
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

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("missing writer should be dropped at threshold: %#v", out.Membership.Writer)
	}
}

func TestPlanPreservesMissingWriterWhenNoWriterObserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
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

func TestPlanDropsStalePreviousReaderWhenNoReaderAndNoFallback(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Status.LastAppliedMembership.Reader = []string{"old-reader"}
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = boolPtr(false)

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "writer", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"writer": {Healthy: true}},
	})

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("stale reader without missing status should not be preserved: %#v", out.Membership.Reader)
	}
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
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("observed unhealthy reader should leave reader traffic membership: %#v", out.Membership.Reader)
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("reader should keep preserved reader and add writer fallback: %#v", out.Membership.Reader)
	}
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || !oldReader.ProbeObserved || oldReader.RawHealthy {
		t.Fatalf("raw probe state should retain unhealthy observation: %#v", oldReader)
	}
}

func TestPlanDoesNotFallbackWhenReaderEmptyFallbackDisabled(t *testing.T) {
	enabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = &enabled
	resource.Spec.Monitor.FailureThreshold = 3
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
		t.Fatalf("fallback disabled should keep only the declared reader role membership: %#v", out.Membership.Reader)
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("cached health should carry active writer fallback membership: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthCarriesFallbackWhenReaderIsNotReady(t *testing.T) {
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("cached health should carry writer fallback while reader is not ready: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthCarriesFallbackWhenReaderIsPreserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("cached health should carry writer fallback while reader is preserved: %#v", out.Membership.Reader)
	}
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

	resource.Status.LastAppliedMembership.Reader = cloneStrings(first.Membership.Reader)
	second := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		CachedHealth:     true,
		Discovered:       discovered,
	})
	if !sameMembers(second.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("second cached plan should not reintroduce writer fallback: %#v", second.Membership.Reader)
	}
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

	if !sameMembers(out.Membership.Reader, []string{"db-writer"}) {
		t.Fatalf("cached health should introduce writer fallback for confirmed unhealthy reader: %#v", out.Membership.Reader)
	}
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

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("cached health should not introduce fallback or reader membership for never-probed reader: %#v", out.Membership.Reader)
	}
}

func TestPlanPreservesOldWriterReaderMembershipDuringWriterTransition(t *testing.T) {
	enabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = &enabled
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

	if len(out.Membership.Writer) != 0 {
		t.Fatalf("planner should leave unhealthy new writer promotion to reconciler fast path: %#v", out.Membership.Writer)
	}
	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("old writer should stay in reader membership during writer transition: %#v", out.Membership.Reader)
	}
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || oldReader.Healthy {
		t.Fatalf("transition exception must not hide monitor unhealthy state: %#v", oldReader)
	}
}

func TestPlanDropsUnhealthyReaderWhenWriterIsUnchanged(t *testing.T) {
	enabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = &enabled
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
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("unhealthy non-transition reader should leave traffic membership: %#v", out.Membership.Reader)
	}
}

func TestPlanCachedHealthDisabledOnlyReaderSuppressesFallback(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-old", Enabled: &disabled}}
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
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("missing reader should be preserved with writer fallback before threshold: %#v", out.Membership.Reader)
	}
}

func TestPlanFallbacksWhileMissingReaderIsPreserved(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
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

	if !sameMembers(out.Membership.Reader, []string{"db-new", "db-old"}) {
		t.Fatalf("missing reader should coexist with writer fallback: %#v", out.Membership.Reader)
	}
}

func TestPlanDropsMissingReaderAtRemoveThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
	resource.Spec.TopologyPolicy.ReaderEmptyFallback.Enabled = boolPtr(false)
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 3,
		}},
	})

	if len(out.Membership.Reader) != 0 {
		t.Fatalf("missing reader should be dropped at threshold: %#v", out.Membership.Reader)
	}
}

func TestPlanFallbacksToWriterAfterMissingReaderThreshold(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 1
	resource.Spec.TopologyPolicy.RemoveAfterMissingCount = 3
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}

	out := Plan(Input{
		Resource:         resource,
		DiscoveryTrusted: true,
		Discovered:       []domain.InstanceObservation{{Name: "db-new", Role: domain.RoleWriter}},
		Health:           map[string]domain.HealthStatus{"db-new": {Healthy: true}},
		MissingInstances: []v1alpha1.MissingInstanceStatus{{
			InstanceName: "db-old",
			MissingCount: 3,
		}},
	})

	if len(out.Membership.Reader) != 1 || out.Membership.Reader[0] != "db-new" {
		t.Fatalf("reader should fallback to writer after threshold: %#v", out.Membership.Reader)
	}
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
	if len(out.Membership.Writer) != 0 {
		t.Fatalf("replacement should wait for fresh monitor result: %#v", out.Membership.Writer)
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
		Health:           map[string]domain.HealthStatus{"db-1": {Healthy: true, Reason: "healthy"}},
	})

	if out.Instances[0].Healthy || out.Instances[0].ConsecutiveSuccesses != 1 {
		t.Fatalf("first recovery observation should stay unhealthy: %#v", out.Instances[0])
	}
	if len(out.Membership.Writer) != 0 {
		t.Fatalf("membership should wait for recovery threshold: %#v", out.Membership.Writer)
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
			"db-old": {Healthy: true, Reason: "healthy", ReadyReplicas: 1},
		},
	})

	if !sameMembers(out.Membership.Reader, []string{"db-old"}) {
		t.Fatalf("recovered reader should replace writer fallback on first raw success: %#v", out.Membership.Reader)
	}
	oldReader := instancePlanByName(out.Instances, "db-old")
	if oldReader == nil || !oldReader.Healthy || oldReader.ConsecutiveSuccesses != 1 {
		t.Fatalf("reader fast path should bypass recovery threshold: %#v", oldReader)
	}
}

func TestPlanDisabledReaderSuppressesConfirmedFallbackAndFastPath(t *testing.T) {
	disabled := false
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Spec.Monitor.RecoveryThreshold = 2
	resource.Spec.PgBouncer.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-old", Enabled: &disabled}}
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
			"db-old": {Healthy: true, ReadyReplicas: 1},
		},
	})

	if !out.ReaderFallbackSuppressed {
		t.Fatalf("disabled reader should suppress fallback: %#v", out)
	}
	if len(out.Membership.Reader) != 0 {
		t.Fatalf("disabled reader must not be reintroduced by fast path or fallback: %#v", out.Membership.Reader)
	}
}

func boolPtr(value bool) *bool {
	return &value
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

func instancePlanByName(instances []domain.InstancePlan, name string) *domain.InstancePlan {
	for i := range instances {
		if instances[i].Name == name {
			return &instances[i]
		}
	}
	return nil
}
