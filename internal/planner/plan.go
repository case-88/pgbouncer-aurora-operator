// plan.go is the decide-layer entry point. Plan() turns one observation
// snapshot (discovery, health, missing debounce, RDS metadata) into the
// desired routing state, then lets each topology scenario contribute in a
// fixed order. Merge precedence, from strongest to weakest:
//
//  1. traffic=none (deletion/disable/retention)   — reader_remove.go
//  2. failover desired state (writer transition)  — failover.go
//  3. reader fallback (member-any, window pin)    — reader_fallback.go
//  4. health policy (thresholds, writer invariant) — traffic.go
//  5. default: every workload starts traffic=false
//
// Scenarios never call into each other's internals; they only read the
// snapshot and amend the Output.
package planner

import (
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Input struct {
	Resource         *v1alpha1.PgBouncerAurora
	DiscoveryTrusted bool
	Discovered       []domain.InstanceObservation
	Health           map[string]domain.HealthStatus
	CachedHealth     bool
	MissingInstances []v1alpha1.MissingInstanceStatus
	RDSMetadataFresh bool
	RDSMetadata      []domain.RDSMetadataObservation
	Now              metav1.Time
}

type Output struct {
	Instances         []domain.InstancePlan
	Membership        domain.ServiceMembership
	ReaderServiceMode ReaderServiceMode
	TrafficForceTrue  []string
	TrafficForceNone  []string
	Frozen            bool
	Reasons           []string

	ReaderFallbackSuppressed       bool
	ReaderFallbackSuppressedReason string
}

type ReaderServiceMode string

const (
	ReaderServiceModeNormal      ReaderServiceMode = "normal"
	ReaderServiceModeFallbackAny ReaderServiceMode = "fallback-any"
)

func Plan(input Input) Output {
	out := Output{ReaderServiceMode: ReaderServiceModeNormal}
	if input.Resource == nil {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "missing resource")
		return out
	}
	if !input.DiscoveryTrusted {
		out.Frozen = true
		out.Reasons = append(out.Reasons, "discovery untrusted")
		out.Instances = instancePlansFromStatus(input.Resource.Status.Instances)
		out.Membership = domain.ServiceMembership{
			Writer: domain.CloneStrings(input.Resource.Status.LastAppliedMembership.Writer),
			Reader: domain.CloneStrings(input.Resource.Status.LastAppliedMembership.Reader),
		}
		out.ReaderServiceMode = readerServiceModeFromStatus(input.Resource)
		return out
	}

	previous := previousInstanceStatus(input.Resource.Status.Instances)
	discoveredWriter := domain.SingleDiscoveredWriter(input.Discovered)
	discoveredReaderCount := 0
	disabledDiscoveredReaderCount := 0
	enabledDiscoveredReaderCount := 0
	for _, observed := range input.Discovered {
		previousStatus, hadPrevious := previous[observed.Name]
		if physicalIdentityChanged(observed.DbiResourceId, previousStatus.DbiResourceId) {
			previousStatus = v1alpha1.InstanceStatus{}
			hadPrevious = false
		}
		plan := domain.InstancePlan{
			InstanceObservation: observed,
			Healthy:             false,
			Reason:              "monitor unknown",
			Replicas:            domain.DesiredReplicas(input.Resource.Spec.PgBouncer, observed.Name),
		}
		if domain.InstanceDisabled(input.Resource.Spec.PgBouncer, observed.Name) {
			if observed.Role == domain.RoleReader {
				discoveredReaderCount++
				disabledDiscoveredReaderCount++
			}
			plan.Disabled = true
			plan.Replicas = 0
			plan.PodsReady = true
			plan.Reason = "disabled by spec.pgbouncer.instanceOverrides"
			out.Instances = append(out.Instances, plan)
			continue
		}
		if observed.Role == domain.RoleReader {
			discoveredReaderCount++
			enabledDiscoveredReaderCount++
		}
		if input.CachedHealth {
			plan = applyCachedHealth(plan, previousStatus)
		} else if health, ok := input.Health[observed.Name]; ok {
			plan.ProbeObserved = true
			plan.RawHealthy = health.Healthy
			plan.Healthy = health.Healthy
			plan.FailureKind = health.FailureKind
			plan.Reason = health.Reason
			plan.ReadyReplicas = health.ReadyReplicas
			plan.PodsReady = health.PodsReady
			if plan.Healthy && plan.Reason == "" {
				plan.Reason = "healthy"
			}
			plan = applyPodReadinessGate(plan)
		}
		if !input.CachedHealth {
			plan = applyMonitorThresholds(input.Resource, plan, previousStatus, hadPrevious)
		}
		if readerPhysicalIdentityPending(input, observed, input.Now) {
			plan.Healthy = false
			plan.RawHealthy = false
			plan.Reason = "pending fresh RDS metadata"
			out.Reasons = append(out.Reasons, "reader traffic waiting for fresh RDS metadata")
		}
		out.Instances = append(out.Instances, plan)
		if readerTrafficSuppressed(input, observed) {
			out.TrafficForceNone = append(out.TrafficForceNone, observed.Name)
			out.Reasons = append(out.Reasons, "reader traffic disabled by lifecycle")
			continue
		}
		switch observed.Role {
		case domain.RoleWriter:
			out.Membership.Writer = append(out.Membership.Writer, observed.Name)
		case domain.RoleReader:
			out.Membership.Reader = append(out.Membership.Reader, observed.Name)
		}
	}

	sortInstancePlans(out.Instances)
	sort.Strings(out.Membership.Writer)
	sort.Strings(out.Membership.Reader)
	sort.Strings(out.TrafficForceNone)

	if discoveredReaderCount > 0 && enabledDiscoveredReaderCount == 0 && disabledDiscoveredReaderCount == discoveredReaderCount {
		out.ReaderFallbackSuppressed = true
		out.ReaderFallbackSuppressedReason = "AllDiscoveredReadersDisabledByOverride"
	}

	stabilizeWriterMembership(input.Resource, &out, input.MissingInstances, input.Now)
	preserveWriterTransitionReaderMembership(input.Resource, &out, discoveredWriter, input.MissingInstances, input.Now)
	preserveMissingReaderMembership(input.Resource, &out, input.MissingInstances, input.Now)
	applyReaderRecoveryFastPath(input.Resource, &out)
	stabilizeReaderMembership(input.Resource, &out, input.MissingInstances, input.CachedHealth, input.Now)
	return out
}

func instancePlansFromStatus(items []v1alpha1.InstanceStatus) []domain.InstancePlan {
	out := make([]domain.InstancePlan, 0, len(items))
	for _, item := range items {
		if item.InstanceName == "" {
			continue
		}
		plan := domain.InstancePlan{
			InstanceObservation: domain.InstanceObservation{
				Name:             item.InstanceName,
				Endpoint:         item.Endpoint,
				Port:             item.Port,
				Role:             item.Role,
				AvailabilityZone: item.AvailabilityZone,
				DbiResourceId:    item.DbiResourceId,
			},
			Healthy:              item.Healthy,
			Disabled:             item.Disabled,
			FailureKind:          item.FailureKind,
			Reason:               item.Reason,
			Replicas:             item.DesiredReplicas,
			ReadyReplicas:        item.ReadyReplicas,
			ConsecutiveFailures:  item.ConsecutiveFailures,
			ConsecutiveSuccesses: item.ConsecutiveSuccesses,
		}
		plan.PodsReady = domain.InstanceAllPodsReady(plan)
		out = append(out, plan)
	}
	sortInstancePlans(out)
	return out
}

func filterEnabledInstances(spec v1alpha1.PgBouncerSpec, values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !domain.InstanceDisabled(spec, value) {
			out = append(out, value)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func defaultInt32(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}
