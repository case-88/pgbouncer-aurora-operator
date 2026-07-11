package runtime

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// healthFor decides whether to probe backends this tick and returns the health
// map, whether it ran, whether the value is cached, and any probe error. It only
// probes when there is something new to learn (monitor interval elapsed, topology
// changed, first observation, or pod readiness shifted); otherwise it reuses
// cached health to avoid hammering every backend on unrelated wake-ups. Health
// is never trusted while discovery is untrusted.
func (r *PgBouncerAuroraReconciler) healthFor(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	discoveryRan bool,
	readyCounts map[string]int32,
	now metav1.Time,
) (map[string]domain.HealthStatus, bool, bool, string, error) {
	// No trusted topology means no meaningful backend set to probe; return empty
	// so the planner keeps the last known routing instead of reacting to health.
	if !discovery.Trusted {
		return map[string]domain.HealthStatus{}, false, false, "", nil
	}
	if r.Monitor == nil {
		return observe.HealthFromStatus(resource.Status.Instances), false, true, "", nil
	}
	shouldRunMonitor := observe.MonitorDue(resource, now) ||
		control.DecideDiscoveryTopology(discovery.Instances, resource.Status.LastKnownTopology.Instances).Changed ||
		(discoveryRan && len(resource.Status.Instances) == 0)
	// Even if not otherwise due, a change in pod readiness can flip traffic
	// eligibility, so re-probe to keep membership decisions in sync with pods.
	if !shouldRunMonitor {
		shouldRunMonitor = observe.ReadinessChanged(resource, readyCounts)
	}
	if shouldRunMonitor {
		health, err := r.observer().CheckHealth(ctx, resource, monitorDiscoveryInstances(resource, discovery, now), readyCounts)
		if err != nil {
			// A probe error must not detach traffic: fall back to cached health and
			// surface the error string so status/logs record it and self-heal next tick.
			return observe.HealthFromStatus(resource.Status.Instances), false, true, err.Error(), nil
		}
		return health, true, false, "", nil
	}
	return observe.HealthFromStatus(resource.Status.Instances), false, true, "", nil
}

func monitorDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, now metav1.Time) []domain.InstanceObservation {
	instances := enabledDiscoveryInstances(resource, discovery.Instances)
	if resource == nil || !discovery.Trusted || len(instances) == 0 {
		return instances
	}
	prePlan := control.Plan(control.Input{
		Resource:         resource,
		DiscoveryTrusted: discovery.Trusted,
		Discovered:       instances,
		CachedHealth:     true,
		MissingInstances: domain.CloneMissingInstances(resource.Status.MissingInstances),
		RDSMetadataFresh: discovery.RDSMetadataFresh,
		RDSMetadata:      discovery.RDSMetadata,
		Now:              now,
	})
	suppressed := domain.StringSet(prePlan.TrafficForceNone)
	if len(suppressed) == 0 {
		return instances
	}
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if suppressed[instance.Name] {
			continue
		}
		out = append(out, instance)
	}
	return out
}
