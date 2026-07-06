package controller

import (
	"context"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
)

// observation is one tick's collected view of the world: Aurora topology from
// discovery, backend health from the monitor, and the missing-instance
// debounce state. The reconcile pipeline assembles it once so planning and
// apply decisions all work from the same consistent snapshot.
type observation struct {
	discovery       domain.DiscoveryResult
	discoveryRan    bool
	discoveryFailed bool
	health          map[string]domain.HealthStatus
	monitorRan      bool
	cachedHealth    bool
	monitorErr      string
	missing         []v1alpha1.MissingInstanceStatus
}

// observe runs the observe phase of the reconcile pipeline: evaluate
// discovery, evaluate backend health, and advance the missing-instance
// debounce. It only reads state — no workload or service mutation happens
// here. Log lines for stage outcomes live here too so the pipeline in
// Reconcile stays readable.
func (r *PgBouncerAuroraReconciler) observe(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) (observation, error) {
	obs := observation{}
	var err error
	obs.discovery, obs.discoveryRan, obs.discoveryFailed, err = r.discoveryFor(ctx, resource, now)
	if err != nil {
		log.Error(err, "discovery errored")
		return obs, err
	}
	log.V(1).Info("discovery evaluated",
		"ran", obs.discoveryRan,
		"trusted", obs.discovery.Trusted,
		"failed", obs.discoveryFailed,
		"reason", truncateLogValue(obs.discovery.Reason),
		"instances", len(obs.discovery.Instances),
		"writer", countDiscoveredRole(obs.discovery.Instances, domain.RoleWriter),
		"reader", countDiscoveredRole(obs.discovery.Instances, domain.RoleReader),
	)
	// Log a discovery failure only on the transition into untrusted, not on every
	// tick we stay untrusted, so a persistent outage does not spam Error lines.
	if obs.discoveryFailed || (!obs.discovery.Trusted && !conditionStatusIs(resource.Status.Conditions, "DiscoveryTrusted", metav1.ConditionFalse)) {
		logDiscoveryFailure(log, resource, obs.discovery, obs.discoveryFailed)
	}
	// Only a fresh, trusted run that actually changed topology triggers the
	// event log and an early RDS-metadata refresh (the Reader Add / Failover /
	// Blue-Green cases where fresh AZ/DBI/ARN is worth fetching sooner).
	if obs.discoveryRan && obs.discovery.Trusted && topologyChanged(obs.discovery.Instances, resource.Status.LastKnownTopology.Instances) {
		diff := topologyDiffForLog(obs.discovery.Instances, resource.Status.LastKnownTopology.Instances)
		writer := countDiscoveredRole(obs.discovery.Instances, domain.RoleWriter)
		reader := countDiscoveredRole(obs.discovery.Instances, domain.RoleReader)
		log.Info(topologyChangeMessage(diff, writer, reader),
			"instances", len(obs.discovery.Instances),
			"writer", writer,
			"reader", reader,
		)
		requestRDSMetadataRefresh(r.RDSMetadataRequests, resource, obs.discovery, resource.Status.LastKnownTopology.Instances, log)
	}

	obs.health = healthFromStatus(resource.Status.Instances)
	obs.cachedHealth = true
	// In schedule-driven mode a separate monitor job owns health probing and
	// records it into status; the reconciler just consumes cached health here.
	// Only in the non-scheduled mode does the reconcile run probes inline.
	if r.ScheduleEvents == nil {
		obs.health, obs.monitorRan, obs.cachedHealth, obs.monitorErr, err = r.healthFor(ctx, resource, obs.discovery, obs.discoveryRan, now)
		if err != nil {
			log.Error(err, "monitor errored")
			return obs, err
		}
	}
	rawHealthy := countHealthy(obs.health)
	rawUnhealthy := countUnhealthy(obs.health)
	log.V(1).Info("monitor evaluated",
		"ran", obs.monitorRan,
		"cached", obs.cachedHealth,
		"reason", truncateLogValue(obs.monitorErr),
		"probedHealthy", rawHealthy,
		"probedUnhealthy", rawUnhealthy,
		"instances", len(obs.health),
	)
	if obs.monitorErr != "" {
		// Falls back to cached health and self-heals next tick; a trace, not an Error.
		log.V(1).Info("monitor probe failed; using cached health",
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(obs.health),
			"reason", truncateLogValue(obs.monitorErr),
		)
	} else if rawUnhealthy > 0 && !obs.monitorRan {
		log.V(1).Info("cached monitor status has unhealthy backends",
			"ran", obs.monitorRan,
			"cached", obs.cachedHealth,
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(obs.health),
		)
	}

	// Missing-instance debounce state only advances on a fresh trusted discovery;
	// a cached tick carries the last computed set forward unchanged.
	obs.missing = domain.CloneMissingInstances(resource.Status.MissingInstances)
	if obs.discoveryRan {
		obs.missing = planner.MissingInstancesFor(resource, obs.discovery, obs.discoveryRan, now)
	}
	return obs, nil
}
