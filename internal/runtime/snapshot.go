package runtime

import (
	"context"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// observation is one tick's collected view of the world: Aurora topology from
// discovery, backend health from the monitor, and the missing-instance
// debounce state. The reconcile pipeline assembles it once so planning and
// apply decisions all work from the same consistent snapshot.
type observation struct {
	discovery       domain.DiscoveryResult
	discoveryRan    bool
	discoveryFailed bool
	readyCounts     map[string]int32
	health          map[string]domain.HealthStatus
	monitorRan      bool
	cachedHealth    bool
	monitorErr      string
	missing         []v1alpha1.MissingInstanceStatus
	// greenProbes holds the tolerant green-side probe results gathered while a
	// blue/green deployment is in its prepared window, keyed by green instance
	// name. Empty outside that window.
	greenProbes map[string]domain.GreenProbe
	// switchover is the source-0 fast-switchover metadata signal read from the
	// blue endpoint during the prepared window.
	switchover observe.SwitchoverSignal
}

// observer builds the observation facade over this reconciler's component
// dependencies. Observation logic lives in internal/observe; the pump just
// asks the Observer to look and hands back the primitives it needs.
func (r *PgBouncerAuroraReconciler) observer() *observe.Observer {
	return &observe.Observer{
		Client:              r.Client,
		Discovery:           r.Discovery,
		Monitor:             r.Monitor,
		BlueGreenCache:      r.BlueGreenCache,
		MetadataCompletions: r.MetadataCompletions,
	}
}

// observe runs the observe phase of the reconcile pipeline: evaluate
// discovery, evaluate backend health, and advance the missing-instance
// debounce. It only reads state — no workload or service mutation happens
// here. Log lines for stage outcomes live here too so the pipeline in
// Reconcile stays readable.
func (r *PgBouncerAuroraReconciler) observe(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) (observation, error) {
	obs := observation{}
	var err error
	obs.discovery, obs.discoveryRan, obs.discoveryFailed, err = r.observer().DiscoveryFor(ctx, resource, now)
	if err != nil {
		// A discovery provider hard error (throttling, network, IAM) is folded into
		// an untrusted, failed observation so the pass still records the failure in
		// status (ConsecutiveDiscoveryFailures, DiscoveryTrusted=false) and freezes
		// routing at the last known-good, instead of aborting before the status
		// write. Aborting would leave status stale during the exact outage it should
		// surface, and re-log an Error every tick. This mirrors the old scheduled
		// discovery job; logDiscoveryFailure below throttles the line to transitions.
		obs.discovery = domain.DiscoveryResult{Trusted: false, Reason: "discovery errored: " + err.Error()}
		obs.discoveryRan, obs.discoveryFailed, err = true, true, nil
	}
	logging.Debug(log, logging.Event{
		Summary: "discovery evaluated",
		Attrs: []any{
			"ran", obs.discoveryRan,
			"trusted", obs.discovery.Trusted,
			"failed", obs.discoveryFailed,
			"reason", logging.Truncate(obs.discovery.Reason),
			"instances", len(obs.discovery.Instances),
			"writer", domain.CountDiscoveredRole(obs.discovery.Instances, domain.RoleWriter),
			"reader", domain.CountDiscoveredRole(obs.discovery.Instances, domain.RoleReader),
		},
	})
	// Log a discovery failure only on the transition into untrusted, not on every
	// tick we stay untrusted, so a persistent outage does not spam Error lines.
	if obs.discoveryFailed || (!obs.discovery.Trusted && !conditionStatusIs(resource.Status.Conditions, "DiscoveryTrusted", metav1.ConditionFalse)) {
		logDiscoveryFailure(log, resource, obs.discovery, obs.discoveryFailed)
	}
	// Reader identity reconciliation is a bounded RDS-evidence policy, not part
	// of SQL discovery or traffic admission. Advance its persisted gate before
	// control builds the workload plan.
	r.advanceReaderMetadataGates(resource, obs.discovery, now, log)
	// Only a fresh, trusted run that actually changed topology triggers the
	// event log and an early RDS-metadata refresh (the Reader Add / Failover /
	// Blue-Green cases where fresh AZ/DBI/ARN is worth fetching sooner).
	if obs.discoveryRan && obs.discovery.Trusted && topologyChanged(obs.discovery.Instances, resource.Status.LastKnownTopology.Instances) {
		writer := domain.CountDiscoveredRole(obs.discovery.Instances, domain.RoleWriter)
		reader := domain.CountDiscoveredRole(obs.discovery.Instances, domain.RoleReader)
		logging.Info(log, logging.Event{
			Summary: "topology change detected",
			Detail:  discoveryTopologyMessage(obs.discovery.Instances, resource.Status.LastKnownTopology.Instances, writer, reader),
			Attrs: []any{
				"instances", len(obs.discovery.Instances),
				"writer", writer,
				"reader", reader,
			},
		})
		requestRDSMetadataRefresh(r.RDSMetadataRequests, resource, obs.discovery, resource.Status.LastKnownTopology.Instances, r.BlueGreenCache, log)
	}
	obs.readyCounts, err = r.observer().ReadyPodCountsForDiscovery(ctx, resource, obs.discovery.Instances)
	if err != nil {
		return obs, err
	}

	// The reconcile pump is the single prober: it evaluates health every pass,
	// self-gated by healthFor (monitor interval, topology change, or pod
	// readiness shift) so unrelated wake-ups reuse cached health. The scheduler
	// is a plain cron that only enqueues reconciles; it no longer probes.
	obs.health = observe.HealthFromStatus(resource.Status.Instances)
	obs.cachedHealth = true
	obs.health, obs.monitorRan, obs.cachedHealth, obs.monitorErr, err = r.healthFor(ctx, resource, obs.discovery, obs.discoveryRan, obs.readyCounts, now)
	if err != nil {
		logging.Error(log, logging.Event{
			Summary: "monitor errored",
			Err:     err,
		})
		return obs, err
	}
	rawHealthy := observe.CountHealthy(obs.health)
	rawUnhealthy := observe.CountUnhealthy(obs.health)
	logging.Debug(log, logging.Event{
		Summary: "monitor evaluated",
		Attrs: []any{
			"ran", obs.monitorRan,
			"cached", obs.cachedHealth,
			"reason", logging.Truncate(obs.monitorErr),
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(obs.health),
		},
	})
	if obs.monitorErr != "" {
		// Falls back to cached health and self-heals next tick; a trace, not an Error.
		logging.Debug(log, logging.Event{
			Summary: "monitor probe failed",
			Detail:  "probe failed; fell back to cached health and will self-heal next tick",
			Attrs: []any{
				"probedHealthy", rawHealthy,
				"probedUnhealthy", rawUnhealthy,
				"instances", len(obs.health),
				"reason", logging.Truncate(obs.monitorErr),
			},
		})
	} else if rawUnhealthy > 0 && !obs.monitorRan {
		logging.Debug(log, logging.Event{
			Summary: "cached unhealthy backends observed",
			Detail:  "this tick did not probe, but cached health still shows unhealthy backends",
			Attrs: []any{
				"ran", obs.monitorRan,
				"cached", obs.cachedHealth,
				"probedHealthy", rawHealthy,
				"probedUnhealthy", rawUnhealthy,
				"instances", len(obs.health),
			},
		})
	}

	// Blue/green prepared window: probe the green side (tolerant of its
	// pre-switch read-only-writer state) so the planner can see the green
	// writer open read-write and read the IP coordinate. Runs in both health
	// modes because green is not a status instance the scheduled monitor caches.
	obs.greenProbes = r.observer().ProbeGreenMembers(ctx, resource)

	// Source 0: read the fast-switchover metadata function on the blue endpoint.
	obs.switchover = r.observer().ProbeSwitchoverStatus(ctx, resource, obs.discovery, log)

	// Missing-instance debounce state only advances on a fresh trusted discovery;
	// a cached tick carries the last computed set forward unchanged.
	obs.missing = domain.CloneMissingInstances(resource.Status.MissingInstances)
	if obs.discoveryRan {
		obs.missing = control.MissingInstancesFor(resource, obs.discovery, obs.discoveryRan, now)
	}
	return obs, nil
}

// enabledDiscoveryInstances removes instances explicitly disabled by the user.
// It does not apply health or traffic policy; those belong to topology/monitor
// specific filters layered on top of this base discovery set.
func enabledDiscoveryInstances(resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) []domain.InstanceObservation {
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if resource != nil && domain.InstanceDisabled(resource.Spec.PgBouncer, instance.Name) {
			continue
		}
		out = append(out, instance)
	}
	return out
}

// topologyChanged reports whether the freshly observed instance set differs from
// the last known topology recorded in status — the trigger for topology events
// and an early RDS-metadata refresh.
func topologyChanged(instances []domain.InstanceObservation, statuses []v1alpha1.InstanceTopologyStatus) bool {
	if len(instances) != len(statuses) {
		return true
	}
	statusByName := make(map[string]v1alpha1.InstanceTopologyStatus, len(statuses))
	for _, status := range statuses {
		statusByName[status.InstanceName] = status
	}
	for _, instance := range instances {
		status, ok := statusByName[instance.Name]
		if !ok ||
			status.Endpoint != instance.Endpoint ||
			status.Port != instance.Port ||
			status.Role != instance.Role ||
			status.AvailabilityZone != instance.AvailabilityZone ||
			status.DbiResourceId != instance.DbiResourceId {
			return true
		}
	}
	return false
}

func topologyStatus(instances []domain.InstanceObservation) []v1alpha1.InstanceTopologyStatus {
	out := make([]v1alpha1.InstanceTopologyStatus, 0, len(instances))
	for _, instance := range instances {
		out = append(out, v1alpha1.InstanceTopologyStatus{
			InstanceName:     instance.Name,
			Endpoint:         instance.Endpoint,
			Port:             instance.Port,
			Role:             instance.Role,
			AvailabilityZone: instance.AvailabilityZone,
			DbiResourceId:    instance.DbiResourceId,
		})
	}
	return out
}
