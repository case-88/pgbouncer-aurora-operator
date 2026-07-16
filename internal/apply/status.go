// Status writing: copy the Decision's projection onto a fresh read of the
// CR and write it. No computation happens here.
package apply

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// RDSCacheWrite is the narrow status.rds write result. Callers use the exact
// before/after values for the one RDS observation log line; no decision or
// full-status projection owns this cache.
type RDSCacheWrite struct {
	Prior   v1alpha1.RDSCacheStatus
	Next    v1alpha1.RDSCacheStatus
	Changed bool
}

// WriteRDSCache is the sole status.rds writer. Only a live successful RDS
// observation can advance the cache; cache-synthesized values, ticket denials,
// and failed calls are facts for control but never status mutations here.
//
// The fresh read and merge patch are intentional: this cache producer may run
// beside a reconcile's full status update, so it must touch only status.rds.
func WriteRDSCache(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, observation observe.RDSObservation) (RDSCacheWrite, error) {
	if observation.Outcome != observe.RDSOutcomeSuccess || observation.FromCache {
		return RDSCacheWrite{Prior: cr.Status.RDS, Next: cr.Status.RDS}, nil
	}

	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return RDSCacheWrite{}, fmt.Errorf("read cr for rds cache: %w", err)
	}
	if err := ensureSameResource(cr, fresh); err != nil {
		return RDSCacheWrite{}, err
	}
	prior := fresh.Status.RDS
	next := observe.CacheFromObservation(prior, observation, time.Now())
	result := RDSCacheWrite{Prior: prior, Next: next}
	if equality.Semantic.DeepEqual(prior, next) {
		return result, nil
	}

	base := fresh.DeepCopy()
	fresh.Status.RDS = next
	if err := c.Status().Patch(ctx, fresh, client.MergeFrom(base)); err != nil {
		return RDSCacheWrite{}, fmt.Errorf("write rds cache: %w", err)
	}
	result.Changed = true
	return result, nil
}

// WriteDiscoveryCache persists only a successful live SQL topology result.
// Cached, skipped, and failed observations must never refresh this checkpoint
// or turn a partial pass into a new SQL truth.
func WriteDiscoveryCache(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, observation observe.DiscoveryObservation) (bool, error) {
	if observation.Source != observe.DiscoverySourceLive || observation.Err != "" || observation.Writer == "" {
		return false, nil
	}
	if observation.ObservedAt.IsZero() {
		return false, fmt.Errorf("live discovery has no observation timestamp")
	}
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return false, fmt.Errorf("read cr for discovery cache: %w", err)
	}
	if err := ensureSameResource(cr, fresh); err != nil {
		return false, err
	}
	observedAt := metav1.NewTime(observation.ObservedAt)
	next := v1alpha1.DiscoveryStatus{
		Writer:     observation.Writer,
		Readers:    append([]string(nil), observation.Readers...),
		Endpoints:  copyStringMap(observation.Endpoints),
		Port:       observation.Port,
		ObservedAt: &observedAt,
	}
	if equality.Semantic.DeepEqual(fresh.Status.Topology.LastDiscovery, next) {
		return false, nil
	}
	base := fresh.DeepCopy()
	fresh.Status.Topology.LastDiscovery = next
	if err := c.Status().Patch(ctx, fresh, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("write discovery cache: %w", err)
	}
	return true, nil
}

// WriteBlueGreenTargetDiscoveryCache persists only a successful live target
// SQL topology for the currently active Blue/Green deployment. It never lets
// cached, failed, or another deployment's observation create a new truth.
func WriteBlueGreenTargetDiscoveryCache(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, observation observe.DiscoveryObservation) (bool, error) {
	if observation.Source != observe.DiscoverySourceLive || observation.Err != "" || observation.Writer == "" || observation.DeploymentIdentifier == "" {
		return false, nil
	}
	if observation.ObservedAt.IsZero() {
		return false, fmt.Errorf("live target discovery has no observation timestamp")
	}
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return false, fmt.Errorf("read cr for target discovery cache: %w", err)
	}
	if err := ensureSameResource(cr, fresh); err != nil {
		return false, err
	}
	if fresh.Status.BlueGreen.DeploymentIdentifier == "" || fresh.Status.BlueGreen.DeploymentIdentifier != observation.DeploymentIdentifier {
		return false, nil
	}
	observedAt := metav1.NewTime(observation.ObservedAt)
	next := &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: observation.DeploymentIdentifier,
		Writer:               observation.Writer,
		Readers:              append([]string(nil), observation.Readers...),
		Endpoints:            copyStringMap(observation.Endpoints),
		Port:                 observation.Port,
		ObservedAt:           &observedAt,
	}
	if equality.Semantic.DeepEqual(fresh.Status.BlueGreen.TargetDiscovery, next) {
		return false, nil
	}
	base := fresh.DeepCopy()
	fresh.Status.BlueGreen.TargetDiscovery = next
	if err := c.Status().Patch(ctx, fresh, client.MergeFrom(base)); err != nil {
		return false, fmt.Errorf("write target discovery cache: %w", err)
	}
	return true, nil
}

// WriteCheckpoint durably records the window facts — topology health/streaks
// and the failover and blue/green coordinate records — before apply touches
// any ConfigMap. Only these fields are written: the
// generation-dependent parts are not known until the publishes run. A
// crash after this and before the publish leaves the next pass able to
// re-derive the open window; a crash after the publish and before the
// final status write is harmless because the window is already on disk.
// Deduped against the live status, so steady passes write nothing.
func WriteCheckpoint(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, projected v1alpha1.PgBouncerAuroraStatus) error {
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return fmt.Errorf("read cr for checkpoint: %w", err)
	}
	if err := ensureSameResource(cr, fresh); err != nil {
		return err
	}
	next := fresh.Status
	next.Topology.Health = projected.Topology.Health
	next.Topology.Streaks = projected.Topology.Streaks
	// Display phases describe successfully applied state. Preserve them in the
	// pre-apply checkpoint while copying the durable command/window facts.
	failoverPhase := next.Failover.Phase
	next.Failover = projected.Failover
	next.Failover.Phase = failoverPhase
	sameBlueGreenDeployment := next.BlueGreen.DeploymentIdentifier == projected.BlueGreen.DeploymentIdentifier
	blueGreenPhase := projected.BlueGreen.Phase
	var targetDiscovery *v1alpha1.BlueGreenTargetDiscoveryStatus
	if sameBlueGreenDeployment {
		blueGreenPhase = next.BlueGreen.Phase
		if next.BlueGreen.TargetDiscovery != nil &&
			next.BlueGreen.TargetDiscovery.DeploymentIdentifier == projected.BlueGreen.DeploymentIdentifier {
			targetDiscovery = next.BlueGreen.TargetDiscovery
		}
	}
	next.BlueGreen = projected.BlueGreen
	next.BlueGreen.Phase = blueGreenPhase
	next.BlueGreen.TargetDiscovery = targetDiscovery
	// AgentUpgrade is another durable command record: persist its target and
	// current Smart stage before changing a Deployment, so a restart resumes
	// only the campaign a startup/cron trigger already authorized.
	next.AgentUpgrade = projected.AgentUpgrade
	if equality.Semantic.DeepEqual(fresh.Status, next) {
		return nil
	}
	fresh.Status = next
	if err := c.Status().Update(ctx, fresh); err != nil {
		return fmt.Errorf("write checkpoint: %w", err)
	}
	return nil
}

// WriteStatus copies the projected status onto a fresh read of the CR and
// stamps the published generations reported by this pass's publishes —
// generations are apply's bookkeeping facts, everything else is the
// projection as decided. An unchanged projection writes nothing: fast
// ticks (100ms inside a window) must not turn into an API-server write
// storm when every pass re-derives the same status.
func WriteStatus(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, projected v1alpha1.PgBouncerAuroraStatus, writer, reader PublishReport) error {
	fresh := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, fresh); err != nil {
		return fmt.Errorf("read cr for status: %w", err)
	}
	if err := ensureSameResource(cr, fresh); err != nil {
		return err
	}
	// Stamp the generation this pass published; on a no-publish pass keep
	// the last-known-good generation already on status.
	projected.Desired.Writer.Generation = stampGeneration(writer, fresh.Status.Desired.Writer.Generation)
	projected.Desired.Reader.Generation = stampGeneration(reader, fresh.Status.Desired.Reader.Generation)
	// status.rds belongs to WriteRDSCache, including the periodic worker's
	// concurrent narrow patch. A full projection is never allowed to carry an
	// older cache read into an Update and erase that fact.
	projected.RDS = fresh.Status.RDS
	// lastDiscovery belongs to the narrow SQL cache writer. Preserve the latest
	// checkpoint across the full projection for the same reason as status.rds.
	projected.Topology.LastDiscovery = fresh.Status.Topology.LastDiscovery
	// targetDiscovery belongs to its narrow target SQL cache writer and is
	// preserved across the full control projection.
	if fresh.Status.BlueGreen.DeploymentIdentifier == projected.BlueGreen.DeploymentIdentifier &&
		fresh.Status.BlueGreen.TargetDiscovery != nil &&
		fresh.Status.BlueGreen.TargetDiscovery.DeploymentIdentifier == projected.BlueGreen.DeploymentIdentifier {
		projected.BlueGreen.TargetDiscovery = fresh.Status.BlueGreen.TargetDiscovery
	}
	// status.operatorClaim belongs to the runtime ownership subsystem. It is
	// observation-only and never part of control's projection, so preserve the
	// live acquire/takeover record across every full status write.
	projected.OperatorClaim = fresh.Status.OperatorClaim
	if equality.Semantic.DeepEqual(fresh.Status, projected) {
		return nil
	}
	fresh.Status = projected
	if err := c.Status().Update(ctx, fresh); err != nil {
		return fmt.Errorf("write status: %w", err)
	}
	return nil
}

// ensureSameResource fences a decision to the exact CR incarnation it
// observed. A delete-and-recreate with the same namespace/name must not receive
// the old object's status or child mutations.
func ensureSameResource(observed, fresh *v1alpha1.PgBouncerAurora) error {
	if observed.UID == fresh.UID {
		return nil
	}
	return fmt.Errorf("pgbounceraurora replaced during reconcile: observed uid %q, current uid %q", observed.UID, fresh.UID)
}

// stampGeneration reports the generation to record: the one this pass
// published, or the last-known-good when nothing published.
func stampGeneration(report PublishReport, lastKnownGood int64) int64 {
	if report.Generation > 0 {
		return report.Generation
	}
	return lastKnownGood
}
