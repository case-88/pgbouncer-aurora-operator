// Status writing: copy the Decision's projection onto a fresh read of the
// CR and write it. No computation happens here.
package apply

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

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
	next := fresh.Status
	next.Topology.Health = projected.Topology.Health
	next.Topology.Streaks = projected.Topology.Streaks
	next.Failover = projected.Failover
	next.BlueGreen = projected.BlueGreen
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
	// Stamp the generation this pass published; on a no-publish pass keep
	// the last-known-good generation already on status.
	projected.Desired.Writer.Generation = stampGeneration(writer, fresh.Status.Desired.Writer.Generation)
	projected.Desired.Reader.Generation = stampGeneration(reader, fresh.Status.Desired.Reader.Generation)
	if equality.Semantic.DeepEqual(fresh.Status, projected) {
		return nil
	}
	fresh.Status = projected
	if err := c.Status().Update(ctx, fresh); err != nil {
		return fmt.Errorf("write status: %w", err)
	}
	return nil
}

// stampGeneration reports the generation to record: the one this pass
// published, or the last-known-good when nothing published.
func stampGeneration(report PublishReport, lastKnownGood int64) int64 {
	if report.Generation > 0 {
		return report.Generation
	}
	return lastKnownGood
}
