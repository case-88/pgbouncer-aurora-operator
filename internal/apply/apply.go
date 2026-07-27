// The apply entrypoint and its fixed durable order:
//
//  1. checkpoint — the durable window facts (topology streaks, failover
//     and blue/green coordinate records) hit the CR status BEFORE any side
//     effect, so a crash mid-apply always leaves the next pass able to
//     re-derive the open window and the payload it owes;
//  2. workloads — converge the two fixed Deployments and Services;
//  3. publish — the role ConfigMaps;
//  4. status — the full projection, with the published generations stamped.
//
// Apply executes the Decision as given: it never re-picks hosts, never
// changes apply modes, and knows nothing about which scenario produced
// the Decision.
package apply

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// ApplyResult separates the durable observation checkpoint from later side effects.
type ApplyResult struct {
	CheckpointSaved bool
}

// Apply runs the Decision's ordered steps and reports whether the observation token is checkpoint-safe.
func Apply(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, decision control.Decision) (result ApplyResult, err error) {
	if decision.Workloads.EnsureBase || decision.Writer.Publish || decision.Reader.Publish {
		if _, err := validatePgBouncerConfig(cr); err != nil {
			return result, err
		}
	}
	// 1. Checkpoint the durable phase and window facts before any side effect. If the
	//    process dies after this and before the publish, the next pass sees
	//    the open window and re-issues the payload it owes (never a reload
	//    where a hold was owed). Deduped, so steady passes write nothing.
	if err := SaveControlCheckpoint(ctx, c, cr, decision.Checkpoint); err != nil {
		return result, err
	}
	result.CheckpointSaved = true
	logging.Emit(log.FromContext(ctx), decision.CheckpointEvents)

	// 2. Converge the fixed workload shape, then apply any independently
	// authorized agent image patches. Base convergence never owns an existing
	// Deployment's agent images.
	if decision.Workloads.EnsureBase {
		if err := EnsureBaseWorkloads(ctx, c, cr, decision.Workloads); err != nil {
			return result, err
		}
	}
	if decision.Workloads.Writer.SetAgentImages || decision.Workloads.Reader.SetAgentImages {
		if err := PatchAgentImages(ctx, c, cr, decision.Workloads); err != nil {
			return result, err
		}
	}

	// 3. Publish the role payloads.
	var writerReport, readerReport PublishReport
	if decision.Writer.Publish {
		if writerReport, err = PublishDesired(ctx, c, cr, decision.Writer.Desired, decision.Now); err != nil {
			return result, err
		}
		emitRoutingPublish(ctx, decision.Writer.Desired, writerReport)
	}
	if decision.Reader.Publish {
		if readerReport, err = PublishDesired(ctx, c, cr, decision.Reader.Desired, decision.Now); err != nil {
			return result, err
		}
		emitRoutingPublish(ctx, decision.Reader.Desired, readerReport)
	}

	// 4. Reclaim stuck Pods: delete the agents that did not converge within
	//    T2 (their replacements boot from init on the current generation).
	if err := ReclaimPods(ctx, c, cr, decision.ReclaimPods); err != nil {
		return result, err
	}

	// 5. Write the full projection with the published generations stamped.
	if err := SaveAppliedStatus(ctx, c, cr, decision.Report, writerReport, readerReport); err != nil {
		return result, err
	}
	logging.Emit(log.FromContext(ctx), decision.Events)
	return result, nil
}

func emitRoutingPublish(ctx context.Context, desired contract.Desired, report PublishReport) {
	if !report.Published {
		return
	}
	logging.Emit(log.FromContext(ctx), []logging.Event{{
		Source:  logging.SourceApplyRouting,
		Summary: "desired routing published",
		Detail:  "desired ConfigMap updated",
		Attrs: []any{
			"role", desired.Role,
			"generation", report.Generation,
			"mode", desired.ApplyMode,
			"backendHosts", strings.Join(desired.BackendHosts, ","),
		},
	}})
}

// ReclaimPods deletes the target Pods (T2 reclaim), each guarded by a UID
// precondition so a Pod already replaced by a same-name Pod is never
// mistakenly deleted. An already-gone Pod (NotFound)
// or a UID that no longer matches (Conflict) is the safe outcome, not an
// error; the reconcile continues.
func ReclaimPods(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, targets []control.ReclaimTarget) error {
	for _, target := range targets {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: target.Name}}
		var opts []client.DeleteOption
		if target.UID != "" {
			uid := types.UID(target.UID)
			opts = append(opts, client.Preconditions{UID: &uid})
		}
		if err := c.Delete(ctx, pod, opts...); err != nil &&
			!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("reclaim pod %s: %w", target.Name, err)
		}
	}
	return nil
}
