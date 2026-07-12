// The apply entrypoint and its fixed durable order (plan 5.3, invariant 8):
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

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// Apply runs the Decision's ordered steps and returns any plumbing error.
func Apply(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, decision control.Decision) error {
	// 1. Checkpoint the durable window facts before any side effect. If the
	//    process dies after this and before the publish, the next pass sees
	//    the open window and re-issues the payload it owes (never a reload
	//    where a hold was owed). Deduped, so steady passes write nothing.
	if err := WriteCheckpoint(ctx, c, cr, decision.Status); err != nil {
		return err
	}

	// 2. Converge the fixed workloads (their shape depends only on the spec).
	if decision.ManageWorkloads {
		if err := EnsureWorkloads(ctx, c, cr); err != nil {
			return err
		}
	}

	// 3. Publish the role payloads.
	var writerReport, readerReport PublishReport
	var err error
	if decision.Writer.Publish {
		if writerReport, err = PublishDesired(ctx, c, cr, decision.Writer.Desired); err != nil {
			return err
		}
	}
	if decision.Reader.Publish {
		if readerReport, err = PublishDesired(ctx, c, cr, decision.Reader.Desired); err != nil {
			return err
		}
	}

	// 4. Write the full projection with the published generations stamped.
	return WriteStatus(ctx, c, cr, decision.Status, writerReport, readerReport)
}
