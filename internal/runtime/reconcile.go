// The reconcile pump: load -> observe -> decide -> apply -> requeue.
// The body stays a call sequence — no scenario conditionals, no host
// comparison, no state transitions, no retry policy.
package runtime

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Reconciler is the pump. It owns call order and nothing else.
type Reconciler struct {
	client.Client
	Observer observe.Observer
}

// Reconcile runs one pass: observe -> decide -> apply. Judgment lives in
// control.Decide alone (invariant 10); observation failures are facts
// inside the snapshot (invariant 9), so the pass always reaches Decide.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cr := &v1alpha1.PgBouncerAurora{}
	if err := r.Get(ctx, req.NamespacedName, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	snapshot, err := r.Observer.Observe(ctx, cr)
	if err != nil {
		return ctrl.Result{}, err
	}

	decision := control.Decide(snapshot)

	if decision.ManageWorkloads {
		if err := apply.EnsureWorkloads(ctx, r.Client, cr); err != nil {
			return ctrl.Result{}, err
		}
	}
	var writerReport, readerReport apply.PublishReport
	if decision.Writer.Publish {
		if writerReport, err = apply.PublishDesired(ctx, r.Client, cr, decision.Writer.Desired); err != nil {
			return ctrl.Result{}, err
		}
	}
	if decision.Reader.Publish {
		if readerReport, err = apply.PublishDesired(ctx, r.Client, cr, decision.Reader.Desired); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := apply.WriteStatus(ctx, r.Client, cr, decision.Status, writerReport, readerReport); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: decision.RequeueAfter}, nil
}
