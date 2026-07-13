// The reconcile pump: load -> observe -> decide -> apply -> requeue.
// The body stays a call sequence — no scenario conditionals, no host
// comparison, no state transitions, no retry policy.
//
// Boundary rule: this file never grows with scenario logic.
// When a pass needs something new, it becomes a Decision field that apply
// executes — never a new branch here. If a diff adds an if-statement to
// Reconcile that mentions a scenario, host, phase, or ack, it is wrong.
package runtime

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Reconciler is the pump. It owns call order and nothing else. Workers
// and WatchNames are registration wiring consumed by SetupWithManager
// (manager.go), not by the reconcile pass.
type Reconciler struct {
	client.Client
	Observer observe.Observer
	// Workers is the per-CR reconcile concurrency (--workers,
	// MaxConcurrentReconciles); zero or less means the default of 4.
	Workers int
	// WatchNames, when non-empty, restricts the controller to these CR
	// names (--watch-names).
	WatchNames []string
	// Scheduler, when set, is registered by SetupWithManager: its tick
	// source feeds the controller and its Runnable runs under the leader.
	Scheduler *Scheduler
}

// Reconcile runs one pass: observe -> decide -> apply. Judgment lives in
// control.Decide alone; observation failures are facts inside the snapshot,
// so the pass always reaches Decide.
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

	// The one judgment call, then the one execution call. apply.Apply runs
	// the Decision's ordered, durable steps; nothing here looks at the
	// snapshot or assembles scenario order.
	decision := control.Decide(snapshot)
	if r.Scheduler != nil && decision.Monitor.Next {
		// A generic control output arms the next RequeueAfter pass with a
		// monitor fact. This pump does not know which scenario asked for it.
		r.Scheduler.ArmMonitor(req.NamespacedName, decision.Monitor.Targets)
	}
	if err := apply.Apply(ctx, r.Client, cr, decision); err != nil {
		return ctrl.Result{}, err
	}
	logging.Emit(log.FromContext(ctx), decision.Events)
	return ctrl.Result{RequeueAfter: decision.RequeueAfter}, nil
}
