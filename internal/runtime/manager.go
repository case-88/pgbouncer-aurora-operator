// The home of registration growth: the controller watch chain and every
// runnable (web server, scheduler) via mgr.Add. main.go stays a thin wiring
// file. This file registers only: no judgment, scenario logic, or observation
// lives here.
package runtime

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/web"
)

// SetupWithManager registers the reconciler, its watches, and the
// scheduler runnable. A new owned type or runnable is one line here,
// never a line in main.go.
func (r *Reconciler) SetupWithManager(manager ctrl.Manager) error {
	workers := r.Workers
	if workers <= 0 {
		workers = 4
	}
	b := ctrl.NewControllerManagedBy(manager).
		// --watch-names: the For predicate trims CR events early, but the
		// real boundary is scopedReconciler below — Owns events (an
		// excluded CR's pre-existing workloads replayed on cache sync) and
		// RequeueAfter re-enqueues bypass watch predicates entirely, so
		// only a request-name gate holds the line.
		For(&v1alpha1.PgBouncerAurora{}, builder.WithPredicates(watchNamesPredicate(r.WatchNames))).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&corev1.ConfigMap{}).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers})
	// The status page is a read-only cache view, so every manager Pod serves
	// it. Its runnable owns the one CR-list refresh; registration belongs here
	// with the other manager plumbing, never in the reconcile pump.
	statusPage := web.NewServer(web.Options{
		Reader:     manager.GetClient(),
		WatchNames: r.WatchNames,
	})
	if err := manager.Add(statusPage); err != nil {
		return err
	}
	for path, handler := range statusPage.ExtraHandlers() {
		if err := manager.AddMetricsServerExtraHandler(path, handler); err != nil {
			return err
		}
	}
	if r.Scheduler != nil {
		// The central tick feeds the same workqueue as the watches; the
		// scheduler loops run leader-only via mgr.Add.
		b = b.WatchesRawSource(r.Scheduler.Source())
		if err := manager.Add(r.Scheduler); err != nil {
			return err
		}
	}
	return b.Complete(scopedReconciler(r.WatchNames, r))
}

// scopedReconciler drops any request whose CR name is outside
// --watch-names. The judgment-free boundary check lives here in
// registration, keeping Reconcile itself branch-free.
func scopedReconciler(names []string, inner reconcile.Reconciler) reconcile.Reconciler {
	if len(names) == 0 {
		return inner
	}
	allowed := allowedNames(names)
	return reconcile.Func(func(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
		if !allowed[req.Name] {
			return ctrl.Result{}, nil
		}
		return inner.Reconcile(ctx, req)
	})
}

// watchNamesPredicate admits every CR when names is empty, else only the
// named ones (--watch-names).
func watchNamesPredicate(names []string) predicate.Predicate {
	if len(names) == 0 {
		return predicate.NewPredicateFuncs(func(client.Object) bool { return true })
	}
	allowed := allowedNames(names)
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return allowed[obj.GetName()]
	})
}

func allowedNames(names []string) map[string]bool {
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	return allowed
}
