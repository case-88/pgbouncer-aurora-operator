// §5.13 · internal/runtime · Reconcile 은 key 를 actor 에 전달하는 얇은 진입점이다
//
// 여기서 Snapshot·Decision·API 쓰기·timer 를 만들지 않는다(1차). CR 과 소유 자원, 역할 Pod, manager Secret 의 변화가 actor 를 깨운다.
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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Reconciler 는 controller-runtime 진입점이다.
type Reconciler struct {
	M *Manager
}

// Reconcile 은 actor 를 깨운다. 오류를 돌려주지 않으므로 controller 의 재시도 backoff 는 쓰이지 않는다. 재시도는 actor 의 NextTick 이다.
func (r *Reconciler) Reconcile(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
	r.M.Notify(observation.CRKey{Namespace: req.Namespace, Name: req.Name})
	return reconcile.Result{}, nil
}

// SetupWithManager 는 watch 를 배선한다. Pod 는 역할 label 로, Secret 은 spec.secrets.manager 참조로 CR 에 매핑한다.
func SetupWithManager(mgr ctrl.Manager, m *Manager) error {
	r := &Reconciler{M: m}
	ours := predicate.NewPredicateFuncs(func(o client.Object) bool { return o.GetLabels()[apply.LabelCR] != "" })
	podToCR := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, o client.Object) []reconcile.Request {
		name := o.GetLabels()[apply.LabelCR]
		if name == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: o.GetNamespace(), Name: name}}}
	})
	secretToCRs := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, o client.Object) []reconcile.Request {
		list := &v1alpha1.PgBouncerAuroraList{}
		if err := mgr.GetClient().List(ctx, list, client.InNamespace(o.GetNamespace())); err != nil {
			return nil
		}
		var out []reconcile.Request
		for i := range list.Items {
			if list.Items[i].Spec.Secrets.Manager == o.GetName() {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named("pgbounceraurora").
		For(&v1alpha1.PgBouncerAurora{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&corev1.Pod{}, podToCR, builder.WithPredicates(ours)).
		Watches(&corev1.Secret{}, secretToCRs, builder.WithPredicates(predicate.Funcs{
			// Secret 은 내용이 바뀔 때만(교체 감지). 생성·삭제도 자격 유무가 바뀌므로 깨운다.
			CreateFunc: func(event.CreateEvent) bool { return true },
			DeleteFunc: func(event.DeleteEvent) bool { return true },
			UpdateFunc: func(e event.UpdateEvent) bool {
				return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion()
			},
		})).
		WithOptions(controller.Options{MaxConcurrentReconciles: m.deps.Options.Workers}).
		Complete(r)
}
