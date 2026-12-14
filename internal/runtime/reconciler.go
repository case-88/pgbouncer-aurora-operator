package runtime

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// managerSecretIndex 는 spec.secrets.manager 로 CR 을 찾는 informer index 다. Secret 사건마다 CR 전체를 훑지 않는다.
const managerSecretIndex = "spec.secrets.manager"

// Reconciler 는 controller-runtime 진입점이다. Reconcile 은 Notify 만 한다.
type Reconciler struct{ M *Manager }

// Reconcile 은 오류를 돌려주지 않는다. 재시도는 NextTick 이 맡는다 — backoff 와 겹치면 같은 CR 을 두 경로로 깨운다.
func (r Reconciler) Reconcile(_ context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.M.Notify(observation.CRKey{Namespace: req.Namespace, Name: req.Name})
	return ctrl.Result{}, nil
}

// cachedKinds 는 informer cache 로 읽는 모든 종류다. watch 하는 일곱과, watch 없이 List 만 하는 ReplicaSet 이다.
func cachedKinds() []client.Object {
	return []client.Object{
		&v1alpha1.PgBouncerAurora{}, &appsv1.Deployment{}, &corev1.ConfigMap{}, &corev1.Service{},
		&policyv1.PodDisruptionBudget{}, &corev1.Pod{}, &corev1.Secret{}, &appsv1.ReplicaSet{},
	}
}

// SetupWithManager 는 watch 를 건다. CR 은 spec 변경만, 우리가 만든 넷은 Owns, Pod·Secret 은 map 함수로.
//
// 읽는 모든 종류의 informer 를 여기서 미리 등록한다. 등록된 informer 는 cache 가 시작할 때 함께 시작하고,
// controller-runtime 은 그 전부가 첫 동기화를 마친 뒤에 리더 선출과 무관한 Runnable 을 시작한다 — 그래서 /readyz 의
// 근거(cmd/manager 의 syncedFlag)가 실제로 "읽는 종류 전부의 동기화" 가 되고, 대기 복제본도 리더가 되기 전에 같은 cache 를
// 채워 둔다. 미리 등록하지 않으면 controller source 와 첫 List 가 리더가 된 뒤에야 informer 를 만들어, 리더 교대마다
// 그 list·sync 동안 모든 CR 의 tick 이 멈춘다. EnableWarmup 은 controller source(event handler)도 리더 전에 붙인다.
func SetupWithManager(mgr ctrl.Manager, m *Manager) error {
	c := mgr.GetClient()
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &v1alpha1.PgBouncerAurora{}, managerSecretIndex,
		func(o client.Object) []string { return []string{o.(*v1alpha1.PgBouncerAurora).Spec.Secrets.Manager} }); err != nil {
		return err
	}
	for _, o := range cachedKinds() {
		if _, err := mgr.GetCache().GetInformer(context.Background(), o, cache.BlockUntilSynced(false)); err != nil {
			return err
		}
	}
	return ctrl.NewControllerManagedBy(mgr).
		Named("pgbouncer-aurora").
		WithOptions(controller.Options{
			MaxConcurrentReconciles: m.deps.Options.Workers,
			EnableWarmup:            ptr.To(true),
		}).
		For(&v1alpha1.PgBouncerAurora{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(podToCR),
			builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
				_, ok := o.GetLabels()[apply.LabelCR]
				return ok
			}))).
		Watches(&corev1.Secret{}, handler.EnqueueRequestsFromMapFunc(secretToCRs(c)),
			builder.WithPredicates(predicate.Funcs{
				UpdateFunc: func(e event.UpdateEvent) bool {
					return e.ObjectOld.GetResourceVersion() != e.ObjectNew.GetResourceVersion()
				},
			})).
		Complete(Reconciler{M: m})
}

func podToCR(_ context.Context, o client.Object) []reconcile.Request {
	name := o.GetLabels()[apply.LabelCR]
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: o.GetNamespace(), Name: name}}}
}

// secretToCRs 는 그 Secret 을 spec.secrets.manager 로 참조하는 CR 을 찾는다. 읽기는 informer cache 다.
func secretToCRs(c client.Reader) handler.MapFunc {
	return func(ctx context.Context, o client.Object) []reconcile.Request {
		var list v1alpha1.PgBouncerAuroraList
		if err := c.List(ctx, &list, client.InNamespace(o.GetNamespace()), client.MatchingFields{managerSecretIndex: o.GetName()}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Namespace: o.GetNamespace(), Name: list.Items[i].Name}})
		}
		return out
	}
}
