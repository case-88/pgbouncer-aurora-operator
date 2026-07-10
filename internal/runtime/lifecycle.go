package runtime

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func (r *PgBouncerAuroraReconciler) cleanupRemovedInstanceResources(
	ctx context.Context,
	resource *v1alpha1.PgBouncerAurora,
	discovery domain.DiscoveryResult,
	plan control.Output,
	discoveryRan bool,
	missingInstances []v1alpha1.MissingInstanceStatus,
	now metav1.Time,
) ([]v1alpha1.MissingInstanceStatus, error) {
	_ = discoveryRan
	// Never delete anything off untrusted topology; a discovery blip must not be
	// read as an instance removal.
	if !discovery.Trusted {
		return missingInstances, nil
	}
	lifecycle := control.InstanceLifecycleStateFor(resource, plan, missingInstances, now)
	current := domain.DiscoveredInstanceSet(discovery.Instances)
	remaining := make([]v1alpha1.MissingInstanceStatus, 0, len(missingInstances))
	for _, missing := range missingInstances {
		// Keep tracking anything that reappeared or whose retention has not expired;
		// only actually-due removals fall through to resource deletion.
		if current[missing.InstanceName] || !lifecycle.DeletionDue[missing.InstanceName] {
			remaining = append(remaining, missing)
			continue
		}
		if err := r.deleteInstanceResources(ctx, resource, missing.InstanceName); err != nil {
			return nil, err
		}
		logging.Info(ctrl.LoggerFrom(ctx), logging.Event{
			Summary: "instance resources deleted",
			Detail:  "Retention expired for an instance that vanished from the topology, so deleted its ConfigMap/Deployment/Service",
			Attrs:   []any{"instance", missing.InstanceName},
		})
	}
	return remaining, nil
}

func (r *PgBouncerAuroraReconciler) deleteInstanceResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instanceName string) error {
	name := render.InstanceResourceName(resource.Name, instanceName)
	objects := []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
	}
	for _, object := range objects {
		if err := r.Delete(ctx, object); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *PgBouncerAuroraReconciler) cleanupRetiredReaderResources(ctx context.Context, resource *v1alpha1.PgBouncerAurora, plan control.RetiredReaderPlan) error {
	if !plan.CleanupDue() {
		return nil
	}
	if err := r.deleteInstanceResources(ctx, resource, plan.CleanupInstance); err != nil {
		return err
	}
	logging.Info(ctrl.LoggerFrom(ctx), logging.Event{
		Summary: "retired reader resources deleted",
		Detail:  "The retired reader's retention period expired, so deleted its ConfigMap/Deployment/Service",
		Attrs:   []any{"instance", plan.CleanupInstance},
	})
	return nil
}
