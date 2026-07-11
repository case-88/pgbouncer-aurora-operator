package runtime

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

func TestCleanupRetiredReaderResourcesDeletesSelectedInstance(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	objects := staleInstanceObjects(resource, "db-writer")
	client := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: testScheme(t)}

	err := reconciler.cleanupRetiredReaderResources(ctx, resource, control.RetiredReaderPlan{
		CleanupDeployment: "sample-reader-db-writer",
		CleanupInstance:   "db-writer",
	})
	if err != nil {
		t.Fatalf("cleanup retired reader: %v", err)
	}

	name := types.NamespacedName{Name: "sample-reader-db-writer", Namespace: resource.Namespace}
	assertNotFound[*corev1.ConfigMap](t, ctx, client, name.Name)
	assertNotFound[*appsv1.Deployment](t, ctx, client, name.Name)
	assertNotFound[*corev1.Service](t, ctx, client, name.Name)
}

func TestShouldApplyPlanForRetiredReaderLifecycle(t *testing.T) {
	resource := sampleResource()
	now := metav1.Now()
	resource.Generation = 1
	resource.Status.ObservedGeneration = 1
	resource.Status.LastAppliedTime = &now
	reconciler := &PgBouncerAuroraReconciler{
		Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build(),
	}

	apply, reason, _, err := reconciler.shouldApplyPlan(
		context.Background(), resource, control.Output{}, control.ReaderLifecycleVerdict{}, control.AgentUpgradePlan{}, nil, false, false, now,
		control.RetiredReaderPlan{NewRetirements: true},
	)
	if err != nil {
		t.Fatalf("should apply: %v", err)
	}
	if !apply || reason != applyReasonRetiredReaderDetected {
		t.Fatalf("retired reader lifecycle must trigger apply: apply=%v reason=%q", apply, reason)
	}
}
