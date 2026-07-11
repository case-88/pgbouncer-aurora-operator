package apply

import (
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func TestCopyDesiredPreservesDeploymentRevision(t *testing.T) {
	existing := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{
			render.AnnotationDeploymentRevision: "7",
			"old":                               "removed",
		},
	}}
	desired := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{"desired": "kept"},
	}}

	CopyDesired(existing, desired)

	if got := existing.Annotations[render.AnnotationDeploymentRevision]; got != "7" {
		t.Fatalf("deployment revision = %q, want 7", got)
	}
	if got := existing.Annotations["desired"]; got != "kept" {
		t.Fatalf("desired annotation = %q, want kept", got)
	}
	if _, ok := existing.Annotations["old"]; ok {
		t.Fatalf("stale operator annotation should be removed: %#v", existing.Annotations)
	}
}
