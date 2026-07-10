package observe

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// ManagedDeployments lists the Deployments owned by one CR. It is observation
// only; runtime turns the returned objects into control input and apply writes
// only the deployment selected by that input.
func ManagedDeployments(ctx context.Context, reader client.Reader, owner *v1alpha1.PgBouncerAurora) (*appsv1.DeploymentList, error) {
	deployments := &appsv1.DeploymentList{}
	if err := reader.List(ctx, deployments, client.InNamespace(owner.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(owner.Name),
	}); err != nil {
		return nil, err
	}
	return deployments, nil
}
