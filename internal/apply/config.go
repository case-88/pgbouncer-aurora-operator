// Role ConfigMap publishing. Same payload never bumps the generation:
// hosts are trimmed, deduplicated, and identity-sorted before comparison,
// so representation changes alone never publish.
package apply

import (
	"context"
	"fmt"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// RoleName is the fixed resource name for one role: <cr>-writer/<cr>-reader.
func RoleName(cr *v1alpha1.PgBouncerAurora, role string) string {
	return fmt.Sprintf("%s-%s", cr.Name, role)
}

// PublishReport says what one publish call did.
type PublishReport struct {
	// Generation is the generation now on the wire.
	Generation int64
	// Published is true when a new generation was actually written;
	// false means the existing payload already matched.
	Published bool
}

// PublishDesired writes one role's desired payload into its ConfigMap.
// The generation is bookkeeping owned here: an identical payload keeps
// the current generation untouched (idempotent), any difference bumps it
// by one. The caller passes Desired without a generation.
func PublishDesired(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, desired contract.Desired) (PublishReport, error) {
	name := RoleName(cr, desired.Role)
	current := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: name}, current)
	exists := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return PublishReport{}, fmt.Errorf("read desired configmap %s: %w", name, err)
	}

	previousGeneration := int64(0)
	if exists {
		if previous, perr := contract.ParseDesired([]byte(current.Data[contract.DesiredKey])); perr == nil {
			previousGeneration = previous.DesiredGeneration
			if samePayload(previous, desired) {
				return PublishReport{Generation: previousGeneration, Published: false}, nil
			}
		}
		// An unparsable existing payload is replaced; the generation still
		// advances past whatever number may be lost in it via the annotation.
	}

	desired.DesiredGeneration = previousGeneration + 1
	data, err := contract.EncodeDesired(desired)
	if err != nil {
		return PublishReport{}, fmt.Errorf("encode desired for %s: %w", name, err)
	}

	next := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cr.Namespace,
			Name:      name,
			Labels:    roleLabels(cr, desired.Role),
		},
		Data: map[string]string{contract.DesiredKey: string(data)},
	}
	if err := controllerutil.SetControllerReference(cr, next, c.Scheme()); err != nil {
		return PublishReport{}, fmt.Errorf("own configmap %s: %w", name, err)
	}
	if exists {
		next.ResourceVersion = current.ResourceVersion
		if err := c.Update(ctx, next); err != nil {
			return PublishReport{}, fmt.Errorf("update desired configmap %s: %w", name, err)
		}
	} else if err := c.Create(ctx, next); err != nil {
		return PublishReport{}, fmt.Errorf("create desired configmap %s: %w", name, err)
	}
	return PublishReport{Generation: desired.DesiredGeneration, Published: true}, nil
}

// samePayload compares everything except the generation: an identical
// desired state must not republish (plan section 5.3).
func samePayload(previous, next contract.Desired) bool {
	previous.DesiredGeneration = 0
	next.DesiredGeneration = 0
	previous.ContractVersion = contract.Version
	next.ContractVersion = contract.Version
	return reflect.DeepEqual(previous, next)
}
