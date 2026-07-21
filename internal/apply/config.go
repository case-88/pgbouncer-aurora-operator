// Role ConfigMap publishing. Same payload never bumps the generation:
// hosts are trimmed, deduplicated, and identity-sorted before comparison,
// so representation changes alone never publish.
package apply

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// GenerationAnnotation carries the published generation independently of
// the payload JSON, so generation recovery survives an unparsable payload.
const GenerationAnnotation = "pgbouncer-aurora.io/generation"

// RoleName is the fixed resource name for one role: <cr>-writer/<cr>-reader.
func RoleName(cr *v1alpha1.PgBouncerAurora, role string) string {
	return fmt.Sprintf("%s-%s", cr.Name, role)
}

// PublishReport says what one publish call did.
type PublishReport struct {
	// Generation is the generation now on the wire.
	Generation int64
	// Published is true when a new generation was actually written;
	// false means the existing payload already matched — including a
	// steady target that merely restates a spent one-shot command.
	Published bool
}

// PublishDesired writes one role's desired payload into its ConfigMap.
// The generation is bookkeeping owned here: an identical payload keeps
// the current generation untouched (idempotent), any difference bumps it
// by one. The caller passes Desired without a generation.
func PublishDesired(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, desired contract.Desired, now time.Time) (PublishReport, error) {
	// Control describes the target state and never authors this legacy
	// reload-skip hint; nothing produces it anymore.
	desired.SkipReloadAfterGeneration = 0
	name := RoleName(cr, desired.Role)
	current := &corev1.ConfigMap{}
	err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: name}, current)
	exists := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return PublishReport{}, fmt.Errorf("read desired configmap %s: %w", name, err)
	}

	// The generation must be monotonic even if the payload cannot be parsed
	// (a corrupt ConfigMap or a contract-version bump) — a generation that
	// goes backward looks stale to an agent that already applied a higher
	// one. It is recovered from a parse-independent annotation, and the max
	// of the annotation and any parsable payload generation is the floor.
	previousGeneration := generationFromAnnotation(current)
	ownerChanged := false
	if exists {
		ownerChanged, err = reconcileControllerReference(cr, c.Scheme(), current)
		if err != nil {
			return PublishReport{}, fmt.Errorf("own desired configmap %s: %w", name, err)
		}
		if previous, perr := contract.ParseDesired([]byte(current.Data[contract.DesiredKey])); perr == nil {
			if previous.DesiredGeneration > previousGeneration {
				previousGeneration = previous.DesiredGeneration
			}
			// A spent one-shot stays on the wire as the record of the executed
			// command. Control's steady target that merely restates it in
			// reload form is not a new desired state: replay is already
			// impossible (the init marker seeds the applied generation), so
			// erasing the command would spend a generation on bookkeeping.
			settled := previous.DesiredGeneration == previousGeneration && isOneShotNormalization(previous, desired)
			if settled || samePayload(previous, desired) {
				// Backfill the generation annotation and repair a controller
				// reference in one metadata-only update. Neither action changes
				// the payload or its generation.
				annotationChanged := generationFromAnnotation(current) != previousGeneration
				if annotationChanged {
					if current.Annotations == nil {
						current.Annotations = map[string]string{}
					}
					current.Annotations[GenerationAnnotation] = strconv.FormatInt(previousGeneration, 10)
				}
				if ownerChanged || annotationChanged {
					if err := c.Update(ctx, current); err != nil {
						return PublishReport{}, fmt.Errorf("repair desired configmap %s metadata: %w", name, err)
					}
				}
				return PublishReport{Generation: previousGeneration, Published: false}, nil
			}
		}
	}

	desired.DesiredGeneration = previousGeneration + 1
	data, err := contract.EncodeDesired(desired)
	if err != nil {
		return PublishReport{}, fmt.Errorf("encode desired for %s: %w", name, err)
	}

	annotations := map[string]string{GenerationAnnotation: strconv.FormatInt(desired.DesiredGeneration, 10)}
	// Stamp the publish time only on the real bump (here), never on the
	// same-payload early return above — so republishing an unchanged payload
	// does not reset the T2 clock. A zero time (no reconcile clock) is omitted
	// so reclaim falls back to Pod age.
	if !now.IsZero() {
		annotations[contract.GenerationPublishedAtAnnotation] = now.UTC().Format(time.RFC3339Nano)
	}
	next := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   cr.Namespace,
			Name:        name,
			Labels:      roleLabels(cr, desired.Role),
			Annotations: annotations,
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
// desired state must not republish.
func samePayload(previous, next contract.Desired) bool {
	previous.DesiredGeneration = 0
	next.DesiredGeneration = 0
	// The predecessor proof describes how to execute this generation, not a
	// lasting desired-state difference. Ignoring it prevents an N+2 publish
	// whose only purpose would be to erase the one-use hint.
	previous.SkipReloadAfterGeneration = 0
	next.SkipReloadAfterGeneration = 0
	// A zero version means the current dialect at the public Desired boundary.
	// Normalize only that shorthand; an explicit 1 -> 2 transition is a wire
	// semantic change and must publish a new generation.
	if previous.ContractVersion == 0 {
		previous.ContractVersion = contract.Version
	}
	if next.ContractVersion == 0 {
		next.ContractVersion = contract.Version
	}
	return reflect.DeepEqual(previous, next)
}

// isOneShotNormalization recognizes only a semantically identical
// switch/resume -> reload transition. Real host/config/contract changes must
// execute a normal RELOAD even when they happen in the same reconcile.
func isOneShotNormalization(previous, next contract.Desired) bool {
	if next.ApplyMode != contract.ApplyModeReload ||
		(previous.ApplyMode != contract.ApplyModeSwitch && previous.ApplyMode != contract.ApplyModeResume) {
		return false
	}
	normalized := previous
	normalized.ApplyMode = contract.ApplyModeReload
	normalized.DrainMillis = 0
	normalized.PausePhaseTimeoutMillis = 0
	normalized.TimeoutSeconds = 0
	return samePayload(normalized, next)
}

// generationFromAnnotation reads the durable generation annotation, or 0
// when absent/unparsable.
func generationFromAnnotation(cm *corev1.ConfigMap) int64 {
	if cm == nil {
		return 0
	}
	raw, ok := cm.Annotations[GenerationAnnotation]
	if !ok {
		return 0
	}
	generation, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return generation
}
