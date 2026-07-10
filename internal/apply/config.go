// Package config builds the desired ConfigMaps the operator publishes for
// agents. Builders are pure: they take the current object and the planned
// state and return the desired object plus whether publishing is needed, so
// the reconcile loop stays idempotent and never counts generations in
// operator memory.
package apply

import (
	"fmt"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// PublishedAtAnnotation records when the current desired generation was
// published. The escalation ladder measures convergence lag against this
// timestamp instead of any operator-memory clock, so restarts keep the same
// judgment.
const PublishedAtAnnotation = "pgbouncer-aurora.io/published-at"

// DesiredGenerationAnnotation stores the published desired generation as plain
// text so the operator can advance it even when the encoded payload is
// unparsable (see previousDesiredGeneration).
const DesiredGenerationAnnotation = "pgbouncer-aurora.io/desired-generation"

// PublishedAt reads the publish timestamp of the current desired ConfigMap;
// the zero time means unknown (no ConfigMap or a pre-annotation publish).
func PublishedAt(current *corev1.ConfigMap) time.Time {
	if current == nil {
		return time.Time{}
	}
	stamp, err := time.Parse(time.RFC3339, current.Annotations[PublishedAtAnnotation])
	if err != nil {
		return time.Time{}
	}
	return stamp
}

// CurrentWriterBackendHost reads the backend host recorded in the currently
// published writer desired ConfigMap. It is the snapshot input that lets the
// failover scenario detect a host change without operator memory.
func CurrentWriterBackendHost(current *corev1.ConfigMap) string {
	if current == nil {
		return ""
	}
	desired, err := contract.ParseDesiredConfig([]byte(current.Data[contract.DesiredConfigMapDesiredKey]))
	if err != nil {
		return ""
	}
	return desired.ExpectedBackendHost
}

// BuildWriterDesiredConfigMap produces the writer's desired ConfigMap
// for the planned backend. The generation only advances when the payload
// meaningfully changes (rendered ini or backend host), so repeated reconciles
// and duplicate watch events publish nothing.
func BuildWriterDesiredConfigMap(
	owner *v1alpha1.PgBouncerAurora,
	slot control.WriterTarget,
	manager contract.ManagerSecret,
	current *corev1.ConfigMap,
	agentVersion int,
) (*corev1.ConfigMap, bool, error) {
	if !slot.Known {
		// Last-known-good: without a trusted writer the published config
		// stays exactly as it is.
		return current, false, nil
	}
	return buildDesiredConfigMap(owner, render.WriterName(owner), render.WriterInstanceName, slot, manager, current, agentVersion)
}

// BuildReaderDesiredConfigMap publishes a per-instance reader's desired
// config. The instance name keys the instanceOverrides merge, while the slot
// carries the backend coordinate — the canonical instance endpoint normally,
// the green counterpart during a blue/green switch.
func BuildReaderDesiredConfigMap(
	owner *v1alpha1.PgBouncerAurora,
	instanceName string,
	slot control.WriterTarget,
	manager contract.ManagerSecret,
	current *corev1.ConfigMap,
	agentVersion int,
) (*corev1.ConfigMap, bool, error) {
	if !slot.Known {
		return current, false, nil
	}
	return buildDesiredConfigMap(owner, render.InstanceResourceName(owner.Name, instanceName), instanceName, slot, manager, current, agentVersion)
}

func buildDesiredConfigMap(
	owner *v1alpha1.PgBouncerAurora,
	resourceName string,
	instanceName string,
	slot control.WriterTarget,
	manager contract.ManagerSecret,
	current *corev1.ConfigMap,
	agentVersion int,
) (*corev1.ConfigMap, bool, error) {
	backend := domain.InstanceObservation{
		Name:     instanceName,
		Endpoint: slot.Host,
		Port:     slot.Port,
	}
	ini := render.WriterINI(owner.Spec, backend, manager)

	desired := contract.DesiredConfig{
		ContractVersion: contract.CurrentContractVersion,
		// Clamp the apply mode to what the target agents understand, so a newer
		// operator never publishes a mode an older (lower contract version)
		// agent would reject. Today every mode is v1, so this is a passthrough.
		ApplyMode:               contract.NegotiateApplyMode(slot.ApplyMode, agentVersion),
		TimeoutSeconds:          slot.TimeoutSeconds,
		PoolMode:                poolMode(owner.Spec),
		KillPolicy:              slot.KillPolicy,
		DrainMillis:             slot.DrainMillis,
		PausePhaseTimeoutMillis: slot.PausePhaseTimeoutMillis,
		ExpectedBackendHost:     slot.Host,
	}

	generation := int64(1)
	if current != nil {
		// Fall back to the plaintext generation annotation first, so a corrupt
		// or unparsable stored payload cannot reset the generation to 1 — an
		// agent that already applied a higher generation would ignore the reset
		// (lower) republish and never converge on the corrected config.
		if prevGen := previousDesiredGeneration(current); prevGen > 0 {
			generation = prevGen + 1
		}
		previous, err := contract.ParseDesiredConfig([]byte(current.Data[contract.DesiredConfigMapDesiredKey]))
		if err == nil {
			// Compare the whole desired payload (generation aside) plus the INI:
			// any change the agent acts on — backend host, apply mode, or the
			// tuning fields (drain, T1, kill policy, timeout, pool mode) — must
			// advance the generation, and nothing else should. Comparing the
			// full struct avoids field-by-field drift in this gate.
			sameINI := current.Data[contract.DesiredConfigMapPGBouncerINIKey] == ini
			previousNoGen := previous
			previousNoGen.DesiredGeneration = 0
			if sameINI && (previousNoGen == desired || isApplyModeDeescalation(previousNoGen, desired)) {
				return current, false, nil
			}
			generation = previous.DesiredGeneration + 1
		}
	}
	desired.DesiredGeneration = generation
	encoded, err := contract.EncodeDesiredConfig(desired)
	if err != nil {
		return nil, false, fmt.Errorf("encode writer desired config: %w", err)
	}
	labels := WriterLabels(owner)
	labels[render.LabelInstance] = instanceName
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      resourceName,
			Namespace: owner.Namespace,
			Labels:    labels,
			Annotations: map[string]string{
				PublishedAtAnnotation:       time.Now().UTC().Format(time.RFC3339),
				DesiredGenerationAnnotation: strconv.FormatInt(generation, 10),
			},
		},
		Data: map[string]string{
			contract.DesiredConfigMapPGBouncerINIKey: ini,
			contract.DesiredConfigMapDesiredKey:      string(encoded),
		},
	}, true, nil
}

// isApplyModeDeescalation permits only the stable settle transition after a
// completed pause switch. The published pause mode stays in the ConfigMap, so
// the following reload decision cannot manufacture a no-op generation. Hold
// and resume are deliberately excluded: they are blue/green control signals.
func isApplyModeDeescalation(previous, desired contract.DesiredConfig) bool {
	if desired.ApplyMode != contract.ApplyModeReload {
		return false
	}
	switch previous.ApplyMode {
	case contract.ApplyModePauseReloadResume, contract.ApplyModePauseKillReloadResume:
	default:
		return false
	}

	previous.ApplyMode = ""
	desired.ApplyMode = ""
	return previous == desired
}

// previousDesiredGeneration reads the plaintext generation annotation the last
// publish stamped, so the next generation can advance even when the encoded
// desired payload no longer parses. Returns 0 when absent or malformed.
func previousDesiredGeneration(current *corev1.ConfigMap) int64 {
	value := current.Annotations[DesiredGenerationAnnotation]
	generation, err := strconv.ParseInt(value, 10, 64)
	if err != nil || generation < 0 {
		return 0
	}
	return generation
}

// WriterLabels is the shared label set for writer owned objects.
func WriterLabels(owner *v1alpha1.PgBouncerAurora) map[string]string {
	return map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(owner.Name),
		render.LabelInstance:  render.WriterInstanceName,
	}
}

// poolMode maps the rendered pool_mode to the contract enum, defaulting to
// transaction which is both the chart default and the safest kill semantics.
func poolMode(spec v1alpha1.PgBouncerAuroraSpec) contract.PoolMode {
	switch spec.PgBouncer.Config.PgBouncer["pool_mode"] {
	case string(contract.PoolModeSession):
		return contract.PoolModeSession
	case string(contract.PoolModeStatement):
		return contract.PoolModeStatement
	default:
		return contract.PoolModeTransaction
	}
}
