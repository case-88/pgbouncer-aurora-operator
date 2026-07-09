// Package workload applies deployment-level desired state. The fixed writer
// applier owns the fixed <cr>-writer deployment and its desired ConfigMap:
// it publishes config generations for the agent and keeps the deployment
// shape converged, without ever rolling the pod for a backend change.
package apply

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

// FixedWriterApplier converges the fixed writer's Kubernetes objects.
type FixedWriterApplier struct {
	Client client.Client
	// AgentImage is the operator's own image (dual binaries, single image);
	// the writer pod runs /agent from it.
	AgentImage string
	// SetOwner stamps the owner reference the reconciler uses for garbage
	// collection of managed objects.
	SetOwner func(owner *v1alpha1.PgBouncerAurora, object client.Object) error
	Log      logr.Logger
}

// PublishedState is what the currently published desired ConfigMap says:
// the snapshot input for the failover scenario and the reference points for
// the escalation ladder.
type PublishedState struct {
	BackendHost string
	Generation  int64
	ApplyMode   contract.ApplyMode
	PublishedAt time.Time
}

// CurrentPublished reads the fixed writer's published state; the zero value
// means nothing has been published yet.
func (a *FixedWriterApplier) CurrentPublished(ctx context.Context, owner *v1alpha1.PgBouncerAurora) (PublishedState, error) {
	return a.PublishedFor(ctx, owner, render.FixedWriterName(owner))
}

// PublishedFor reads the published state of any agent desired ConfigMap by
// resource name (the fixed writer's or a per-instance reader's).
func (a *FixedWriterApplier) PublishedFor(ctx context.Context, owner *v1alpha1.PgBouncerAurora, resourceName string) (PublishedState, error) {
	current, err := a.desiredConfigMap(ctx, owner.Namespace, resourceName)
	if err != nil || current == nil {
		return PublishedState{}, err
	}
	state := PublishedState{
		BackendHost: CurrentWriterBackendHost(current),
		PublishedAt: PublishedAt(current),
	}
	if desired, err := contract.ParseDesiredConfig([]byte(current.Data[contract.DesiredConfigMapDesiredKey])); err == nil {
		state.Generation = desired.DesiredGeneration
		state.ApplyMode = desired.ApplyMode
	}
	return state, nil
}

// ManagerSecret exposes the CR's manager secret for callers that build reader
// desired configs through the same contract.
func (a *FixedWriterApplier) ManagerSecret(ctx context.Context, owner *v1alpha1.PgBouncerAurora) (contract.ManagerSecret, error) {
	return a.managerSecret(ctx, owner)
}

// EffectiveAgentImage is the agent image for this CR: spec.agent.image when
// set, otherwise the operator's default image (resolved at startup). Pinning it
// per CR decouples agent upgrades from operator upgrades.
func (a *FixedWriterApplier) EffectiveAgentImage(owner *v1alpha1.PgBouncerAurora) string {
	if owner.Spec.Agent.Image != "" {
		return owner.Spec.Agent.Image
	}
	return a.AgentImage
}

// agentImageForExisting applies the upgrade policy to an existing deployment:
// under None it keeps the deployment's current agent image (an operator upgrade
// must not roll existing pods), otherwise it uses the target image.
func (a *FixedWriterApplier) agentImageForExisting(owner *v1alpha1.PgBouncerAurora, existing *appsv1.Deployment) string {
	if owner.Spec.Agent.UpgradePolicy == v1alpha1.AgentUpgradeNone && existing != nil {
		if current := render.AgentContainerImage(existing); current != "" {
			return current
		}
	}
	return a.EffectiveAgentImage(owner)
}

// DesiredConfigMapFor fetches the current desired ConfigMap for a resource
// name, nil when none exists yet.
func (a *FixedWriterApplier) DesiredConfigMapFor(ctx context.Context, owner *v1alpha1.PgBouncerAurora, resourceName string) (*corev1.ConfigMap, error) {
	return a.desiredConfigMap(ctx, owner.Namespace, resourceName)
}

// ApplyDesiredConfigMap creates or updates a built desired ConfigMap.
func (a *FixedWriterApplier) ApplyDesiredConfigMap(ctx context.Context, owner *v1alpha1.PgBouncerAurora, desired *corev1.ConfigMap) error {
	return a.applyConfigMap(ctx, owner, desired)
}

// Ensure publishes the desired ConfigMap (bumping the generation only on
// real change) and converges the fixed writer deployment.
func (a *FixedWriterApplier) Ensure(ctx context.Context, owner *v1alpha1.PgBouncerAurora, slot topology.WriterTarget, agentVersion int) error {
	manager, err := a.managerSecret(ctx, owner)
	if err != nil {
		return err
	}
	current, err := a.currentConfigMap(ctx, owner)
	if err != nil {
		return err
	}
	desired, changed, err := BuildWriterDesiredConfigMap(owner, slot, manager, current, agentVersion)
	if err != nil {
		return err
	}
	if changed {
		if err := a.applyConfigMap(ctx, owner, desired); err != nil {
			return err
		}
		a.Log.Info("published writer desired config",
			"cr", owner.Name,
			"backendHost", slot.Host,
			"applyMode", string(slot.ApplyMode))
	}
	return a.ensureDeployment(ctx, owner)
}

func (a *FixedWriterApplier) currentConfigMap(ctx context.Context, owner *v1alpha1.PgBouncerAurora) (*corev1.ConfigMap, error) {
	return a.desiredConfigMap(ctx, owner.Namespace, render.FixedWriterName(owner))
}

func (a *FixedWriterApplier) desiredConfigMap(ctx context.Context, namespace string, name string) (*corev1.ConfigMap, error) {
	var cm corev1.ConfigMap
	key := types.NamespacedName{Namespace: namespace, Name: name}
	if err := a.Client.Get(ctx, key, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &cm, nil
}

func (a *FixedWriterApplier) managerSecret(ctx context.Context, owner *v1alpha1.PgBouncerAurora) (contract.ManagerSecret, error) {
	var secret corev1.Secret
	key := types.NamespacedName{Namespace: owner.Namespace, Name: owner.Spec.Secrets.Manager}
	if err := a.Client.Get(ctx, key, &secret); err != nil {
		return contract.ManagerSecret{}, fmt.Errorf("manager secret %s: %w", key.Name, err)
	}
	data := make(map[string]string, len(secret.Data)+len(secret.StringData))
	for k, v := range secret.Data {
		data[k] = string(v)
	}
	for k, v := range secret.StringData {
		data[k] = v
	}
	return contract.ParseManagerSecret(data)
}

func (a *FixedWriterApplier) applyConfigMap(ctx context.Context, owner *v1alpha1.PgBouncerAurora, desired *corev1.ConfigMap) error {
	cm := &corev1.ConfigMap{ObjectMeta: desired.ObjectMeta}
	cm.Name = desired.Name
	cm.Namespace = desired.Namespace
	_, err := controllerutil.CreateOrUpdate(ctx, a.Client, cm, func() error {
		cm.Labels = desired.Labels
		cm.Annotations = desired.Annotations
		cm.Data = desired.Data
		if a.SetOwner != nil {
			return a.SetOwner(owner, cm)
		}
		return nil
	})
	return err
}

// fixedWriterHashAnnotation records the hash of the rendered deployment so
// convergence compares against what the operator rendered rather than the
// API-server-defaulted object, avoiding a permanent update loop.
const fixedWriterHashAnnotation = "pgbouncer-aurora.io/fixed-writer-hash"

func (a *FixedWriterApplier) ensureDeployment(ctx context.Context, owner *v1alpha1.PgBouncerAurora) error {
	var existing appsv1.Deployment
	key := types.NamespacedName{Namespace: owner.Namespace, Name: render.FixedWriterName(owner)}
	getErr := a.Client.Get(ctx, key, &existing)
	if getErr != nil && !apierrors.IsNotFound(getErr) {
		return getErr
	}
	exists := getErr == nil

	// Under the None upgrade policy an existing deployment keeps its current
	// agent image, so an operator upgrade never rolls its pods.
	image := a.EffectiveAgentImage(owner)
	if exists {
		image = a.agentImageForExisting(owner, &existing)
	}
	desired := render.FixedWriterDeployment(owner, image)
	hash, err := hashDeploymentSpec(desired)
	if err != nil {
		return err
	}
	if desired.Annotations == nil {
		desired.Annotations = map[string]string{}
	}
	desired.Annotations[fixedWriterHashAnnotation] = hash
	if a.SetOwner != nil {
		if err := a.SetOwner(owner, desired); err != nil {
			return err
		}
	}

	if !exists {
		a.Log.Info("creating fixed writer deployment", "cr", owner.Name, "name", desired.Name)
		return a.Client.Create(ctx, desired)
	}
	if existing.Annotations[fixedWriterHashAnnotation] == hash {
		return nil
	}
	a.Log.Info("updating fixed writer deployment", "cr", owner.Name, "name", desired.Name)
	updated := existing.DeepCopy()
	updated.Labels = desired.Labels
	updated.Annotations = desired.Annotations
	updated.Spec = desired.Spec
	updated.OwnerReferences = desired.OwnerReferences
	return a.Client.Update(ctx, updated)
}

func hashDeploymentSpec(deployment *appsv1.Deployment) (string, error) {
	payload, err := json.Marshal(deployment.Spec)
	if err != nil {
		return "", err
	}
	labels, err := json.Marshal(deployment.Labels)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(append(payload, labels...))
	return hex.EncodeToString(sum[:]), nil
}
