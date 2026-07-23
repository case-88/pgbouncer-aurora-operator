// Kubernetes transport between the operator and an in-Pod agent.
package agent

import (
	"context"
	"encoding/json"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// DesiredReader is the desired-payload source (the role ConfigMap). KubeIO
// implements it against a live cluster; tests fake it.
type DesiredReader interface {
	ReadDesired(ctx context.Context) (contract.Desired, bool, error)
}

// KubeIO is the operator<->agent wire over a Kubernetes clientset: it reads
// the role ConfigMap for the desired payload and patches the ack onto the
// agent's own Pod. Nothing here judges topology.
type KubeIO struct {
	Client        kubernetes.Interface
	Namespace     string
	ConfigMapName string
	PodName       string
}

// Watch opens a watch on just the role ConfigMap (field-selected by name), so
// the sidecar reacts to a published generation immediately instead of polling
// — at scale the whole role's Pods share one ConfigMap, so this is far lighter
// than a per-Pod poll. The caller re-establishes on close.
func (k KubeIO) Watch(ctx context.Context) (watch.Interface, error) {
	return k.Client.CoreV1().ConfigMaps(k.Namespace).Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + k.ConfigMapName,
	})
}

// ReadDesired returns the current desired payload from the role ConfigMap. A
// missing ConfigMap or a missing desired key is ok=false (nothing to apply
// yet), not an error; a present-but-invalid payload is an error.
func (k KubeIO) ReadDesired(ctx context.Context) (contract.Desired, bool, error) {
	cm, err := k.Client.CoreV1().ConfigMaps(k.Namespace).Get(ctx, k.ConfigMapName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return contract.Desired{}, false, nil
	}
	if err != nil {
		return contract.Desired{}, false, err
	}
	raw, ok := cm.Data[contract.DesiredKey]
	if !ok || raw == "" {
		return contract.Desired{}, false, nil
	}
	desired, err := contract.ParseDesired([]byte(raw))
	if err != nil {
		return contract.Desired{}, false, err
	}
	return desired, true, nil
}

// PostAck patches the ack JSON onto the Pod's own annotation. The Pod owns
// this state: a strategic-merge patch touches only the one annotation, so a
// replaced Pod starts with no ack and a deleted Pod takes its stale ack.
func (k KubeIO) PostAck(ctx context.Context, ack contract.Ack) error {
	data, err := contract.EncodeAck(ack)
	if err != nil {
		return err
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{contract.AckKey: string(data)},
		},
	})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().Pods(k.Namespace).Patch(
		ctx, k.PodName, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	return err
}
