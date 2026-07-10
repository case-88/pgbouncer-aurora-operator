// Package ack publishes the agent's progress report. The production reporter
// writes the JSON-encoded AgentAck onto the agent's own Pod annotation; a log
// reporter covers local PoC runs. Reporters are asynchronous with latest-wins
// semantics so a slow API server can never stall the apply state machine.
package ack

import (
	"context"
	"encoding/json"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// Reporter accepts ack snapshots from the apply loop. Implementations must
// not block the caller.
type Reporter interface {
	Report(ack contract.AgentAck)
}

// PodAnnotationReporter patches contract.AckAnnotationKey on the agent's Pod.
type PodAnnotationReporter struct {
	Client    kubernetes.Interface
	Namespace string
	PodName   string
	Log       logr.Logger

	updates chan contract.AgentAck
}

// NewPodAnnotationReporter builds the reporter; Run must be started for
// reports to flow.
func NewPodAnnotationReporter(client kubernetes.Interface, namespace, podName string, log logr.Logger) *PodAnnotationReporter {
	return &PodAnnotationReporter{
		Client:    client,
		Namespace: namespace,
		PodName:   podName,
		Log:       log,
		updates:   make(chan contract.AgentAck, 1),
	}
}

// Report queues the ack, replacing any not-yet-sent one. Only the newest
// snapshot matters to the operator, so dropping intermediates is correct.
func (r *PodAnnotationReporter) Report(ack contract.AgentAck) {
	for {
		select {
		case r.updates <- ack:
			return
		default:
		}
		select {
		case <-r.updates:
		default:
		}
	}
}

// Run drains queued acks and patches them onto the Pod until ctx ends.
func (r *PodAnnotationReporter) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ack := <-r.updates:
			if err := r.patch(ctx, ack); err != nil {
				logging.Error(r.Log, logging.Event{
					Summary: "ack publish failed",
					Attrs:   []any{"pod", r.PodName, "generation", ack.DesiredGeneration},
					Err:     err,
				})
			}
		}
	}
}

func (r *PodAnnotationReporter) patch(ctx context.Context, ack contract.AgentAck) error {
	payload, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	body, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": map[string]string{contract.AckAnnotationKey: string(payload)},
		},
	})
	if err != nil {
		return err
	}
	_, err = r.Client.CoreV1().Pods(r.Namespace).Patch(ctx, r.PodName, types.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// LogReporter prints acks; it exists for --ack=log PoC runs where there is no
// Pod to annotate.
type LogReporter struct {
	Log logr.Logger
}

func (r LogReporter) Report(ack contract.AgentAck) {
	logging.Info(r.Log, logging.Event{
		Summary: "ack reported",
		Detail:  "the PoC log reporter printed the latest ack snapshot (--ack=log run with no Pod to annotate)",
		Attrs: []any{
			"desired", ack.DesiredGeneration, "applied", ack.AppliedGeneration,
			"phase", string(ack.CurrentPhase), "step", string(ack.CurrentStep),
			"backendHost", ack.CurrentBackendHost, "pausedAt", timeOrEmpty(ack),
			"lastError", ack.LastError,
		},
	})
}

func timeOrEmpty(ack contract.AgentAck) string {
	if ack.PausedAt == nil {
		return ""
	}
	return ack.PausedAt.Format("15:04:05.000")
}
