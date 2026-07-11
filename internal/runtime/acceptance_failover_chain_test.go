package runtime

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func ackAnnotation(t *testing.T, ack contract.AgentAck) string {
	t.Helper()
	raw, err := json.Marshal(ack)
	if err != nil {
		t.Fatalf("marshal ack: %v", err)
	}
	return string(raw)
}

// TestReconcileFailoverChainContractSafety walks the failover chain at the
// reconciler level (plan §4.1): a healthy acked writer, a discovery writer
// change with the old writer staged as reader, a surge pod that has not acked
// yet, and finally a live acked contract mismatch. Contract safety must scope
// correctly at every step:
//   - a surge pod without an ack is a scoped PendingAck, never a global freeze,
//     and never blocks the writer publish;
//   - an acked wrong contract version on a serving pod IS a global freeze.
func TestReconcileFailoverChainContractSafety(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Secrets.Manager = "manager-secret"
	managerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "manager-secret", Namespace: resource.Namespace},
		Data: map[string][]byte{
			contract.ManagerKeyDiscoveryUsername: []byte("disc"),
			contract.ManagerKeyDiscoveryPassword: []byte("disc-pw"),
			contract.ManagerKeyAdminUsername:     []byte("admin"),
			contract.ManagerKeyAdminPassword:     []byte("admin-pw"),
		},
	}

	// A live, ready, serving writer pod that acked the current contract.
	writerPod := readyManagedPod(resource, "writer-pod", render.WriterInstanceName)
	writerPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	writerPod.Annotations[contract.AckAnnotationKey] = ackAnnotation(t, contract.AgentAck{
		DesiredGeneration:        1,
		AppliedGeneration:        1,
		SupportedContractVersion: contract.CurrentContractVersion,
	})

	discovery := &sequenceDiscovery{results: []domain.DiscoveryResult{
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-0", Endpoint: "db-0.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleReader},
		}},
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-0", Endpoint: "db-0.example", Port: 5432, Role: domain.RoleReader},
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
		}},
	}}

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Discovery: discovery,
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-0": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
			"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
		Writer: &apply.WriterApplier{Client: client, AgentImage: "agent:test"},
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}

	reconcilePass := func(step string) *v1alpha1.PgBouncerAurora {
		t.Helper()
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile failed: %v", step, err)
		}
		stored := &v1alpha1.PgBouncerAurora{}
		if err := client.Get(ctx, request.NamespacedName, stored); err != nil {
			t.Fatalf("%s get resource: %v", step, err)
		}
		aged := metav1.NewTime(time.Now().Add(-time.Hour))
		fresh := stored.DeepCopy()
		fresh.Status.LastDiscoveryTime = &aged
		fresh.Status.LastMonitorTime = &aged
		if err := client.Status().Update(ctx, fresh); err != nil {
			t.Fatalf("%s age observation status: %v", step, err)
		}
		return stored
	}
	publishedWriterHost := func(step string) string {
		t.Helper()
		published, err := reconciler.Writer.CurrentPublished(ctx, resource)
		if err != nil {
			t.Fatalf("%s read published state: %v", step, err)
		}
		return published.BackendHost
	}
	frozen := func(stored *v1alpha1.PgBouncerAurora) bool {
		return hasCondition(stored.Status.Conditions, "Frozen", metav1.ConditionTrue)
	}

	// Step 1 — steady state: writer db-0 published, acked pod, nothing frozen.
	stored := reconcilePass("step1")
	if got := publishedWriterHost("step1"); got != "db-0.example" {
		t.Fatalf("step1 must publish the discovered writer backend: %q", got)
	}
	if frozen(stored) {
		t.Fatalf("step1 must not freeze: %#v", stored.Status.Conditions)
	}

	// Step 2 — failover: discovery flips the writer to db-1. The writer backend
	// must follow and the old writer must be staged as a reader member; the
	// acked healthy pod keeps the CR unfrozen.
	stored = reconcilePass("step2")
	if got := publishedWriterHost("step2"); got != "db-1.example" {
		t.Fatalf("step2 must publish the new writer backend: %q", got)
	}
	if !containsMember(stored.Status.LastAppliedMembership.Reader, "db-0") {
		t.Fatalf("step2 must stage the old writer as reader: %#v", stored.Status.LastAppliedMembership.Reader)
	}
	if frozen(stored) {
		t.Fatalf("step2 failover must not freeze: %#v", stored.Status.Conditions)
	}

	// Step 3 — surge: a rollout brings up a new writer pod that is not ready
	// and has not acked. That is a scoped PendingAck transition — the CR must
	// not freeze and the writer publish must survive untouched.
	surgePod := readyManagedPod(resource, "writer-pod-surge", render.WriterInstanceName)
	surgePod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	if err := client.Create(ctx, surgePod); err != nil {
		t.Fatalf("create surge pod: %v", err)
	}
	stored = reconcilePass("step3")
	if frozen(stored) {
		t.Fatalf("step3 surge pod without ack must not freeze the CR: %#v", stored.Status.Conditions)
	}
	if got := publishedWriterHost("step3"); got != "db-1.example" {
		t.Fatalf("step3 writer publish must not be blocked by the pending ack: %q", got)
	}
	if phase := stored.Status.AgentCompatibility.Phase; phase != v1alpha1.AgentCompatibilityPhasePendingAck {
		t.Fatalf("step3 must report the scoped PendingAck phase, got %q", phase)
	}

	// Step 4 — contract mismatch: the surge pod becomes ready, enters traffic,
	// and acks a DIFFERENT contract version (a missing/zero version reads as
	// version 1 on the wire, so the mismatch fixture must ack a higher one).
	// A live acked mismatch is the one global freeze in the contract ladder.
	mismatched := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: surgePod.Name, Namespace: surgePod.Namespace}, mismatched); err != nil {
		t.Fatalf("get surge pod: %v", err)
	}
	mismatched.Labels[render.LabelTraffic] = render.TrafficTrueValue
	mismatched.Annotations[contract.AckAnnotationKey] = ackAnnotation(t, contract.AgentAck{
		DesiredGeneration:        1,
		AppliedGeneration:        1,
		SupportedContractVersion: contract.CurrentContractVersion + 1,
	})
	mismatched.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := client.Update(ctx, mismatched); err != nil {
		t.Fatalf("update surge pod to mismatched ack: %v", err)
	}
	if err := client.Status().Update(ctx, mismatched); err != nil {
		t.Fatalf("update surge pod status: %v", err)
	}
	stored = reconcilePass("step4")
	if !frozen(stored) {
		t.Fatalf("step4 acked live contract mismatch must freeze the CR: %#v", stored.Status.Conditions)
	}
	if phase := stored.Status.AgentCompatibility.Phase; phase != v1alpha1.AgentCompatibilityPhaseMismatch {
		t.Fatalf("step4 must report the mismatch phase, got %q", phase)
	}
	if !hasCondition(stored.Status.Conditions, "AgentContractCompatible", metav1.ConditionFalse) {
		t.Fatalf("step4 must project AgentContractCompatible=False: %#v", stored.Status.Conditions)
	}
}
