// Fake-client tests for publish idempotency, generation stability, and
// workload drift convergence.
package apply

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// publishedAt reads the reader ConfigMap's generation-published-at annotation.
func publishedAt(t *testing.T, c client.Client) time.Time {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-reader"}, cm); err != nil {
		t.Fatalf("read configmap for publishedAt: %v", err)
	}
	stamp := cm.Annotations[contract.GenerationPublishedAtAnnotation]
	parsed, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		t.Fatalf("parse publishedAt %q: %v", stamp, err)
	}
	return parsed
}

// testNow is a fixed publish clock for tests that do not exercise the T2 timer.
var testNow = time.Unix(1000, 0)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("core scheme: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("crd scheme: %v", err)
	}
	return scheme
}

func sampleCR() *v1alpha1.PgBouncerAurora {
	common := int32(2)
	readers := int32(3)
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Agent: v1alpha1.AgentSpec{Image: "agent:test"},
			PgBouncer: v1alpha1.PgBouncerSpec{
				Image:    "pgbouncer:test",
				Replicas: &common,
				Reader:   v1alpha1.RoleOverrideSpec{Replicas: &readers},
			},
		},
	}
}

func readerDesired() contract.Desired {
	return contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"db-0.example", "db-2.example"},
		BackendPort:  5432,
		ApplyMode:    contract.ApplyModeReload,
	}
}

func TestPublishDesiredBumpsOnlyOnRealChange(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	t1 := time.Unix(1000, 0)
	t2 := time.Unix(2000, 0)
	t3 := time.Unix(3000, 0)

	first, err := PublishDesired(ctx, c, cr, readerDesired(), t1)
	if err != nil {
		t.Fatalf("first publish: %v", err)
	}
	if !first.Published || first.Generation != 1 {
		t.Fatalf("first publish = %+v, want generation 1", first)
	}
	if got := publishedAt(t, c); !got.Equal(t1) {
		t.Fatalf("first publish must stamp publishedAt=%v, got %v", t1, got)
	}

	again, err := PublishDesired(ctx, c, cr, readerDesired(), t2)
	if err != nil {
		t.Fatalf("identical publish: %v", err)
	}
	if again.Published || again.Generation != 1 {
		t.Fatalf("identical payload must not republish: %+v", again)
	}
	// A same-payload pass must NOT reset the publish time (the T2 clock).
	if got := publishedAt(t, c); !got.Equal(t1) {
		t.Fatalf("same-payload pass must keep publishedAt=%v, got %v", t1, got)
	}

	changed := readerDesired()
	changed.BackendHosts = []string{"db-0.example"}
	third, err := PublishDesired(ctx, c, cr, changed, t3)
	if err != nil {
		t.Fatalf("changed publish: %v", err)
	}
	if !third.Published || third.Generation != 2 {
		t.Fatalf("changed payload must bump to 2: %+v", third)
	}
	if got := publishedAt(t, c); !got.Equal(t3) {
		t.Fatalf("a real bump must restamp publishedAt=%v, got %v", t3, got)
	}

	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-reader"}, cm); err != nil {
		t.Fatalf("read configmap: %v", err)
	}
	parsed, err := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
	if err != nil {
		t.Fatalf("parse published: %v", err)
	}
	if parsed.DesiredGeneration != 2 || len(parsed.BackendHosts) != 1 {
		t.Fatalf("published payload = %+v", parsed)
	}
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].Name != "sample" {
		t.Fatalf("configmap must be owned by the CR: %#v", cm.OwnerReferences)
	}
}

func TestEnsureWorkloadsCreatesFixedShape(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	if err := EnsureWorkloads(ctx, c, cr); err != nil {
		t.Fatalf("ensure: %v", err)
	}

	writer := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, writer); err != nil {
		t.Fatalf("writer deployment: %v", err)
	}
	if *writer.Spec.Replicas != 2 {
		t.Fatalf("writer replicas = %d, want the common count 2", *writer.Spec.Replicas)
	}
	reader := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-reader"}, reader); err != nil {
		t.Fatalf("reader deployment: %v", err)
	}
	if *reader.Spec.Replicas != 3 {
		t.Fatalf("reader replicas = %d, want the role override 3", *reader.Spec.Replicas)
	}

	service := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, service); err != nil {
		t.Fatalf("writer service: %v", err)
	}
	wantSelector := map[string]string{LabelCluster: "sample", LabelRole: "writer"}
	for key, value := range wantSelector {
		if service.Spec.Selector[key] != value {
			t.Fatalf("selector = %#v, want fixed role labels", service.Spec.Selector)
		}
	}
	if len(service.Spec.Selector) != len(wantSelector) {
		t.Fatalf("selector must contain only the fixed role labels: %#v", service.Spec.Selector)
	}
}

// The rendered sidecar must actually be able to run: it needs the ConfigMap
// name (DESIRED_CONFIGMAP env, which main.go reads) and the admin password
// from the manager Secret. The init container renders config and must NOT
// carry the admin password (codex re-review P0 wiring contract).
func TestRenderedSidecarWiring(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Spec.Secrets.Manager = "sample-manager"
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureWorkloads(ctx, c, cr); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-reader"}, dep); err != nil {
		t.Fatalf("reader deployment: %v", err)
	}

	var sidecar *corev1.Container
	for i := range dep.Spec.Template.Spec.Containers {
		if dep.Spec.Template.Spec.Containers[i].Name == "agent" {
			sidecar = &dep.Spec.Template.Spec.Containers[i]
		}
	}
	if sidecar == nil {
		t.Fatalf("no agent sidecar container")
	}

	var password *corev1.EnvVar
	var configMap string
	for i := range sidecar.Env {
		switch sidecar.Env[i].Name {
		case "PGBOUNCER_ADMIN_PASSWORD":
			password = &sidecar.Env[i]
		case "DESIRED_CONFIGMAP":
			configMap = sidecar.Env[i].Value
		}
	}
	if configMap != "sample-reader" {
		t.Fatalf("DESIRED_CONFIGMAP = %q, want sample-reader", configMap)
	}
	if password == nil || password.ValueFrom == nil || password.ValueFrom.SecretKeyRef == nil {
		t.Fatalf("sidecar must source PGBOUNCER_ADMIN_PASSWORD from a Secret: %+v", sidecar.Env)
	}
	if ref := password.ValueFrom.SecretKeyRef; ref.Name != "sample-manager" || ref.Key != contract.SecretKeyAdminPassword {
		t.Fatalf("admin password ref = %s/%s, want sample-manager/%s", ref.Name, ref.Key, contract.SecretKeyAdminPassword)
	}

	for _, ic := range dep.Spec.Template.Spec.InitContainers {
		for _, e := range ic.Env {
			if e.Name == "PGBOUNCER_ADMIN_PASSWORD" {
				t.Fatalf("the init container renders config and must not carry the admin password")
			}
		}
	}
}

func TestEnsureWorkloadsIsIdempotent(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureWorkloads(ctx, c, cr); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	before := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, before); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := EnsureWorkloads(ctx, c, cr); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	after := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, after); err != nil {
		t.Fatalf("read: %v", err)
	}
	if before.ResourceVersion != after.ResourceVersion {
		t.Fatalf("an unchanged spec must not update the deployment")
	}
}

// A fast tick (100ms inside a window) re-derives the same projection over
// and over: an unchanged status must not turn into an API write storm.
func TestWriteStatusSkipsUnchangedProjection(t *testing.T) {
	scheme := testScheme(t)
	cr := sampleCR()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	projected := v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{Confidence: "Confirmed", Writer: "db-1"},
	}
	if err := WriteStatus(context.Background(), c, cr, projected, PublishReport{Generation: 1}, PublishReport{Generation: 1}); err != nil {
		t.Fatalf("first write: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, stored); err != nil {
		t.Fatalf("get: %v", err)
	}
	version := stored.ResourceVersion

	if err := WriteStatus(context.Background(), c, cr, projected, PublishReport{Generation: 1}, PublishReport{Generation: 1}); err != nil {
		t.Fatalf("second write: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, stored); err != nil {
		t.Fatalf("get again: %v", err)
	}
	if stored.ResourceVersion != version {
		t.Fatalf("an identical projection must not write: %s -> %s", version, stored.ResourceVersion)
	}
	if stored.Status.Topology.Writer != "db-1" {
		t.Fatalf("projection lost: %+v", stored.Status)
	}
}

// P1-6: an unparsable existing payload must not send the generation
// backward — it is recovered from the durable annotation so an agent that
// already applied a higher generation does not see the new one as stale.
func TestPublishRecoversGenerationFromAnnotation(t *testing.T) {
	scheme := testScheme(t)
	cr := sampleCR()
	cr.Spec.Secrets.Manager = "m"
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	// A corrupt ConfigMap whose payload cannot be parsed, but whose
	// generation annotation records that generation 7 was published.
	corrupt := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleReader),
			Annotations: map[string]string{GenerationAnnotation: "7"},
		},
		Data: map[string]string{contract.DesiredKey: "{ not json"},
	}
	if err := c.Create(context.Background(), corrupt); err != nil {
		t.Fatalf("create corrupt cm: %v", err)
	}
	report, err := PublishDesired(context.Background(), c, cr, readerDesired(), testNow)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if report.Generation != 8 {
		t.Fatalf("generation must advance past the annotation (7 -> 8), got %d", report.Generation)
	}
}

// High 5: an old ConfigMap at generation N with NO annotation gets the
// annotation backfilled on an unchanged publish, so a later corrupt-payload
// recovery advances to N+1 rather than resetting to 1.
func TestPublishBackfillsGenerationAnnotation(t *testing.T) {
	scheme := testScheme(t)
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	// An annotation-less ConfigMap already at generation 5 with the payload
	// we are about to publish (so this is an unchanged pass).
	desired := readerDesired()
	desired.ContractVersion = contract.Version
	desired.DesiredGeneration = 5
	raw, _ := contract.EncodeDesired(desired)
	old := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleReader)},
		Data:       map[string]string{contract.DesiredKey: string(raw)},
	}
	if err := c.Create(context.Background(), old); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Unchanged publish: backfills the annotation, generation unchanged.
	report, err := PublishDesired(context.Background(), c, cr, readerDesired(), testNow)
	if err != nil || report.Published {
		t.Fatalf("unchanged publish: report=%+v err=%v", report, err)
	}
	stored := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleReader)}, stored); err != nil {
		t.Fatalf("get: %v", err)
	}
	if stored.Annotations[GenerationAnnotation] != "5" {
		t.Fatalf("the annotation must be backfilled to 5: %q", stored.Annotations[GenerationAnnotation])
	}

	// Now the payload corrupts: recovery advances from the annotation (5 -> 6).
	stored.Data[contract.DesiredKey] = "{ not json"
	if err := c.Update(context.Background(), stored); err != nil {
		t.Fatalf("corrupt: %v", err)
	}
	report, err = PublishDesired(context.Background(), c, cr, readerDesired(), testNow)
	if err != nil {
		t.Fatalf("recovery publish: %v", err)
	}
	if report.Generation != 6 {
		t.Fatalf("corrupt recovery must advance past the backfilled annotation (5 -> 6), got %d", report.Generation)
	}
}
