// Fake-client tests for publish idempotency, generation stability, and
// workload drift convergence.
package apply

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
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

func applyLogContext() (context.Context, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.InfoLevel)
	logger := zapr.NewLogger(zap.New(core))
	return log.IntoContext(context.Background(), logger), observed
}

func applyLogMessageIndex(entries []observer.LoggedEntry, message string) int {
	for i, entry := range entries {
		if entry.Message == message {
			return i
		}
	}
	return -1
}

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
				Image:        "pgbouncer:test",
				WorkloadSpec: v1alpha1.WorkloadSpec{Replicas: &common},
				Reader:       v1alpha1.RoleOverrideSpec{Replicas: &readers},
			},
		},
	}
}

func targetWorkloadPlan(cr *v1alpha1.PgBouncerAurora) control.WorkloadPlan {
	intent := control.RoleWorkloadIntent{
		AgentInitImage:    cr.Spec.Agent.Image,
		AgentSidecarImage: cr.Spec.Agent.Image,
		SetAgentImages:    true,
	}
	return control.WorkloadPlan{EnsureBase: true, Writer: intent, Reader: intent}
}

func TestRenderAgentLogFormat(t *testing.T) {
	tests := []struct {
		name   string
		format v1alpha1.AgentLogFormat
		want   string
	}{
		{name: "default", want: "--log-format=plain"},
		{name: "plain", format: v1alpha1.AgentLogFormatPlain, want: "--log-format=plain"},
		{name: "json", format: v1alpha1.AgentLogFormatJSON, want: "--log-format=json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := sampleCR()
			cr.Spec.Agent.LogFormat = tt.format
			bundle, err := renderWorkloadBundle(cr, targetWorkloadPlan(cr))
			if err != nil {
				t.Fatalf("render workload bundle: %v", err)
			}
			for _, role := range bundle.roles {
				containers := append(append([]corev1.Container(nil), role.deployment.Spec.Template.Spec.InitContainers...), role.deployment.Spec.Template.Spec.Containers...)
				for _, name := range []string{"agent-init", "agent"} {
					for _, container := range containers {
						if container.Name == name && !slices.Contains(container.Args, tt.want) {
							t.Fatalf("%s %s args = %v, want %s", role.role, name, container.Args, tt.want)
						}
					}
				}
			}
		})
	}

	cr := sampleCR()
	cr.Spec.Agent.LogFormat = "console"
	if _, err := renderWorkloadBundle(cr, targetWorkloadPlan(cr)); err == nil {
		t.Fatal("unsupported agent log format must fail before workload apply")
	}
}

func TestSaveControlCheckpointStoresDiscoveryFactsIdempotently(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()
	canonicalAt := metav1.NewTime(time.Unix(2000, 0))
	targetAt := metav1.NewTime(time.Unix(3000, 0))
	candidateAt := metav1.NewTime(time.Unix(4000, 0))
	checkpoint := control.ControlCheckpoint{
		LastDiscovery: v1alpha1.DiscoveryStatus{
			Writer: "db-1", Readers: []string{"db-2"},
			Endpoints: map[string]string{"db-1": "db-1.example", "db-2": "db-2.example"},
			Port:      5432, ObservedAt: &canonicalAt,
		},
		BlueGreen: v1alpha1.BlueGreenStatus{
			DeploymentIdentifier: "bgd-target-1",
			TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
				DeploymentIdentifier: "bgd-target-1", Writer: "green-writer",
				Readers:   []string{"green-reader"},
				Endpoints: map[string]string{"green-writer": "green-writer.example"},
				Port:      5432, ObservedAt: &targetAt,
			},
			Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
				DeploymentIdentifier: "bgd-target-1",
				Lane:                 v1alpha1.BlueGreenLaneTarget,
				ObservedLabel:        "green-writer",
				Address:              "192.0.2.10",
				Port:                 5432,
				ActiveCoordinate:     "192.0.2.10",
				Candidate: &v1alpha1.BlueGreenCoordinateCandidateStatus{
					ObservedLabel:   "green-writer",
					Address:         "192.0.2.20",
					Port:            5432,
					FirstObservedAt: candidateAt,
					Gate: v1alpha1.BlueGreenCandidateGateStatus{
						SuccessStreak:   1,
						SucceedingSince: &candidateAt,
					},
				},
			}}},
		},
	}
	if err := SaveControlCheckpoint(ctx, c, cr, checkpoint); err != nil {
		t.Fatalf("save checkpoint: %v", err)
	}
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cr), got); err != nil {
		t.Fatalf("read checkpoint: %v", err)
	}
	version := got.ResourceVersion
	if got.Status.Topology.LastDiscovery.Writer != "db-1" ||
		got.Status.BlueGreen.TargetDiscovery == nil || got.Status.BlueGreen.TargetDiscovery.Writer != "green-writer" ||
		got.Status.BlueGreen.Coordinates == nil || got.Status.BlueGreen.Coordinates.Members[0].Candidate == nil ||
		got.Status.BlueGreen.Coordinates.Members[0].Candidate.Gate.SuccessStreak != 1 {
		t.Fatalf("checkpoint facts = %+v", got.Status)
	}
	if err := SaveControlCheckpoint(ctx, c, cr, checkpoint); err != nil {
		t.Fatalf("save identical checkpoint: %v", err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cr), got); err != nil {
		t.Fatalf("read identical checkpoint: %v", err)
	}
	if got.ResourceVersion != version {
		t.Fatalf("identical checkpoint wrote status: %s -> %s", version, got.ResourceVersion)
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

func readPublishedDesired(t *testing.T, ctx context.Context, c client.Client, role string) contract.Desired {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-" + role}, cm); err != nil {
		t.Fatalf("read %s desired: %v", role, err)
	}
	desired, err := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
	if err != nil {
		t.Fatalf("parse %s desired: %v", role, err)
	}
	return desired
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

func TestPublishDesiredKeepsSpentOneShotOnWire(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	switchDesired := contract.Desired{
		Role:                    contract.RoleWriter,
		BackendHosts:            []string{"db-1.example"},
		BackendPort:             5432,
		ApplyMode:               contract.ApplyModeSwitch,
		DrainMillis:             1500,
		PausePhaseTimeoutMillis: 15000,
		TimeoutSeconds:          30,
	}
	first, err := PublishDesired(ctx, c, cr, switchDesired, time.Unix(1000, 0))
	if err != nil || !first.Published || first.Generation != 1 {
		t.Fatalf("publish switch = %+v, %v", first, err)
	}

	// The one-shot completed the host change. Control's steady restatement
	// (same hosts, reload form) is bookkeeping, not a new desired state: it
	// must not spend a generation, and the executed command stays on the
	// wire as the record of what ran.
	steady := switchDesired
	steady.ApplyMode = contract.ApplyModeReload
	steady.DrainMillis = 0
	steady.PausePhaseTimeoutMillis = 0
	steady.TimeoutSeconds = 0
	second, err := PublishDesired(ctx, c, cr, steady, time.Unix(2000, 0))
	if err != nil || second.Published || second.Generation != 1 {
		t.Fatalf("steady restatement of a spent one-shot = %+v, %v", second, err)
	}
	published := readPublishedDesired(t, ctx, c, contract.RoleWriter)
	if published.ApplyMode != contract.ApplyModeSwitch || published.DesiredGeneration != 1 {
		t.Fatalf("the spent one-shot must stay on the wire: %+v", published)
	}

	again, err := PublishDesired(ctx, c, cr, steady, time.Unix(3000, 0))
	if err != nil || again.Published || again.Generation != 1 {
		t.Fatalf("repeated steady restatement = %+v, %v", again, err)
	}

	// A real change publishes normally and replaces the spent command.
	changed := steady
	changed.Settings = map[string]string{"server_idle_timeout": "120"}
	third, err := PublishDesired(ctx, c, cr, changed, time.Unix(4000, 0))
	if err != nil || !third.Published || third.Generation != 2 {
		t.Fatalf("publish real config change = %+v, %v", third, err)
	}
	published = readPublishedDesired(t, ctx, c, contract.RoleWriter)
	if published.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("real change must publish a plain reload: %+v", published)
	}
}

func TestPublishDesiredKeepsLegacyIdentityPayloadWhenHostsMatch(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	legacy := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   cr.Namespace,
			Name:        RoleName(cr, contract.RoleReader),
			Annotations: map[string]string{GenerationAnnotation: "1"},
		},
		Data: map[string]string{contract.DesiredKey: `{"contractVersion":1,"desiredGeneration":1,"role":"reader","backendHosts":["db-0.example","db-2.example"],"backendIdentities":{"db-2":"db-OLD"},"backendPort":5432,"applyMode":"reload"}`},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr, legacy).Build()

	report, err := PublishDesired(ctx, c, cr, readerDesired(), testNow)
	if err != nil || report.Published || report.Generation != 1 {
		t.Fatalf("legacy identity metadata alone must not republish: %+v, %v", report, err)
	}
}

func TestPublishDesiredRepairsControllerReferenceWithoutGenerationBump(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.UID = types.UID("current-uid")
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	first, err := PublishDesired(ctx, c, cr, readerDesired(), testNow)
	if err != nil || !first.Published || first.Generation != 1 {
		t.Fatalf("first publish: report=%+v err=%v", first, err)
	}
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleReader)}
	if err := c.Get(ctx, key, cm); err != nil {
		t.Fatalf("read configmap: %v", err)
	}
	controller := true
	cm.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(),
		Kind:       "PgBouncerAurora",
		Name:       cr.Name,
		UID:        types.UID("stale-uid"),
		Controller: &controller,
	}}
	if err := c.Update(ctx, cm); err != nil {
		t.Fatalf("seed stale owner reference: %v", err)
	}

	repaired, err := PublishDesired(ctx, c, cr, readerDesired(), testNow.Add(time.Minute))
	if err != nil || repaired.Published || repaired.Generation != 1 {
		t.Fatalf("owner repair must not republish: report=%+v err=%v", repaired, err)
	}
	if err := c.Get(ctx, key, cm); err != nil {
		t.Fatalf("read repaired configmap: %v", err)
	}
	owner := metav1.GetControllerOf(cm)
	if owner == nil || owner.UID != cr.UID {
		t.Fatalf("configmap controller owner = %#v, want CR UID %q", owner, cr.UID)
	}
	parsed, err := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
	if err != nil || parsed.DesiredGeneration != 1 {
		t.Fatalf("owner repair changed desired generation: desired=%+v err=%v", parsed, err)
	}
	if got := publishedAt(t, c); !got.Equal(testNow) {
		t.Fatalf("owner repair reset publishedAt: got %v, want %v", got, testNow)
	}
}

func TestEnsureBaseWorkloadsCreatesFixedShape(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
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
	if service.Spec.Type != corev1.ServiceTypeClusterIP || service.Spec.ExternalTrafficPolicy != "" {
		t.Fatalf("ClusterIP service must not render externalTrafficPolicy: %#v", service.Spec)
	}
}

// The rendered Pod must actually be able to run: the ConfigMap name is passed
// (DESIRED_CONFIGMAP env), the two Secrets are MOUNTED (not env, so the agent
// reads them as files with no per-Pod API load), and the sidecar + pgbouncer
// share the Unix admin socket volume. No admin password env (mounted instead).
func TestRenderedSidecarWiring(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Spec.Secrets.Manager = "sample-manager"
	cr.Spec.Secrets.User = "sample-userlist"
	cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{
		"listen_port":      "32133",
		"unix_socket_dir":  "/run/pgbouncer-admin",
		"unix_socket_mode": "0777",
	}
	cr.Spec.Agent.ImagePullPolicy = corev1.PullAlways
	cr.Spec.Agent.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m")},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("ensure: %v", err)
	}
	dep := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-reader"}, dep); err != nil {
		t.Fatalf("reader deployment: %v", err)
	}
	spec := dep.Spec.Template.Spec

	container := func(name string) corev1.Container {
		for _, c := range append(append([]corev1.Container{}, spec.InitContainers...), spec.Containers...) {
			if c.Name == name {
				return c
			}
		}
		t.Fatalf("no %s container", name)
		return corev1.Container{}
	}
	mountPath := func(c corev1.Container, name string) string {
		for _, m := range c.VolumeMounts {
			if m.Name == name {
				return m.MountPath
			}
		}
		return ""
	}
	hasEnv := func(c corev1.Container, name string) bool {
		for _, e := range c.Env {
			if e.Name == name {
				return true
			}
		}
		return false
	}

	sidecar := container("agent")
	// DESIRED_CONFIGMAP is the ConfigMap name; the admin password is NOT an env
	// (read from the mounted Secret file instead).
	var configMap string
	for _, e := range sidecar.Env {
		if e.Name == "DESIRED_CONFIGMAP" {
			configMap = e.Value
		}
	}
	if configMap != "sample-reader" {
		t.Fatalf("DESIRED_CONFIGMAP = %q, want sample-reader", configMap)
	}
	if hasEnv(sidecar, "PGBOUNCER_ADMIN_PASSWORD") {
		t.Fatalf("admin password must come from the mounted Secret, not an env")
	}

	// Both Secrets are mounted (init + sidecar), and the socket is shared with
	// pgbouncer.
	for _, c := range []string{"agent-init", "agent"} {
		agentContainer := container(c)
		if len(agentContainer.Command) != 1 || agentContainer.Command[0] != "/agent" {
			t.Fatalf("%s command = %v, want /agent", c, agentContainer.Command)
		}
		if !slices.Contains(agentContainer.Args, "--admin-port=32133") {
			t.Fatalf("%s args = %v, want effective PgBouncer admin port", c, agentContainer.Args)
		}
		if !slices.Contains(agentContainer.Args, "--admin-socket-dir=/run/pgbouncer-admin") {
			t.Fatalf("%s args = %v, want effective PgBouncer admin socket dir", c, agentContainer.Args)
		}
		if !slices.Contains(agentContainer.Args, "--log-format=plain") {
			t.Fatalf("%s args = %v, want the shared plain log format", c, agentContainer.Args)
		}
		if agentContainer.ImagePullPolicy != corev1.PullAlways || agentContainer.Resources.Requests.Cpu().String() != "50m" {
			t.Fatalf("%s must use the shared agent image settings: %#v", c, agentContainer)
		}
		if agentContainer.SecurityContext == nil || agentContainer.SecurityContext.AllowPrivilegeEscalation == nil || *agentContainer.SecurityContext.AllowPrivilegeEscalation {
			t.Fatalf("%s must retain operator-owned security defaults: %#v", c, agentContainer.SecurityContext)
		}
		if got := mountPath(agentContainer, "manager-secret"); got != contract.SecretMountManager {
			t.Fatalf("%s manager secret mount = %q, want %q", c, got, contract.SecretMountManager)
		}
		if got := mountPath(agentContainer, "user-secret"); got != contract.SecretMountUser {
			t.Fatalf("%s user secret mount = %q, want %q", c, got, contract.SecretMountUser)
		}
	}
	if got := mountPath(sidecar, "socket"); got != "/run/pgbouncer-admin" {
		t.Fatalf("sidecar socket mount = %q, want /run/pgbouncer-admin", got)
	}
	if got := mountPath(container("pgbouncer"), "socket"); got != "/run/pgbouncer-admin" {
		t.Fatalf("pgbouncer socket mount = %q, want /run/pgbouncer-admin", got)
	}

	// The Secret volumes point at the CR's named Secrets.
	secretVol := func(name string) string {
		for _, v := range spec.Volumes {
			if v.Name == name && v.Secret != nil {
				return v.Secret.SecretName
			}
		}
		return ""
	}
	if secretVol("manager-secret") != "sample-manager" {
		t.Fatalf("manager volume = %q, want sample-manager", secretVol("manager-secret"))
	}
	if secretVol("user-secret") != "sample-userlist" {
		t.Fatalf("user volume = %q, want sample-userlist", secretVol("user-secret"))
	}
}

func TestEnsureBaseWorkloadsIsIdempotent(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	before := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, before); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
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

func TestEnsureBaseWorkloadsPatchesCRSpecOnce(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	readerReplicas := int32(4)
	cr.Spec.PgBouncer.Reader.Replicas = &readerReplicas
	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, targetWorkloadPlan(cr))
	})

	if patches != 1 {
		t.Fatalf("CR replica change caused %d Deployment patches, want 1", patches)
	}
	if got := strings.Count(output, "deployment render applied"); got != 1 {
		t.Fatalf("CR replica change emitted %d apply logs, want 1: %s", got, output)
	}
}

func TestEnsureBaseWorkloadsDoesNotRollbackAgentImageWithoutAuthority(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	for _, name := range []string{"sample-writer", "sample-reader"} {
		deployment := deploymentForTest(t, ctx, c, name)
		setContainerImage(deployment.Spec.Template.Spec.InitContainers, "agent-init", "agent:new")
		setContainerImage(deployment.Spec.Template.Spec.Containers, "agent", "agent:new")
		if err := c.Update(ctx, deployment); err != nil {
			t.Fatalf("seed newer agent image for %s: %v", name, err)
		}
	}

	readerReplicas := int32(4)
	cr.Spec.PgBouncer.Reader.Replicas = &readerReplicas
	stalePlan := targetWorkloadPlan(cr)
	stalePlan.Writer.SetAgentImages = false
	stalePlan.Reader.SetAgentImages = false
	if err := EnsureBaseWorkloads(ctx, c, cr, stalePlan); err != nil {
		t.Fatalf("reconcile stale workload plan: %v", err)
	}

	for _, name := range []string{"sample-writer", "sample-reader"} {
		deployment := deploymentForTest(t, ctx, c, name)
		images := map[string]string{}
		for _, container := range append(deployment.Spec.Template.Spec.InitContainers, deployment.Spec.Template.Spec.Containers...) {
			images[container.Name] = container.Image
		}
		if images["agent"] != "agent:new" || images["agent-init"] != "agent:new" {
			t.Fatalf("%s agent images = %#v, want both preserved at agent:new", name, images)
		}
	}
	if got := deploymentReplicas(deploymentForTest(t, ctx, c, "sample-reader").Spec.Replicas); got != 4 {
		t.Fatalf("reader replicas = %d, want 4", got)
	}
}

func TestEnsureBaseWorkloadsNeverOwnsExistingAgentImages(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	plan := targetWorkloadPlan(cr)
	plan.Writer = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	plan.Reader = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	if err := EnsureBaseWorkloads(ctx, c, cr, plan); err != nil {
		t.Fatalf("reconcile base workloads: %v", err)
	}

	if patches != 0 {
		t.Fatalf("base workload convergence patched %d existing Deployment images", patches)
	}
	for _, name := range []string{"sample-writer", "sample-reader"} {
		deployment := deploymentForTest(t, ctx, base, name)
		if got := containerForTest(t, deployment, "agent").Image; got != cr.Spec.Agent.Image {
			t.Fatalf("%s agent image = %q, want preserved %q", name, got, cr.Spec.Agent.Image)
		}
	}
}

func TestEnsureBaseWorkloadsDoesNotFightAuthorizedUpgradeWithStalePlan(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	upgrade := targetWorkloadPlan(cr)
	upgrade.Writer = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	upgrade.Reader = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	if err := PatchAgentImages(ctx, base, cr, upgrade); err != nil {
		t.Fatalf("apply authorized upgrade: %v", err)
	}

	stale := targetWorkloadPlan(cr)
	stale.Writer.SetAgentImages = false
	stale.Reader.SetAgentImages = false
	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, stale)
	})
	if patches != 0 || output != "" {
		t.Fatalf("stale ordinary plan fought the authorized image: patches=%d log=%q", patches, output)
	}
	for _, name := range []string{"sample-writer", "sample-reader"} {
		deployment := deploymentForTest(t, ctx, base, name)
		images := map[string]string{}
		for _, container := range append(deployment.Spec.Template.Spec.InitContainers, deployment.Spec.Template.Spec.Containers...) {
			images[container.Name] = container.Image
		}
		if images["agent"] != "agent:new" || images["agent-init"] != "agent:new" {
			t.Fatalf("%s agent images = %#v, want authorized agent:new", name, images)
		}
	}
}

func TestEnsureBaseWorkloadsDoesNotPatchAPIServerDeploymentDefaults(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	current := deploymentForTest(t, ctx, base, "sample-writer")
	applyDeploymentAPIDefaultsForComparison(current)
	if current.Spec.RevisionHistoryLimit == nil || current.Spec.Template.Spec.SecurityContext == nil {
		t.Fatal("API-server fixture did not materialize Deployment defaults")
	}
	if err := base.Update(ctx, current); err != nil {
		t.Fatalf("simulate API server defaults: %v", err)
	}

	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if deployment, ok := obj.(*appsv1.Deployment); ok && deployment.Name == "sample-writer" {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, targetWorkloadPlan(cr))
	})
	if patches != 0 || output != "" {
		t.Fatalf("API defaults must not cause a patch or apply log: patches=%d log=%q", patches, output)
	}
}

func TestEnsureBaseWorkloadsDoesNotLogServerMaterializedDeploymentFields(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Spec.PgBouncer.WorkloadSpec.ServiceAccountName = "pgbouncer-agent"
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	current := deploymentForTest(t, ctx, base, "sample-writer")
	current.Spec.Template.Spec.DeprecatedServiceAccount = current.Spec.Template.Spec.ServiceAccountName
	if err := base.Update(ctx, current); err != nil {
		t.Fatalf("simulate a server-materialized field: %v", err)
	}

	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, base, cr, targetWorkloadPlan(cr))
	})
	if strings.Contains(output, "deployment render applied") {
		t.Fatalf("server-materialized fields must not be reported as a CR render change: %s", output)
	}
}

func TestEnsureBaseWorkloadsIsIdempotentAgainstRealAPIServerDefaults(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("set KUBEBUILDER_ASSETS to Kubernetes 1.36.x envtest binaries")
	}
	testEnvironment := &envtest.Environment{
		CRDInstallOptions: envtest.CRDInstallOptions{
			Paths:              []string{"../../deploy/crd.yaml"},
			ErrorIfPathMissing: true,
		},
	}
	config, err := testEnvironment.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() {
		if err := testEnvironment.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})

	scheme := testScheme(t)
	base, err := client.NewWithWatch(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create envtest client: %v", err)
	}
	cr := sampleCR()
	cr.Spec.Discovery.ClusterName = "sample-cluster"
	cr.Spec.Discovery.EndpointDomain = "example.test"
	cr.Spec.Secrets.Manager = "sample-manager"
	cr.Spec.Secrets.User = "sample-user"
	if err := base.Create(context.Background(), cr); err != nil {
		t.Fatalf("create CR in envtest: %v", err)
	}
	if err := EnsureBaseWorkloads(context.Background(), base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure against API server: %v", err)
	}

	stored := deploymentForTest(t, context.Background(), base, "sample-writer")
	if stored.Spec.RevisionHistoryLimit == nil || stored.Spec.Template.Spec.SecurityContext == nil {
		t.Fatalf("API server did not materialize expected Deployment defaults: %+v", stored.Spec)
	}
	patches := 0
	counting := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, counting, cr, targetWorkloadPlan(cr))
	})
	if patches != 0 || output != "" {
		t.Fatalf("real API defaults caused a false patch/log: patches=%d log=%q", patches, output)
	}
}

func TestEnsureBaseWorkloadsRestoresExternalDriftWithoutRenderLog(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	current := deploymentForTest(t, ctx, base, "sample-writer")
	custom := int32(5)
	current.Spec.RevisionHistoryLimit = &custom
	if err := base.Update(ctx, current); err != nil {
		t.Fatalf("seed custom revisionHistoryLimit: %v", err)
	}

	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if deployment, ok := obj.(*appsv1.Deployment); ok && deployment.Name == "sample-writer" {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	firstOutput := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, targetWorkloadPlan(cr))
	})
	if patches != 1 || firstOutput != "" {
		t.Fatalf("external drift must be repaired without a CR render log: patches=%d log=%q", patches, firstOutput)
	}

	secondOutput := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, targetWorkloadPlan(cr))
	})
	if patches != 1 || secondOutput != "" {
		t.Fatalf("restored API default did not converge: patches=%d secondLog=%q", patches, secondOutput)
	}
}

func TestEnsureBaseWorkloadsDoesNotPersistComparisonDefaults(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	created := deploymentForTest(t, ctx, base, "sample-writer")
	if created.Spec.Template.Spec.PreemptionPolicy != nil {
		t.Fatalf("comparison default leaked into the created Pod template: %v", *created.Spec.Template.Spec.PreemptionPolicy)
	}

	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if deployment, ok := obj.(*appsv1.Deployment); ok && deployment.Name == "sample-writer" {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if patches != 0 {
		t.Fatalf("comparison defaults caused %d real Deployment patches", patches)
	}
	after := deploymentForTest(t, ctx, base, "sample-writer")
	if after.Spec.Template.Spec.PreemptionPolicy != nil {
		t.Fatalf("comparison default leaked after reconciliation: %v", *after.Spec.Template.Spec.PreemptionPolicy)
	}
}

func TestPatchAgentImagesPatchesDeploymentSpec(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	updates := 0
	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				updates++
				return apierrors.NewConflict(appsv1.Resource("deployments"), obj.GetName(), errors.New("status advanced"))
			}
			return inner.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				patches++
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})

	cr.Spec.Agent.Image = "agent:next"
	if err := PatchAgentImages(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("patch agent images: %v", err)
	}
	if updates != 0 || patches != 2 {
		t.Fatalf("deployment writes: updates=%d patches=%d, want updates=0 patches=2", updates, patches)
	}
	for _, name := range []string{"sample-writer", "sample-reader"} {
		deployment := deploymentForTest(t, ctx, c, name)
		if got := containerForTest(t, deployment, "agent").Image; got != "agent:next" {
			t.Fatalf("%s agent image = %q, want agent:next", name, got)
		}
	}
}

func TestEnsureBaseWorkloadsLogsCRRenderedDeploymentChangeOnly(t *testing.T) {
	cr := sampleCR()
	cr.Generation = 7
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(context.Background(), c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	readerReplicas := int32(4)
	cr.Spec.PgBouncer.Reader.Replicas = &readerReplicas
	output := captureApplyLogs(t, func(ctx context.Context) error {
		return EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr))
	})
	for _, want := range []string{
		"apply.workload",
		"[sample]",
		"deployment render applied",
		"deployment=sample-reader",
		"role=reader",
		"changedFields=spec.replicas",
		"replicas=3->4",
		"podTemplateChanged=false",
		"rolloutExpected=false",
		"specGeneration=7",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("workload log missing %q: %s", want, output)
		}
	}
	if strings.Contains(output, "deployment=sample-writer") {
		t.Fatalf("reader scale log must not report an unchanged writer: %s", output)
	}

	output = captureApplyLogs(t, func(ctx context.Context) error {
		return EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr))
	})
	if output != "" {
		t.Fatalf("unchanged render must stay silent: %s", output)
	}

	cr.Spec.Agent.Image = "agent:next"
	output = captureApplyLogs(t, func(ctx context.Context) error {
		return PatchAgentImages(ctx, c, cr, targetWorkloadPlan(cr))
	})
	if strings.Contains(output, "deployment render applied") {
		t.Fatalf("agent image-only patches already belong to upgrade logs: %s", output)
	}
}

func captureApplyLogs(t *testing.T, run func(context.Context) error) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create log pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = writer
	logger := logging.New(logging.FormatPlain, false).WithName("runtime.reconcile").WithValues("cr", "sample")
	os.Stderr = previous

	runErr := run(log.IntoContext(context.Background(), logger))
	if err := writer.Close(); err != nil {
		t.Fatalf("close log writer: %v", err)
	}
	raw, readErr := io.ReadAll(reader)
	if err := reader.Close(); err != nil {
		t.Fatalf("close log reader: %v", err)
	}
	if runErr != nil {
		t.Fatalf("run with captured logs: %v", runErr)
	}
	if readErr != nil {
		t.Fatalf("read captured logs: %v", readErr)
	}
	return string(raw)
}

func TestEnsureBaseWorkloadsIgnoresDeploymentRevisionAnnotation(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}

	deployment := &appsv1.Deployment{}
	key := types.NamespacedName{Namespace: "default", Name: "sample-writer"}
	if err := c.Get(ctx, key, deployment); err != nil {
		t.Fatalf("read: %v", err)
	}
	if deployment.Annotations == nil {
		deployment.Annotations = map[string]string{}
	}
	deployment.Annotations[deploymentRevisionAnnotation] = "1"
	if err := c.Update(ctx, deployment); err != nil {
		t.Fatalf("simulate deployment controller annotation: %v", err)
	}
	before := deployment.ResourceVersion

	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if err := c.Get(ctx, key, deployment); err != nil {
		t.Fatalf("read after ensure: %v", err)
	}
	if deployment.ResourceVersion != before {
		t.Fatalf("controller-owned revision annotation must not trigger an update")
	}
	if deployment.Annotations[deploymentRevisionAnnotation] != "1" {
		t.Fatalf("controller-owned revision annotation was not preserved")
	}
}

func TestEnsureBaseWorkloadsRepairsControllerOwnerReferences(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.UID = types.UID("current-uid")
	minAvailable := intstr.FromInt(1)
	cr.Spec.PgBouncer.PodDisruptionBudget = &v1alpha1.PodDisruptionBudgetSpec{MinAvailable: &minAvailable}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	plan := targetWorkloadPlan(cr)
	if err := EnsureBaseWorkloads(ctx, c, cr, plan); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	deployment := &appsv1.Deployment{}
	service := &corev1.Service{}
	pdb := &policyv1.PodDisruptionBudget{}
	workloadKey := types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleWriter)}
	pdbKey := types.NamespacedName{Namespace: cr.Namespace, Name: pdbName(cr, contract.RoleWriter)}
	for _, target := range []struct {
		key    types.NamespacedName
		object client.Object
	}{
		{workloadKey, deployment},
		{workloadKey, service},
		{pdbKey, pdb},
	} {
		if err := c.Get(ctx, target.key, target.object); err != nil {
			t.Fatalf("read %T: %v", target.object, err)
		}
	}
	deployment.OwnerReferences = nil
	if err := c.Update(ctx, deployment); err != nil {
		t.Fatalf("clear deployment owner: %v", err)
	}
	controller := true
	service.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(),
		Kind:       "PgBouncerAurora",
		Name:       cr.Name,
		UID:        types.UID("stale-uid"),
		Controller: &controller,
	}}
	if err := c.Update(ctx, service); err != nil {
		t.Fatalf("seed stale service owner: %v", err)
	}
	pdb.OwnerReferences = nil
	if err := c.Update(ctx, pdb); err != nil {
		t.Fatalf("clear PDB owner: %v", err)
	}

	var deploymentPatch string
	c = interceptor.NewClient(c, interceptor.Funcs{
		Patch: func(ctx context.Context, inner client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if deployment, ok := obj.(*appsv1.Deployment); ok && deployment.Name == workloadKey.Name {
				data, err := patch.Data(obj)
				if err != nil {
					return err
				}
				deploymentPatch = string(data)
			}
			return inner.Patch(ctx, obj, patch, opts...)
		},
	})
	output := captureApplyLogs(t, func(logCtx context.Context) error {
		return EnsureBaseWorkloads(logCtx, c, cr, plan)
	})
	if strings.Contains(output, "deployment render applied") {
		t.Fatalf("owner repair must not be reported as a CR render change: %s", output)
	}
	if strings.Contains(deploymentPatch, `"spec"`) {
		t.Fatalf("owner repair patch included a Deployment spec mutation: %s", deploymentPatch)
	}
	for _, target := range []struct {
		key    types.NamespacedName
		object client.Object
	}{
		{workloadKey, &appsv1.Deployment{}},
		{workloadKey, &corev1.Service{}},
		{pdbKey, &policyv1.PodDisruptionBudget{}},
	} {
		if err := c.Get(ctx, target.key, target.object); err != nil {
			t.Fatalf("read repaired %T: %v", target.object, err)
		}
		owner := metav1.GetControllerOf(target.object)
		if owner == nil || owner.UID != cr.UID {
			t.Fatalf("%T controller owner = %#v, want CR UID %q", target.object, owner, cr.UID)
		}
	}
}

func TestEnsureBaseWorkloadsRejectsForeignControllerOwner(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	plan := targetWorkloadPlan(cr)
	if err := EnsureBaseWorkloads(ctx, c, cr, plan); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	deployment := &appsv1.Deployment{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr, contract.RoleWriter)}
	if err := c.Get(ctx, key, deployment); err != nil {
		t.Fatalf("read deployment: %v", err)
	}
	controller := true
	deployment.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "other.example/v1",
		Kind:       "OtherController",
		Name:       "foreign",
		UID:        types.UID("foreign-uid"),
		Controller: &controller,
	}}
	if err := c.Update(ctx, deployment); err != nil {
		t.Fatalf("seed foreign owner: %v", err)
	}
	if err := EnsureBaseWorkloads(ctx, c, cr, plan); err == nil {
		t.Fatal("foreign controller owner must not be overwritten")
	}
}

func TestPatchAgentImagesOnlyPatchesAgentContainers(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	reader := &appsv1.Deployment{}
	key := types.NamespacedName{Namespace: "default", Name: "sample-reader"}
	if err := c.Get(ctx, key, reader); err != nil {
		t.Fatalf("read reader: %v", err)
	}
	for i := range reader.Spec.Template.Spec.Containers {
		if reader.Spec.Template.Spec.Containers[i].Name == "pgbouncer" {
			reader.Spec.Template.Spec.Containers[i].Image = "pgbouncer:unrelated-drift"
		}
	}
	if err := c.Update(ctx, reader); err != nil {
		t.Fatalf("seed unrelated drift: %v", err)
	}

	upgrade := targetWorkloadPlan(cr)
	upgrade.Writer = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	upgrade.Reader = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	if err := PatchAgentImages(ctx, c, cr, upgrade); err != nil {
		t.Fatalf("agent-only update: %v", err)
	}
	if err := c.Get(ctx, key, reader); err != nil {
		t.Fatalf("read updated reader: %v", err)
	}

	images := map[string]string{}
	for _, container := range append(reader.Spec.Template.Spec.InitContainers, reader.Spec.Template.Spec.Containers...) {
		images[container.Name] = container.Image
	}
	if images["agent-init"] != "agent:new" || images["agent"] != "agent:new" {
		t.Fatalf("agent images = %#v", images)
	}
	if images["pgbouncer"] != "pgbouncer:unrelated-drift" {
		t.Fatalf("agent-only path rewrote unrelated container: %#v", images)
	}
}

func TestPatchAgentImagesReadsOnlyAuthorizedRole(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, base, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("create workloads: %v", err)
	}

	reads := map[string]int{}
	c := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*appsv1.Deployment); ok {
				reads[key.Name]++
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	plan := targetWorkloadPlan(cr)
	plan.Writer.SetAgentImages = false
	plan.Reader = control.RoleWorkloadIntent{AgentInitImage: "agent:new", AgentSidecarImage: "agent:new", SetAgentImages: true}
	if err := PatchAgentImages(ctx, c, cr, plan); err != nil {
		t.Fatalf("patch reader image: %v", err)
	}

	if reads["sample-writer"] != 0 || reads["sample-reader"] != 1 {
		t.Fatalf("Deployment reads = %#v, want only sample-reader once", reads)
	}
}

// A fast tick (100ms inside a window) re-derives the same projection over
// and over: an unchanged status must not turn into an API write storm.
func TestSaveAppliedStatusSkipsUnchangedProjection(t *testing.T) {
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
	if err := SaveAppliedStatus(context.Background(), c, cr, projected, PublishReport{Generation: 1}, PublishReport{Generation: 1}); err != nil {
		t.Fatalf("first write: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, stored); err != nil {
		t.Fatalf("get: %v", err)
	}
	version := stored.ResourceVersion

	if err := SaveAppliedStatus(context.Background(), c, cr, projected, PublishReport{Generation: 1}, PublishReport{Generation: 1}); err != nil {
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

func TestSaveAppliedStatusPreservesOperatorClaim(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	claimedAt := metav1.NewTime(time.Unix(1752300000, 0))
	cr.Status.OperatorClaim = v1alpha1.OperatorClaimStatus{
		OperatorID: "default/operator-a",
		LeaseName:  "pgba-claim-sample",
		ClaimedAt:  &claimedAt,
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	projected := v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{Confidence: "Confirmed", Writer: "db-1"},
	}
	if err := SaveAppliedStatus(ctx, c, cr, projected, PublishReport{}, PublishReport{}); err != nil {
		t.Fatalf("write status: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, stored); err != nil {
		t.Fatalf("read status: %v", err)
	}
	if stored.Status.OperatorClaim.OperatorID != "default/operator-a" ||
		stored.Status.OperatorClaim.LeaseName != "pgba-claim-sample" ||
		stored.Status.OperatorClaim.ClaimedAt == nil ||
		!stored.Status.OperatorClaim.ClaimedAt.Time.Equal(claimedAt.Time) {
		t.Fatalf("full status write erased operator claim: %+v", stored.Status.OperatorClaim)
	}
}

func TestSaveAppliedStatusPreservesFreshControlCheckpoint(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Status.Topology.LastDiscovery.Writer = "fresh-discovery"
	cr.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{
		"fresh-reader": {Phase: v1alpha1.HealthHealthy},
	}
	cr.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		DeploymentIdentifier: "bgd-fresh",
		Source:               "fresh-source.example",
	}
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	staleReport := v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{
			Writer:        "display-writer",
			LastDiscovery: v1alpha1.DiscoveryStatus{Writer: "stale-discovery"},
		},
		BlueGreen: v1alpha1.BlueGreenStatus{
			Phase:                v1alpha1.BlueGreenPrepared,
			DeploymentIdentifier: "bgd-stale",
			Source:               "stale-source.example",
		},
	}
	if err := SaveAppliedStatus(ctx, c, cr, staleReport, PublishReport{}, PublishReport{}); err != nil {
		t.Fatalf("save applied status: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read saved status: %v", err)
	}
	if stored.Status.Topology.Writer != "display-writer" || stored.Status.BlueGreen.Phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("report-owned display fields were not saved: %+v", stored.Status)
	}
	if stored.Status.Topology.LastDiscovery.Writer != "fresh-discovery" ||
		stored.Status.Topology.Health["fresh-reader"].Phase != v1alpha1.HealthHealthy ||
		stored.Status.BlueGreen.DeploymentIdentifier != "bgd-fresh" ||
		stored.Status.BlueGreen.Source != "fresh-source.example" {
		t.Fatalf("applied status overwrote fresh checkpoint fields: %+v", stored.Status)
	}
}

func TestStatusWritersRejectSameNameReplacement(t *testing.T) {
	ctx := context.Background()
	observed := sampleCR()
	observed.UID = types.UID("old-uid")

	newClient := func() client.Client {
		current := sampleCR()
		current.UID = types.UID("new-uid")
		return fake.NewClientBuilder().
			WithScheme(testScheme(t)).
			WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
			WithObjects(current).
			Build()
	}
	wantReplacementError := func(t *testing.T, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "replaced during reconcile") {
			t.Fatalf("replacement must be rejected, got %v", err)
		}
	}

	t.Run("rds cache", func(t *testing.T) {
		_, err := SaveRDSCache(ctx, newClient(), observed, observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess,
			Writer:  "db-1",
		})
		wantReplacementError(t, err)
	})
	t.Run("checkpoint", func(t *testing.T) {
		err := SaveControlCheckpoint(ctx, newClient(), observed, control.ControlCheckpoint{})
		wantReplacementError(t, err)
	})
	t.Run("final status", func(t *testing.T) {
		err := SaveAppliedStatus(ctx, newClient(), observed, v1alpha1.PgBouncerAuroraStatus{}, PublishReport{}, PublishReport{})
		wantReplacementError(t, err)
	})
	t.Run("operator claim", func(t *testing.T) {
		err := SaveOperatorClaim(ctx, newClient(), observed, v1alpha1.OperatorClaimStatus{OperatorID: "operator-a"})
		wantReplacementError(t, err)
	})
}

func TestRDSCacheAndAppliedStatusSavesPreserveEachOther(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	first := observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess,
		Writer:  "db-1",
		Instances: map[string]observe.RDSInstance{
			"db-1": {DBI: "db-ONE", Endpoint: "db-1.rds", Port: 5432},
		},
	}
	if _, err := SaveRDSCache(ctx, c, cr, first); err != nil {
		t.Fatalf("write first rds cache: %v", err)
	}

	projected := v1alpha1.PgBouncerAuroraStatus{
		Topology: v1alpha1.TopologyStatus{Confidence: "Confirmed", Writer: "db-1"},
	}
	if err := SaveAppliedStatus(ctx, c, cr, projected, PublishReport{}, PublishReport{}); err != nil {
		t.Fatalf("write full status after cache: %v", err)
	}

	stored := &v1alpha1.PgBouncerAurora{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("read after full status: %v", err)
	}
	if stored.Status.Topology.Writer != "db-1" || stored.Status.RDS.ClusterWriter != "db-1" ||
		stored.Status.RDS.Instances["db-1"].DBI != "db-ONE" {
		t.Fatalf("full status write erased rds cache: %+v", stored.Status)
	}

	second := observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess,
		Writer:  "db-2",
		Instances: map[string]observe.RDSInstance{
			"db-2": {DBI: "db-TWO", Endpoint: "db-2.rds", Port: 5432},
		},
	}
	if _, err := SaveRDSCache(ctx, c, stored, second); err != nil {
		t.Fatalf("write second rds cache: %v", err)
	}
	if err := c.Get(ctx, key, stored); err != nil {
		t.Fatalf("read after cache patch: %v", err)
	}
	if stored.Status.Topology.Writer != "db-1" || stored.Status.RDS.ClusterWriter != "db-2" ||
		stored.Status.RDS.Instances["db-2"].DBI != "db-TWO" {
		t.Fatalf("cache patch erased full status: %+v", stored.Status)
	}
}

func TestSaveControlCheckpointRetriesConflictAndPreservesConcurrentRDS(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	patches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, inner client.Client, subresource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			patches++
			if patches == 1 {
				concurrent := &v1alpha1.PgBouncerAurora{}
				if err := base.Get(ctx, client.ObjectKeyFromObject(cr), concurrent); err != nil {
					return err
				}
				concurrent.Status.RDS.ClusterWriter = "db-concurrent"
				if err := base.Status().Update(ctx, concurrent); err != nil {
					return err
				}
				return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("pgbouncerauroras").GroupResource(), obj.GetName(), errors.New("concurrent status write"))
			}
			return inner.SubResource(subresource).Patch(ctx, obj, patch, opts...)
		},
	})

	checkpoint := control.ControlCheckpoint{
		LastDiscovery: v1alpha1.DiscoveryStatus{Writer: "db-checkpoint"},
	}
	if err := SaveControlCheckpoint(ctx, c, cr, checkpoint); err != nil {
		t.Fatalf("save checkpoint after conflict: %v", err)
	}
	if patches != 2 {
		t.Fatalf("status patch attempts = %d, want 2", patches)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := base.Get(ctx, client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read saved status: %v", err)
	}
	if stored.Status.Topology.LastDiscovery.Writer != "db-checkpoint" || stored.Status.RDS.ClusterWriter != "db-concurrent" {
		t.Fatalf("retry lost an owned status field: %+v", stored.Status)
	}
}

// An unparsable existing payload must not send the generation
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

// An old ConfigMap at generation N with no annotation gets the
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

func TestSamePayloadTreatsContractVersionAsWireMeaning(t *testing.T) {
	previous := readerDesired()
	previous.ContractVersion = 1
	next := previous
	next.ContractVersion = 2

	if samePayload(previous, next) {
		t.Fatal("a contract dialect change must publish a new generation")
	}
}

// ReclaimPods must guard each delete with a UID precondition so the real API
// server refuses to delete a same-name Pod that was already replaced. The
// fake client does not enforce preconditions, so this
// asserts our code passes the right option; the enforcement is the API's.
func TestReclaimPodsUIDPrecondition(t *testing.T) {
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	var captured *types.UID
	deletes := 0
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Delete: func(_ context.Context, _ client.WithWatch, _ client.Object, opts ...client.DeleteOption) error {
			deletes++
			do := &client.DeleteOptions{}
			do.ApplyOptions(opts)
			captured = nil
			if do.Preconditions != nil {
				captured = do.Preconditions.UID
			}
			return nil // assert the option only; do not actually delete
		},
	})

	// A target with a UID must delete with a matching UID precondition.
	if err := ReclaimPods(context.Background(), c, cr,
		[]control.ReclaimTarget{{Name: "sample-writer-0", UID: "live-uid"}}); err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if deletes != 1 {
		t.Fatalf("expected exactly one delete, got %d", deletes)
	}
	if captured == nil || *captured != types.UID("live-uid") {
		t.Fatalf("delete must carry a UID precondition matching the target, got %v", captured)
	}

	// A target without a UID sets no precondition (nothing to guard against).
	if err := ReclaimPods(context.Background(), c, cr,
		[]control.ReclaimTarget{{Name: "no-uid"}}); err != nil {
		t.Fatalf("reclaim no-uid: %v", err)
	}
	if captured != nil {
		t.Fatalf("a target without a UID must not set a precondition, got %v", captured)
	}
}

func TestEnsureBaseWorkloadsMergesRoleTemplatesAndPDB(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	minReady := int32(7)
	revisionHistory := int32(4)
	minAvailable := intstr.FromInt(1)
	cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"listen_port": "7432"}
	cr.Spec.PgBouncer.WorkloadSpec = v1alpha1.WorkloadSpec{
		Replicas:             int32Ptr(2),
		MinReadySeconds:      &minReady,
		RevisionHistoryLimit: &revisionHistory,
		DeploymentMetadata: v1alpha1.TemplateMetadataSpec{
			Labels: map[string]string{"team": "database"},
		},
		PodMetadata: v1alpha1.TemplateMetadataSpec{
			Annotations: map[string]string{"example.com/common": "true"},
		},
		NodeSelector:     map[string]string{"topology.kubernetes.io/zone": "ap-northeast-2a"},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "private-registry"}},
		Volumes:          []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		ExtraInitContainers: []corev1.Container{{
			Name:         "prepare",
			Image:        "tool:test",
			VolumeMounts: []corev1.VolumeMount{{Name: "scratch", MountPath: "/scratch"}},
		}},
		Sidecars: []corev1.Container{{
			Name:         "metrics",
			Image:        "metrics:test",
			VolumeMounts: []corev1.VolumeMount{{Name: "scratch", MountPath: "/scratch"}},
		}},
		Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}},
		Env:       []corev1.EnvVar{{Name: "LOG_LEVEL", Value: "info"}},
		VolumeMounts: []corev1.VolumeMount{{
			Name: "scratch", MountPath: "/var/lib/pgbouncer-scratch",
		}},
		PodDisruptionBudget: &v1alpha1.PodDisruptionBudgetSpec{MinAvailable: &minAvailable},
	}
	readerReplicas := int32(4)
	readerServicePort := int32(15432)
	maxUnavailable := intstr.FromInt(1)
	cr.Spec.PgBouncer.Reader = v1alpha1.RoleOverrideSpec{
		Replicas: &readerReplicas,
		PodMetadata: v1alpha1.TemplateMetadataSpec{
			Labels: map[string]string{"traffic": "read"},
		},
		NodeSelector: map[string]string{"workload": "reader"},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")},
		},
		PodDisruptionBudget: &v1alpha1.PodDisruptionBudgetSpec{MaxUnavailable: &maxUnavailable},
	}
	cr.Spec.Services.Reader.Port = &readerServicePort
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("ensure workloads: %v", err)
	}

	writer := deploymentForTest(t, ctx, c, "sample-writer")
	reader := deploymentForTest(t, ctx, c, "sample-reader")
	if *writer.Spec.Replicas != 2 || *reader.Spec.Replicas != 4 {
		t.Fatalf("role replicas = writer:%d reader:%d", *writer.Spec.Replicas, *reader.Spec.Replicas)
	}
	if writer.Spec.MinReadySeconds != 7 || writer.Spec.RevisionHistoryLimit == nil || *writer.Spec.RevisionHistoryLimit != 4 {
		t.Fatalf("deployment rollout fields not rendered: %+v", writer.Spec)
	}
	if writer.Labels["team"] != "database" || reader.Spec.Template.Labels["traffic"] != "read" {
		t.Fatalf("role template metadata did not merge: writer=%#v reader=%#v", writer.Labels, reader.Spec.Template.Labels)
	}
	if writer.Spec.Template.Spec.NodeSelector["topology.kubernetes.io/zone"] != "ap-northeast-2a" {
		t.Fatalf("common pod scheduling fields missing: %#v", writer.Spec.Template.Spec.NodeSelector)
	}
	if reader.Spec.Template.Spec.NodeSelector["topology.kubernetes.io/zone"] != "ap-northeast-2a" || reader.Spec.Template.Spec.NodeSelector["workload"] != "reader" {
		t.Fatalf("reader placement override did not merge: %#v", reader.Spec.Template.Spec.NodeSelector)
	}
	if len(writer.Spec.Template.Spec.InitContainers) != 2 || writer.Spec.Template.Spec.InitContainers[0].Name != "prepare" || writer.Spec.Template.Spec.InitContainers[1].Name != "agent-init" {
		t.Fatalf("extra init container ordering = %#v", writer.Spec.Template.Spec.InitContainers)
	}
	if got := containerForTest(t, reader, "pgbouncer"); got.Ports[0].ContainerPort != 7432 || got.Resources.Requests.Cpu().String() != "250m" {
		t.Fatalf("reader PgBouncer template = %#v", got)
	}
	if len(reader.Spec.Template.Spec.Containers) != 3 || reader.Spec.Template.Spec.Containers[2].Name != "metrics" {
		t.Fatalf("sidecar ordering = %#v", reader.Spec.Template.Spec.Containers)
	}

	readerService := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-reader"}, readerService); err != nil {
		t.Fatalf("reader service: %v", err)
	}
	if readerService.Spec.Ports[0].Port != 15432 || readerService.Spec.Ports[0].TargetPort.String() != "pgbouncer" {
		t.Fatalf("reader service port must remain independent from listen_port: %#v", readerService.Spec.Ports[0])
	}

	for _, name := range []string{"sample-writer-pdb", "sample-reader-pdb"} {
		pdb := &policyv1.PodDisruptionBudget{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, pdb); err != nil {
			t.Fatalf("pdb %s: %v", name, err)
		}
		if name == "sample-writer-pdb" && (pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntValue() != 1) {
			t.Fatalf("writer pdb = %#v", pdb.Spec)
		}
		if name == "sample-reader-pdb" && (pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 || pdb.Spec.MinAvailable != nil) {
			t.Fatalf("reader pdb override = %#v", pdb.Spec)
		}
	}
}

func TestEnsureBaseWorkloadsRendersFullServiceTemplate(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	port := int32(15432)
	nodePort := int32(30432)
	healthCheckNodePort := int32(30555)
	timeout := int32(120)
	loadBalancerClass := "example.internal/lb"
	ttl := int64(60)
	allocateNodePorts := false
	internalPolicy := corev1.ServiceInternalTrafficPolicyCluster
	ipFamilyPolicy := corev1.IPFamilyPolicySingleStack
	cr.Spec.Services.Writer = v1alpha1.ServiceSpec{
		Labels:                        map[string]string{"networking": "managed"},
		Annotations:                   map[string]string{"service.beta.kubernetes.io/example": "enabled"},
		Type:                          corev1.ServiceTypeLoadBalancer,
		Port:                          &port,
		AppProtocol:                   stringPtr("postgresql"),
		NodePort:                      &nodePort,
		SessionAffinity:               corev1.ServiceAffinityClientIP,
		SessionAffinityConfig:         &corev1.SessionAffinityConfig{ClientIP: &corev1.ClientIPConfig{TimeoutSeconds: &timeout}},
		InternalTrafficPolicy:         &internalPolicy,
		ExternalTrafficPolicy:         corev1.ServiceExternalTrafficPolicyLocal,
		LoadBalancerClass:             &loadBalancerClass,
		LoadBalancerSourceRanges:      []string{"10.0.0.0/8"},
		AllocateLoadBalancerNodePorts: &allocateNodePorts,
		HealthCheckNodePort:           &healthCheckNodePort,
		ExternalIPs:                   []string{"192.0.2.10"},
		IPFamilyPolicy:                &ipFamilyPolicy,
		IPFamilies:                    []corev1.IPFamily{corev1.IPv4Protocol},
		ExternalDNS: &v1alpha1.ExternalDNSSpec{
			Hostnames: []string{"writer.example.test", "writer-alt.example.test"},
			Target:    "lb.example.test",
			TTL:       &ttl,
		},
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("ensure workloads: %v", err)
	}
	service := &corev1.Service{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "sample-writer"}, service); err != nil {
		t.Fatalf("writer service: %v", err)
	}
	if service.Spec.Type != corev1.ServiceTypeLoadBalancer || service.Spec.Ports[0].Port != 15432 || service.Spec.Ports[0].NodePort != 30432 {
		t.Fatalf("service type/port template = %#v", service.Spec)
	}
	if service.Spec.Ports[0].AppProtocol == nil || *service.Spec.Ports[0].AppProtocol != "postgresql" {
		t.Fatalf("app protocol = %#v", service.Spec.Ports[0])
	}
	if service.Spec.LoadBalancerClass == nil || *service.Spec.LoadBalancerClass != loadBalancerClass || service.Spec.HealthCheckNodePort != healthCheckNodePort {
		t.Fatalf("load balancer settings = %#v", service.Spec)
	}
	if service.Labels["networking"] != "managed" || service.Annotations[externalDNSHostnameAnnotation] != "writer-alt.example.test,writer.example.test" || service.Annotations[externalDNSTTLAnnotation] != "60" {
		t.Fatalf("service metadata = labels:%#v annotations:%#v", service.Labels, service.Annotations)
	}
	if service.Spec.Selector[LabelCluster] != "sample" || service.Spec.Selector[LabelRole] != contract.RoleWriter || len(service.Spec.Selector) != 2 {
		t.Fatalf("service selector must stay fixed: %#v", service.Spec.Selector)
	}
}

func TestEnsureBaseWorkloadsPreflightRejectsConflictsWithoutWrites(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Spec.PgBouncer.Volumes = []corev1.Volume{{Name: "config"}}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()

	err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr))
	if err == nil || !strings.Contains(err.Error(), "operator-owned") {
		t.Fatalf("reserved volume error = %v", err)
	}
	for _, name := range []string{"sample-writer", "sample-reader"} {
		for _, object := range []client.Object{&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}} {
			if err := c.Get(ctx, client.ObjectKeyFromObject(object), object); !apierrors.IsNotFound(err) {
				t.Fatalf("invalid bundle must not write %T/%s: %v", object, name, err)
			}
		}
	}
}

func TestEnsureBaseWorkloadsRejectsInvalidPgBouncerConfigBeforeWrites(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*v1alpha1.PgBouncerAurora)
		wantErr string
	}{
		{
			name: "operator-owned auth file",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"auth_file": "/tmp/users"}
			},
			wantErr: "operator-owned",
		},
		{
			name: "operator-owned database host",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Config.Databases = map[string]map[string]string{"*": {"host": "other.example"}}
			},
			wantErr: "operator-owned",
		},
		{
			name: "role runtime override",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Reader.Config.PgBouncer = map[string]string{"listen_port": "7432"}
			},
			wantErr: "common-only",
		},
		{
			name: "socket overlaps config mount",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"unix_socket_dir": "/etc/pgbouncer/socket"}
			},
			wantErr: "overlaps operator-owned path",
		},
		{
			name: "restrictive socket with unknown identities",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"unix_socket_mode": "0770"}
			},
			wantErr: "shared writable runAsUser/runAsGroup",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cr := sampleCR()
			tc.mutate(cr)
			c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
			err := EnsureBaseWorkloads(context.Background(), c, cr, targetWorkloadPlan(cr))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
			}
			writer := &appsv1.Deployment{}
			err = c.Get(context.Background(), types.NamespacedName{Namespace: cr.Namespace, Name: "sample-writer"}, writer)
			if !apierrors.IsNotFound(err) {
				t.Fatalf("invalid config wrote a deployment: %v", err)
			}
		})
	}
}

func TestEnsureBaseWorkloadsAllowsRestrictiveSocketForSharedUID(t *testing.T) {
	cr := sampleCR()
	uid := int64(1000)
	cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"unix_socket_mode": "0700"}
	cr.Spec.PgBouncer.PodSecurityContext = &corev1.PodSecurityContext{RunAsUser: &uid}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(context.Background(), c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("shared UID should satisfy restrictive socket mode: %v", err)
	}
}

func TestApplyRejectsInvalidConfigBeforeCheckpoint(t *testing.T) {
	cr := sampleCR()
	cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{"auth_file": "/tmp/users"}
	decision := control.Decision{
		Reader: control.RoleTarget{Publish: true, Desired: readerDesired()},
		Report: cr.Status,
	}
	decision.Report.Failover.Phase = v1alpha1.FailoverDetected
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(cr).WithObjects(cr).Build()

	result, err := Apply(context.Background(), c, cr, decision)
	if err == nil || !strings.Contains(err.Error(), "operator-owned") {
		t.Fatalf("invalid config error = %v", err)
	}
	if result.CheckpointSaved {
		t.Fatal("preflight failure reported a saved checkpoint")
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read CR: %v", err)
	}
	if stored.Status.Failover.Phase != "" {
		t.Fatalf("preflight failure wrote checkpoint status: %+v", stored.Status.Failover)
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: cr.Namespace, Name: "sample-writer"}, cm); !apierrors.IsNotFound(err) {
		t.Fatalf("preflight failure wrote desired ConfigMap: %v", err)
	}
}

func TestSaveControlCheckpointStoresRecoveryPhases(t *testing.T) {
	cr := sampleCR()
	cr.Status.Failover.Phase = v1alpha1.FailoverStable
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenSettling
	checkpoint := control.ControlCheckpoint{}
	checkpoint.Failover = v1alpha1.FailoverStatus{
		Phase:             v1alpha1.FailoverSwitching,
		OldWriter:         "db-0",
		NewWriter:         "db-1",
		OldWriterDeleting: true,
	}
	checkpoint.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase:               v1alpha1.BlueGreenCompleted,
		Source:              "db-0.example",
		CommittedCoordinate: "db-0-green.example",
	}
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithStatusSubresource(cr).WithObjects(cr).Build()

	if err := SaveControlCheckpoint(context.Background(), c, cr, checkpoint); err != nil {
		t.Fatalf("write checkpoint: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read CR: %v", err)
	}
	if stored.Status.Failover.Phase != v1alpha1.FailoverSwitching {
		t.Fatalf("failover recovery phase = %s, want %s", stored.Status.Failover.Phase, v1alpha1.FailoverSwitching)
	}
	if stored.Status.BlueGreen.Phase != v1alpha1.BlueGreenCompleted {
		t.Fatalf("blue/green recovery phase = %s, want %s", stored.Status.BlueGreen.Phase, v1alpha1.BlueGreenCompleted)
	}
	if stored.Status.Failover.NewWriter != "db-1" || !stored.Status.Failover.OldWriterDeleting ||
		stored.Status.BlueGreen.CommittedCoordinate != "db-0-green.example" {
		t.Fatalf("checkpoint dropped durable command facts: failover=%+v blueGreen=%+v", stored.Status.Failover, stored.Status.BlueGreen)
	}
}

func TestApplyCheckpointFailureEmitsNoDecisionEvents(t *testing.T) {
	ctx, observedLogs := applyLogContext()
	cr := sampleCR()
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("injected checkpoint failure")
		},
	})
	writerDesired := readerDesired()
	writerDesired.Role = contract.RoleWriter
	decision := control.Decision{
		Checkpoint: control.ControlCheckpoint{BlueGreen: v1alpha1.BlueGreenStatus{Phase: v1alpha1.BlueGreenConfirmed}},
		Report:     cr.Status,
		Writer:     control.RoleTarget{Publish: true, Desired: writerDesired},
		CheckpointEvents: []logging.Event{{
			Summary: "phase changed: Prepared -> Confirmed",
		}},
		Events: []logging.Event{{Summary: "applied projection changed"}},
	}

	result, err := Apply(ctx, c, cr, decision)
	if err == nil || !strings.Contains(err.Error(), "injected checkpoint failure") {
		t.Fatalf("apply error = %v", err)
	}
	if result.CheckpointSaved {
		t.Fatal("checkpoint failure reported a saved checkpoint")
	}
	if entries := observedLogs.All(); len(entries) != 0 {
		t.Fatalf("checkpoint failure emitted events: %#v", entries)
	}
}

func TestApplyPublishFailureKeepsFailoverRecoveryPhase(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Status.Failover.Phase = v1alpha1.FailoverStable
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if configMap, ok := obj.(*corev1.ConfigMap); ok && configMap.Name == "sample-writer" {
				return errors.New("injected writer publish failure")
			}
			return inner.Create(ctx, obj, opts...)
		},
	})
	checkpoint := control.ControlCheckpoint{
		Failover: v1alpha1.FailoverStatus{
			Phase:     v1alpha1.FailoverSwitching,
			OldWriter: "db-0",
			NewWriter: "db-1",
		},
	}
	report := cr.Status
	report.Failover = checkpoint.Failover
	writerDesired := readerDesired()
	writerDesired.Role = contract.RoleWriter
	writerDesired.BackendHosts = []string{"db-1.example"}
	decision := control.Decision{
		Checkpoint: checkpoint,
		Report:     report,
		Writer:     control.RoleTarget{Publish: true, Desired: writerDesired},
	}

	result, err := Apply(ctx, c, cr, decision)
	if err == nil || !strings.Contains(err.Error(), "injected writer publish failure") {
		t.Fatalf("apply error = %v", err)
	}
	if !result.CheckpointSaved {
		t.Fatal("publish failure lost the saved checkpoint boundary")
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := base.Get(ctx, client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read checkpointed CR: %v", err)
	}
	if stored.Status.Failover.Phase != v1alpha1.FailoverSwitching {
		t.Fatalf("failed apply lost failover recovery phase: %s", stored.Status.Failover.Phase)
	}
	if stored.Status.Failover.OldWriter != "db-0" || stored.Status.Failover.NewWriter != "db-1" {
		t.Fatalf("failed apply lost durable checkpoint: %+v", stored.Status.Failover)
	}
}

func TestApplyPublishFailureKeepsBlueGreenRecoveryPhase(t *testing.T) {
	ctx, observedLogs := applyLogContext()
	cr := sampleCR()
	cr.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase:                v1alpha1.BlueGreenConfirmed,
		DeploymentIdentifier: "bgd-test-1",
		Source:               "db-0.example",
	}
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if configMap, ok := obj.(*corev1.ConfigMap); ok && configMap.Name == "sample-writer" {
				return errors.New("injected writer publish failure")
			}
			return inner.Create(ctx, obj, opts...)
		},
	})
	checkpoint := control.ControlCheckpoint{
		BlueGreen: v1alpha1.BlueGreenStatus{
			Phase:                v1alpha1.BlueGreenSwitchingResume,
			DeploymentIdentifier: "bgd-test-1",
			Source:               "db-0.example",
			CommittedCoordinate:  "192.0.2.10",
		},
	}
	report := cr.Status
	report.BlueGreen = checkpoint.BlueGreen
	writerDesired := readerDesired()
	writerDesired.Role = contract.RoleWriter
	writerDesired.BackendHosts = []string{"192.0.2.10"}
	writerDesired.ApplyMode = contract.ApplyModeSwitch
	decision := control.Decision{
		Checkpoint: checkpoint,
		Report:     report,
		Writer:     control.RoleTarget{Publish: true, Desired: writerDesired},
		CheckpointEvents: []logging.Event{{
			Summary: "phase changed: Confirmed -> SwitchingResume",
		}},
		Events: []logging.Event{{Summary: "applied projection changed"}},
	}

	result, err := Apply(ctx, c, cr, decision)
	if err == nil || !strings.Contains(err.Error(), "injected writer publish failure") {
		t.Fatalf("apply error = %v", err)
	}
	if !result.CheckpointSaved {
		t.Fatal("publish failure lost the saved checkpoint boundary")
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := base.Get(ctx, client.ObjectKeyFromObject(cr), stored); err != nil {
		t.Fatalf("read checkpointed CR: %v", err)
	}
	if stored.Status.BlueGreen.Phase != v1alpha1.BlueGreenSwitchingResume {
		t.Fatalf("failed apply recovery phase = %s, want %s", stored.Status.BlueGreen.Phase, v1alpha1.BlueGreenSwitchingResume)
	}
	if stored.Status.BlueGreen.Source != "db-0.example" ||
		stored.Status.BlueGreen.CommittedCoordinate != "192.0.2.10" {
		t.Fatalf("failed apply lost durable checkpoint: %+v", stored.Status.BlueGreen)
	}
	entries := observedLogs.All()
	if phaseIndex := applyLogMessageIndex(entries, "phase changed: Confirmed -> SwitchingResume"); phaseIndex < 0 {
		t.Fatalf("publish failure lost the checkpoint phase event: %#v", entries)
	}
	if routingIndex := applyLogMessageIndex(entries, "desired routing published"); routingIndex >= 0 {
		t.Fatalf("failed publish emitted routing at index %d: %#v", routingIndex, entries)
	}
	if appliedIndex := applyLogMessageIndex(entries, "applied projection changed"); appliedIndex >= 0 {
		t.Fatalf("failed publish emitted final projection at index %d: %#v", appliedIndex, entries)
	}
}

func TestApplyStatusFailureEmitsOnlyCompletedBoundaries(t *testing.T) {
	ctx, observedLogs := applyLogContext()
	cr := sampleCR()
	base := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	statusPatches := 0
	c := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, inner client.Client, subresource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			statusPatches++
			if statusPatches == 2 {
				return errors.New("injected applied status failure")
			}
			return inner.SubResource(subresource).Patch(ctx, obj, patch, opts...)
		},
	})
	checkpoint := control.ControlCheckpoint{
		BlueGreen: v1alpha1.BlueGreenStatus{
			Phase:                v1alpha1.BlueGreenSwitchingResume,
			DeploymentIdentifier: "bgd-test-1",
			CommittedCoordinate:  "192.0.2.10",
		},
	}
	report := cr.Status
	report.BlueGreen = checkpoint.BlueGreen
	report.Topology.Writer = "db-1"
	writerDesired := readerDesired()
	writerDesired.Role = contract.RoleWriter
	writerDesired.BackendHosts = []string{"192.0.2.10"}
	writerDesired.ApplyMode = contract.ApplyModeSwitch
	decision := control.Decision{
		Checkpoint: checkpoint,
		Report:     report,
		Writer:     control.RoleTarget{Publish: true, Desired: writerDesired},
		CheckpointEvents: []logging.Event{{
			Summary: "phase changed: Confirmed -> SwitchingResume",
		}},
		Events: []logging.Event{{Summary: "applied projection changed"}},
	}

	result, err := Apply(ctx, c, cr, decision)
	if err == nil || !strings.Contains(err.Error(), "injected applied status failure") {
		t.Fatalf("apply error = %v", err)
	}
	if !result.CheckpointSaved {
		t.Fatal("status failure lost the saved checkpoint boundary")
	}
	entries := observedLogs.All()
	phaseIndex := applyLogMessageIndex(entries, "phase changed: Confirmed -> SwitchingResume")
	routingIndex := applyLogMessageIndex(entries, "desired routing published")
	if phaseIndex < 0 || routingIndex < 0 || phaseIndex >= routingIndex {
		t.Fatalf("completed boundary order = %#v, want phase before routing", entries)
	}
	if appliedIndex := applyLogMessageIndex(entries, "applied projection changed"); appliedIndex >= 0 {
		t.Fatalf("failed final status emitted projection at index %d: %#v", appliedIndex, entries)
	}
}

func TestEnsureBaseWorkloadsRejectsUnsafeDeploymentAndServiceTemplates(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1alpha1.PgBouncerAurora)
	}{
		{
			name: "recreate strategy",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.PgBouncer.Strategy = &appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
			},
		},
		{
			name: "external name service",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.Services.Writer.Type = corev1.ServiceTypeExternalName
			},
		},
		{
			name: "external traffic policy on cluster ip",
			mutate: func(cr *v1alpha1.PgBouncerAurora) {
				cr.Spec.Services.Writer.ExternalTrafficPolicy = corev1.ServiceExternalTrafficPolicyCluster
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cr := sampleCR()
			tc.mutate(cr)
			c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
			if err := EnsureBaseWorkloads(context.Background(), c, cr, targetWorkloadPlan(cr)); err == nil {
				t.Fatal("invalid template must fail before writes")
			}
			writer := &appsv1.Deployment{}
			err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-writer"}, writer)
			if !apierrors.IsNotFound(err) {
				t.Fatalf("invalid template wrote a deployment: %v", err)
			}
		})
	}
}

func TestEnsureBaseWorkloadsPreservesAllocatedServiceFields(t *testing.T) {
	ctx := context.Background()
	cr := sampleCR()
	cr.Spec.Services.Writer.Type = corev1.ServiceTypeNodePort
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cr).Build()
	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	service := &corev1.Service{}
	key := types.NamespacedName{Namespace: "default", Name: "sample-writer"}
	if err := c.Get(ctx, key, service); err != nil {
		t.Fatalf("get service: %v", err)
	}
	service.Spec.ClusterIP = "10.96.1.12"
	service.Spec.ClusterIPs = []string{"10.96.1.12"}
	service.Spec.Ports[0].NodePort = 30432
	if err := c.Update(ctx, service); err != nil {
		t.Fatalf("seed allocated fields: %v", err)
	}

	if err := EnsureBaseWorkloads(ctx, c, cr, targetWorkloadPlan(cr)); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if err := c.Get(ctx, key, service); err != nil {
		t.Fatalf("get updated service: %v", err)
	}
	if service.Spec.ClusterIP != "10.96.1.12" || service.Spec.Ports[0].NodePort != 30432 {
		t.Fatalf("allocated service fields were lost: %#v", service.Spec)
	}
}

func deploymentForTest(t *testing.T, ctx context.Context, c client.Client, name string) *appsv1.Deployment {
	t.Helper()
	deployment := &appsv1.Deployment{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, deployment); err != nil {
		t.Fatalf("get deployment %s: %v", name, err)
	}
	return deployment
}

func containerForTest(t *testing.T, deployment *appsv1.Deployment, name string) corev1.Container {
	t.Helper()
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name == name {
			return container
		}
	}
	t.Fatalf("container %s not found", name)
	return corev1.Container{}
}

func int32Ptr(value int32) *int32 {
	return &value
}

func stringPtr(value string) *string {
	return &value
}
