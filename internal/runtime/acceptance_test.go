// The runtime acceptance boundary exercises the real asynchronous observation
// pump. Scenario policy belongs to control tests; these tests prove that a
// completed collector event crosses Capture -> Decide -> checkpoint -> Ack.
package runtime

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func acceptanceScheme(t *testing.T) *runtime.Scheme {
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

func acceptanceCR() *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default", UID: types.UID("uid-sample")},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Discovery: v1alpha1.DiscoverySpec{
				ClusterName: "sample-cluster", EndpointDomain: "example", Port: 5432,
			},
			Agent:          v1alpha1.AgentSpec{Image: "agent:test"},
			TopologyPolicy: v1alpha1.TopologyPolicySpec{HealthyThreshold: 1, HealthyAfterSeconds: 1},
			PgBouncer: v1alpha1.PgBouncerSpec{
				Image:  "pgbouncer:test",
				Config: v1alpha1.PgBouncerConfigSpec{PgBouncer: map[string]string{"pool_mode": "transaction"}},
				Reader: v1alpha1.RoleOverrideSpec{Config: v1alpha1.PgBouncerConfigSpec{
					Databases: map[string]map[string]string{"*": {"load_balance_hosts": "round-robin"}},
				}},
			},
		},
	}
}

type acceptanceClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *acceptanceClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

type acceptanceWorld struct {
	mu sync.Mutex

	discovery observe.DiscoveryObservation
	direct    map[string]observe.HostCheck
	immediate observe.RDSObservation

	immediateCalls  int
	immediateScopes []observe.RDSImmediateScope
}

func steadyAcceptanceWorld() *acceptanceWorld {
	return &acceptanceWorld{
		discovery: observe.DiscoveryObservation{
			Ran: true, Writer: "db-1", Readers: []string{"db-0", "db-2"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"},
			Port:      5432,
		},
		direct: map[string]observe.HostCheck{
			"db-1": {Reachable: true, Identity: "db-1"},
			"db-0": {Reachable: true, Identity: "db-0", ReadOnly: true, InRecovery: true},
			"db-2": {Reachable: true, Identity: "db-2", ReadOnly: true, InRecovery: true},
		},
	}
}

func (w *acceptanceWorld) sourceDiscovery(context.Context, *v1alpha1.PgBouncerAurora) observe.DiscoveryObservation {
	w.mu.Lock()
	defer w.mu.Unlock()
	result := w.discovery
	result.Readers = append([]string(nil), result.Readers...)
	result.Endpoints = cloneStringMap(result.Endpoints)
	return result
}

func (w *acceptanceWorld) directCheck(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription observe.DirectSubscription) observe.HostCheck {
	w.mu.Lock()
	defer w.mu.Unlock()
	if check, ok := w.direct[subscription.Key.Member]; ok {
		return check
	}
	return observe.HostCheck{Err: "unobserved scripted endpoint"}
}

func (w *acceptanceWorld) ObserveImmediate(_ context.Context, _ *v1alpha1.PgBouncerAurora, scope observe.RDSImmediateScope) observe.RDSObservation {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.immediateCalls++
	w.immediateScopes = append(w.immediateScopes, scope)
	result := w.immediate
	result.Immediate = true
	result.ImmediateScope = scope
	return result
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

type acceptanceHarness struct {
	t           *testing.T
	clock       *acceptanceClock
	world       *acceptanceWorld
	client      client.WithWatch
	coordinator *observe.ObservationCoordinator
	scheduler   *Scheduler
	reconciler  *Reconciler
	request     ctrl.Request
}

func newAcceptanceHarness(t *testing.T, cr *v1alpha1.PgBouncerAurora, world *acceptanceWorld) *acceptanceHarness {
	t.Helper()
	clock := &acceptanceClock{now: time.Unix(1_752_300_000, 0)}
	base := fake.NewClientBuilder().
		WithScheme(acceptanceScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	scheduler := &Scheduler{Client: base, Now: clock.Now}
	coordinator := observe.NewObservationCoordinator(observe.CoordinatorOptions{
		DirectWorkers:           8,
		SQLWorkers:              3,
		MonitorInterval:         time.Hour,
		DiscoveryInterval:       time.Hour,
		Clock:                   clock.Now,
		EventSink:               scheduler.OfferObservation,
		DirectExecutor:          world.directCheck,
		SourceDiscoveryExecutor: world.sourceDiscovery,
	})
	scheduler.Coordinator = coordinator
	reconciler := &Reconciler{
		Client: base,
		Observer: observe.Observer{
			Client: base, Coordinator: coordinator, RDS: world, ImmediateTriggers: scheduler,
			Now: clock.Now, DiscoveryInterval: 3 * time.Second, MonitorInterval: time.Hour,
		},
		Scheduler: scheduler,
	}
	h := &acceptanceHarness{
		t: t, clock: clock, world: world, client: base, coordinator: coordinator,
		scheduler: scheduler, reconciler: reconciler,
		request: ctrl.Request{NamespacedName: types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- coordinator.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("coordinator stopped with error: %v", err)
		}
	})
	return h
}

// reconcileOnce is exactly one production pump pass. It never drains events.
func (h *acceptanceHarness) reconcileOnce(step string) error {
	h.t.Helper()
	_, err := h.reconciler.Reconcile(context.Background(), h.request)
	if err != nil {
		return errors.New(step + ": " + err.Error())
	}
	return nil
}

// awaitEvent consumes exactly one coordinator completion wake.
func (h *acceptanceHarness) awaitEvent(step string) {
	h.t.Helper()
	select {
	case event := <-h.scheduler.channel():
		if event.Object.GetNamespace() != h.request.Namespace || event.Object.GetName() != h.request.Name {
			h.t.Fatalf("%s event = %s/%s, want %s", step, event.Object.GetNamespace(), event.Object.GetName(), h.request.NamespacedName)
		}
	case <-time.After(time.Second):
		h.t.Fatalf("%s timed out waiting for coordinator event", step)
	}
}

// collectAndReconcile maps one completed collector event to one pump pass.
func (h *acceptanceHarness) collectAndReconcile(step string) error {
	h.t.Helper()
	h.awaitEvent(step)
	return h.reconcileOnce(step)
}

func (h *acceptanceHarness) status() v1alpha1.PgBouncerAuroraStatus {
	h.t.Helper()
	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.client.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		h.t.Fatalf("read CR: %v", err)
	}
	return cr.Status
}

func (h *acceptanceHarness) desired(role string) (contract.Desired, bool) {
	h.t.Helper()
	cm := &corev1.ConfigMap{}
	if err := h.client.Get(context.Background(), types.NamespacedName{Namespace: h.request.Namespace, Name: h.request.Name + "-" + role}, cm); err != nil {
		return contract.Desired{}, false
	}
	desired, err := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
	if err != nil {
		h.t.Fatalf("parse %s desired: %v", role, err)
	}
	return desired, true
}

// bootstrapSteady spells out the asynchronous initial sequence. The source
// discovery event is checkpointed before a later watch registers direct work.
func (h *acceptanceHarness) bootstrapSteady() {
	h.t.Helper()
	if err := h.reconcileOnce("register source plan"); err != nil {
		h.t.Fatal(err)
	}
	if err := h.collectAndReconcile("checkpoint source discovery"); err != nil {
		h.t.Fatal(err)
	}
	if err := h.reconcileOnce("register direct plan"); err != nil {
		h.t.Fatal(err)
	}
	for _, step := range []string{"direct event 1", "direct event 2", "direct event 3"} {
		if err := h.collectAndReconcile(step); err != nil {
			h.t.Fatal(err)
		}
	}
}

func TestAcceptanceColdBootstrapConsumesCoordinatorEvents(t *testing.T) {
	h := newAcceptanceHarness(t, acceptanceCR(), steadyAcceptanceWorld())
	h.bootstrapSteady()

	writer, ok := h.desired(contract.RoleWriter)
	if !ok || !reflect.DeepEqual(writer.BackendHosts, []string{"db-1.example"}) || writer.DesiredGeneration != 1 {
		t.Fatalf("writer desired = %+v, exists=%t", writer, ok)
	}
	reader, ok := h.desired(contract.RoleReader)
	if !ok || !reflect.DeepEqual(reader.BackendHosts, []string{"db-1.example"}) || reader.DesiredGeneration != 1 {
		t.Fatalf("reader desired = %+v, exists=%t", reader, ok)
	}
	status := h.status()
	if status.Topology.Writer != "db-1" || status.Topology.Confidence != "Confirmed" ||
		status.Topology.Health["db-1"].Phase != v1alpha1.HealthUnknown ||
		status.Fallback.Phase != v1alpha1.FallbackActive {
		t.Fatalf("steady status = %+v", status.Topology)
	}
}

func TestAcceptanceCheckpointFailureReplaysCapturedEdge(t *testing.T) {
	world := steadyAcceptanceWorld()
	h := newAcceptanceHarness(t, acceptanceCR(), world)
	h.bootstrapSteady()

	world.mu.Lock()
	world.direct["db-1"] = observe.HostCheck{Err: "connection refused"}
	world.mu.Unlock()
	now := h.clock.Now()
	h.coordinator.Arm(types.UID("uid-sample"), observe.ObservationRequest{
		Discovery: observe.ObservationLaneRequest{NotBefore: now},
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now}, Scope: observe.MonitorScopeFull,
		},
	})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		capture := h.coordinator.Capture(types.UID("uid-sample"), now)
		for _, edge := range capture.DirectEdges {
			if edge.Key.Member == "db-1" && edge.Check.Err != "" {
				goto captured
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("writer failure edge was not captured")

captured:
	h.awaitEvent("checkpoint failure")
	base := h.reconciler.applyClient()
	live, ok := base.(client.WithWatch)
	if !ok {
		t.Fatal("acceptance client does not implement watch")
	}
	h.reconciler.ApplyClient = interceptor.NewClient(live, interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return errors.New("injected checkpoint failure")
		},
	})
	if err := h.reconcileOnce("checkpoint failure"); err == nil || !strings.Contains(err.Error(), "injected checkpoint failure") {
		t.Fatalf("checkpoint failure = %v", err)
	}
	beforeRetry := h.coordinator.Capture(types.UID("uid-sample"), now)
	if len(beforeRetry.DirectEdges) == 0 {
		t.Fatal("checkpoint failure acknowledged the pending edge")
	}
	h.reconciler.ApplyClient = live
	if err := h.reconcileOnce("controller retry"); err != nil {
		t.Fatal(err)
	}
	if after := h.coordinator.Capture(types.UID("uid-sample"), now); len(after.DirectEdges) != 0 {
		t.Fatalf("successful checkpoint did not ack replayed edges: %#v", after.DirectEdges)
	}
}

func TestAcceptanceImmediateRDSRefinesOnlyFinalDecision(t *testing.T) {
	now := time.Unix(1_752_300_000, 0)
	cr := acceptanceCR()
	observedAt := metav1.NewTime(now)
	failingSince := metav1.NewTime(now.Add(-time.Minute))
	unsupported := false
	cr.Status.Topology = v1alpha1.TopologyStatus{
		Confidence: "Confirmed", Writer: "db-1", Readers: []string{"db-0"},
		LastDiscovery: v1alpha1.DiscoveryStatus{
			Writer: "db-1", Readers: []string{"db-0"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example"}, Port: 5432, ObservedAt: &observedAt,
		},
		Health: map[string]v1alpha1.InstanceHealthStatus{
			"db-1": {Phase: v1alpha1.HealthHealthy, FailureStreak: 2, FailingSince: &failingSince, LastObservedAt: &observedAt},
			"db-0": {Phase: v1alpha1.HealthHealthy, RecoveryStreak: 1, LastObservedAt: &observedAt},
		},
	}
	cr.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase: v1alpha1.BlueGreenPrepared, DeploymentIdentifier: "bgd-immediate",
		MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-immediate", Supported: &unsupported,
		},
		TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
			DeploymentIdentifier: "bgd-immediate", Writer: "db-1-green",
			Endpoints: map[string]string{"db-1-green": "db-1-green.example"}, Port: 5432, ObservedAt: &observedAt,
		},
	}
	cr.Status.RDS.BluegreenRefreshedAt = &observedAt
	cr.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
		Exists: true, DeploymentIdentifier: "bgd-immediate", Status: "AVAILABLE",
		TargetWriterEndpoint: "db-1-green.example", TargetPort: 5432,
		TargetInventory: map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{"db-1-green": {Status: "available"}},
	}
	world := steadyAcceptanceWorld()
	world.immediate = observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess, ObservedAt: now,
		BlueGreen: observe.BlueGreenObservation{
			Checked: true, Exists: true, DeploymentIdentifier: "bgd-immediate", Status: "SWITCHOVER_IN_PROGRESS",
			TargetWriter: "db-1-green", TargetWriterEndpoint: "db-1-green.example", TargetPort: 5432,
			TargetMembers: map[string]observe.RDSInstance{"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, Status: "available"}},
		},
	}
	h := newAcceptanceHarness(t, cr, world)
	h.bootstrapSteady()
	stored := &v1alpha1.PgBouncerAurora{}
	if err := h.client.Get(context.Background(), h.request.NamespacedName, stored); err != nil {
		t.Fatal(err)
	}
	stored.Status.Topology.Health["db-1"] = v1alpha1.InstanceHealthStatus{
		Phase: v1alpha1.HealthHealthy, FailureStreak: 2, FailingSince: &failingSince, LastObservedAt: &observedAt,
	}
	if err := h.client.Status().Update(context.Background(), stored); err != nil {
		t.Fatal(err)
	}
	world.mu.Lock()
	world.direct["db-1"] = observe.HostCheck{Err: "connection refused"}
	world.mu.Unlock()
	h.coordinator.Arm(types.UID("uid-sample"), observe.ObservationRequest{Monitor: observe.MonitorLaneRequest{
		ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now}, Scope: observe.MonitorScopeFull,
	}})
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		capture := h.coordinator.Capture(types.UID("uid-sample"), now)
		for _, edge := range capture.DirectEdges {
			if edge.Key.Member == "db-1" && edge.Check.Err != "" {
				h.awaitEvent("same-pass immediate")
				if err := h.reconcileOnce("same-pass immediate"); err != nil {
					t.Fatal(err)
				}
				goto observed
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("writer failure edge was not captured")

observed:
	world.mu.Lock()
	calls := world.immediateCalls
	scopes := append([]observe.RDSImmediateScope(nil), world.immediateScopes...)
	world.mu.Unlock()
	if calls != 1 || !reflect.DeepEqual(scopes, []observe.RDSImmediateScope{observe.RDSImmediateBlueGreen}) {
		t.Fatalf("immediate calls=%d scopes=%v", calls, scopes)
	}
	if phase := h.status().BlueGreen.Phase; phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("final decision phase = %s, want Confirmed", phase)
	}
	if writer, published := h.desired(contract.RoleWriter); !published ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"db-1.example"}) {
		t.Fatalf("Confirmed pass changed routing before the next reconcile: %+v, exists=%t", writer, published)
	}
}
