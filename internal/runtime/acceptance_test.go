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

func acceptanceCheckpointedCR() *v1alpha1.PgBouncerAurora {
	cr := acceptanceCR()
	observedAt := metav1.NewTime(time.Unix(1_752_300_000, 0))
	cr.Status.Topology = v1alpha1.TopologyStatus{
		Confidence: "Confirmed", Writer: "db-1", Readers: []string{"db-0", "db-2"},
		LastDiscovery: v1alpha1.DiscoveryStatus{
			Writer: "db-1", Readers: []string{"db-0", "db-2"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"},
			Port:      5432, ObservedAt: &observedAt,
		},
	}
	return cr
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

	discovery  observe.DiscoveryObservation
	direct     map[string]observe.HostCheck
	directGate map[string]<-chan struct{}
	immediate  observe.RDSObservation

	immediateCalls  int
	immediateScopes []observe.RDSImmediateScope
}

func steadyAcceptanceWorld() *acceptanceWorld {
	return &acceptanceWorld{
		discovery: observe.DiscoveryObservation{
			Ran: true, Writer: "db-1", Readers: []string{"db-0", "db-2"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"},
			Port:      5432, Endpoint: "sample-cluster.cluster-example", ServerIdentity: "db-1",
		},
		direct: map[string]observe.HostCheck{
			"db-1": {Reachable: true, Identity: "db-1", Address: "192.0.2.11", Port: 5432},
			"db-0": {Reachable: true, Identity: "db-0", Address: "192.0.2.10", Port: 5432, ReadOnly: true, InRecovery: true},
			"db-2": {Reachable: true, Identity: "db-2", Address: "192.0.2.12", Port: 5432, ReadOnly: true, InRecovery: true},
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

func (w *acceptanceWorld) directCheck(ctx context.Context, _ *v1alpha1.PgBouncerAurora, subscription observe.DirectSubscription) observe.HostCheck {
	w.mu.Lock()
	gate := w.directGate[subscription.Key.Member]
	w.mu.Unlock()
	if gate != nil {
		select {
		case <-ctx.Done():
			return observe.HostCheck{Err: ctx.Err().Error()}
		case <-gate:
		}
	}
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

func newAcceptanceHarness(t *testing.T, cr *v1alpha1.PgBouncerAurora, world *acceptanceWorld, objects ...client.Object) *acceptanceHarness {
	t.Helper()
	clock := &acceptanceClock{now: time.Unix(1_752_300_000, 0)}
	objects = append([]client.Object{cr}, objects...)
	base := fake.NewClientBuilder().
		WithScheme(acceptanceScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(objects...).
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

func acceptanceDesiredConfigMap(t *testing.T, cr *v1alpha1.PgBouncerAurora, role string, hosts []string) *corev1.ConfigMap {
	t.Helper()
	raw, err := contract.EncodeDesired(contract.Desired{
		DesiredGeneration: 1,
		Role:              role,
		BackendHosts:      append([]string(nil), hosts...),
		BackendPort:       cr.Spec.Discovery.Port,
		ApplyMode:         contract.ApplyModeReload,
	})
	if err != nil {
		t.Fatalf("encode %s desired: %v", role, err)
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: cr.Name + "-" + role},
		Data:       map[string]string{contract.DesiredKey: string(raw)},
	}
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

func (h *acceptanceHarness) awaitCapture(step string, ready func(observe.ObservationCapture) bool) observe.ObservationCapture {
	h.t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		capture := h.coordinator.Capture(types.UID("uid-sample"), h.clock.Now())
		if ready(capture) {
			return capture
		}
		time.Sleep(time.Millisecond)
	}
	h.t.Fatalf("%s timed out waiting for coordinator capture", step)
	return observe.ObservationCapture{}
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

func TestAcceptanceColdBootstrapCheckpointsDiscovery(t *testing.T) {
	h := newAcceptanceHarness(t, acceptanceCR(), steadyAcceptanceWorld())
	if err := h.reconcileOnce("register source discovery"); err != nil {
		t.Fatal(err)
	}
	var checkpointed observe.ObservationCapture
	for attempt := 1; attempt <= 3; attempt++ {
		capture := h.awaitCapture("source discovery", func(capture observe.ObservationCapture) bool {
			return capture.Discovery != nil && capture.Discovery.Writer == "db-1"
		})
		h.awaitEvent("source discovery")
		if err := h.reconcileOnce("checkpoint source discovery"); err != nil {
			t.Fatal(err)
		}
		if h.status().Topology.LastDiscovery.Writer == "db-1" {
			checkpointed = capture
			break
		}
	}
	if checkpointed.Token.DiscoveryAttempt == 0 {
		t.Fatal("source discovery did not reach a durable checkpoint")
	}
	after := h.coordinator.Capture(types.UID("uid-sample"), h.clock.Now())
	if after.Token.DiscoveryAttempt == checkpointed.Token.DiscoveryAttempt {
		t.Fatal("checkpointed source discovery replayed after ack")
	}
	status := h.status()
	if status.Topology.LastDiscovery.Writer != "db-1" || status.Topology.Writer != "db-1" ||
		len(status.Topology.LastDiscovery.Endpoints) != 3 {
		t.Fatalf("source discovery checkpoint = %+v", status.Topology)
	}
}

func TestAcceptanceCoalescedDirectBatchCrossesRuntimePump(t *testing.T) {
	h := newAcceptanceHarness(t, acceptanceCheckpointedCR(), steadyAcceptanceWorld())
	if err := h.reconcileOnce("register direct plan"); err != nil {
		t.Fatal(err)
	}
	var checkpointed observe.ObservationCapture
	for attempt := 1; attempt <= 3; attempt++ {
		capture := h.awaitCapture("coalesced direct batch", func(capture observe.ObservationCapture) bool {
			return len(capture.DirectEdges) >= 3 && capture.Discovery != nil
		})
		h.awaitEvent("coalesced direct batch")
		if err := h.reconcileOnce("checkpoint coalesced direct batch"); err != nil {
			t.Fatal(err)
		}
		if len(h.status().Topology.Health) > 0 {
			checkpointed = capture
			break
		}
	}
	if checkpointed.Token.DirectHighWatermark == 0 {
		t.Fatal("coalesced direct batch did not reach a durable checkpoint")
	}
	for _, edge := range h.coordinator.Capture(types.UID("uid-sample"), h.clock.Now()).DirectEdges {
		if edge.Sequence <= checkpointed.Token.DirectHighWatermark {
			t.Fatalf("checkpointed direct edge replayed after ack: %#v", edge)
		}
	}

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
	world.mu.Lock()
	world.direct["db-1"] = observe.HostCheck{Err: "connection refused"}
	world.mu.Unlock()
	h := newAcceptanceHarness(t, acceptanceCheckpointedCR(), world)
	if err := h.reconcileOnce("register direct plan"); err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now()
	h.awaitCapture("writer failure", func(capture observe.ObservationCapture) bool {
		for _, edge := range capture.DirectEdges {
			if edge.Key.Member == "db-1" && edge.Check.Err != "" {
				return true
			}
		}
		return false
	})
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

func TestAcceptanceSuspectedImmediateAdvancesOnePhasePerReconcile(t *testing.T) {
	now := time.Unix(1_752_300_000, 0)
	cr := acceptanceCR()
	observedAt := metav1.NewTime(now)
	unsupported := false
	cr.Status.Topology = v1alpha1.TopologyStatus{
		Confidence: "Confirmed", Writer: "db-1", Readers: []string{"db-0"},
		LastDiscovery: v1alpha1.DiscoveryStatus{
			Writer: "db-1", Readers: []string{"db-0"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example"}, Port: 5432, ObservedAt: &observedAt,
		},
		Health: map[string]v1alpha1.InstanceHealthStatus{
			"db-1": {Phase: v1alpha1.HealthHealthy, RecoveryStreak: 1, LastObservedAt: &observedAt},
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
		Coordinates: &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
			{
				DeploymentIdentifier: "bgd-immediate", Lane: v1alpha1.BlueGreenLaneSource,
				ObservedLabel: "db-1", Endpoint: "db-1.example", Address: "192.0.2.11", Port: 5432,
				ActiveCoordinate: "192.0.2.11", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
				Reachable: true, IdentityVerified: true, AddressVerified: true,
			},
			{
				DeploymentIdentifier: "bgd-immediate", Lane: v1alpha1.BlueGreenLaneTarget,
				ObservedLabel: "db-1-green", Endpoint: "db-1-green.example", Address: "198.51.100.11", Port: 5432,
				ActiveCoordinate: "198.51.100.11", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
				Reachable: true, IdentityVerified: true, AddressVerified: true, ReadOnly: true,
			},
		}},
	}
	cr.Status.RDS.BluegreenRefreshedAt = &observedAt
	cr.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
		Exists: true, DeploymentIdentifier: "bgd-immediate", Status: "AVAILABLE",
		TargetWriterEndpoint: "db-1-green.example", TargetPort: 5432,
		TargetInventory: map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{"db-1-green": {Status: "available"}},
	}
	world := steadyAcceptanceWorld()
	world.direct["db-1"] = observe.HostCheck{
		Reachable: true, Identity: "db-1", Address: "192.0.2.11", Port: 5432, ReadOnly: true,
	}
	world.direct["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green", Address: "198.51.100.11", Port: 5432, ReadOnly: true,
	}
	world.immediate = observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess, ObservedAt: now,
		BlueGreen: observe.BlueGreenObservation{
			Checked: true, Exists: true, DeploymentIdentifier: "bgd-immediate", Status: "SWITCHOVER_IN_PROGRESS",
			TargetWriter: "db-1-green", TargetWriterEndpoint: "db-1-green.example", TargetPort: 5432,
			TargetMembers: map[string]observe.RDSInstance{"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, Status: "available"}},
		},
	}
	h := newAcceptanceHarness(t, cr, world,
		acceptanceDesiredConfigMap(t, cr, contract.RoleWriter, []string{"db-1.example"}),
		acceptanceDesiredConfigMap(t, cr, contract.RoleReader, []string{"db-0.example"}),
	)
	if err := h.reconcileOnce("register prepared direct plan"); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 4; attempt++ {
		h.awaitCapture("physical Source lock", func(capture observe.ObservationCapture) bool {
			for _, edge := range capture.DirectEdges {
				if edge.Key.Member == "db-1" && edge.Check.Reachable && edge.Check.ReadOnly && !edge.Check.InRecovery {
					return true
				}
			}
			return false
		})
		h.awaitEvent("physical Source lock")
		if err := h.reconcileOnce("checkpoint Suspected and observe immediate"); err != nil {
			t.Fatal(err)
		}
		if h.status().BlueGreen.Phase == v1alpha1.BlueGreenSuspected {
			break
		}
	}
	world.mu.Lock()
	calls := world.immediateCalls
	scopes := append([]observe.RDSImmediateScope(nil), world.immediateScopes...)
	world.mu.Unlock()
	if calls != 1 || !reflect.DeepEqual(scopes, []observe.RDSImmediateScope{observe.RDSImmediateBlueGreen}) {
		t.Fatalf("immediate calls=%d scopes=%v", calls, scopes)
	}
	if phase := h.status().BlueGreen.Phase; phase != v1alpha1.BlueGreenSuspected {
		t.Fatalf("same-pass immediate skipped Suspected: phase=%s", phase)
	}
	if writer, published := h.desired(contract.RoleWriter); !published || writer.DesiredGeneration != 1 ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"db-1.example"}) {
		t.Fatalf("Suspected changed routing: %+v, exists=%t", writer, published)
	}

	if err := h.reconcileOnce("consume cached immediate into Confirmed"); err != nil {
		t.Fatal(err)
	}
	if phase := h.status().BlueGreen.Phase; phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("cached immediate phase = %s, want Confirmed", phase)
	}
	if writer, published := h.desired(contract.RoleWriter); !published || writer.DesiredGeneration != 1 ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"db-1.example"}) {
		t.Fatalf("Confirmed changed routing: %+v, exists=%t", writer, published)
	}

	if err := h.reconcileOnce("publish HOLD from Confirmed"); err != nil {
		t.Fatal(err)
	}
	if phase := h.status().BlueGreen.Phase; phase != v1alpha1.BlueGreenSwitching {
		t.Fatalf("post-Confirmed phase = %s, want Switching", phase)
	}
	if writer, published := h.desired(contract.RoleWriter); !published || writer.DesiredGeneration != 2 ||
		writer.ApplyMode != contract.ApplyModeHold ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"198.51.100.11"}) {
		t.Fatalf("Switching HOLD = %+v, exists=%t", writer, published)
	}
}
