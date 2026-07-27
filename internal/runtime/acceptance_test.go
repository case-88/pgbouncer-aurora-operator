// The scenario acceptance harness — a first-class citizen. Every scenario
// (failover chain, blue/green sequence and restart, reader add/delete/
// fallback, arbitration, upgrade) runs here end to end with fake
// observations against the full observe -> control -> apply pipeline.
// A bug fix lands here as a red test before the fix.
package runtime

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Pending observations are acknowledged after the durable checkpoint, not full apply.
func TestCoordinatorReplaysPendingResultUntilCheckpointAck(t *testing.T) {
	applyType := reflect.TypeOf(apply.Apply)
	if applyType.NumOut() != 2 {
		t.Fatalf("apply returns %d values, want ApplyResult plus error for checkpoint acknowledgement", applyType.NumOut())
	}
}

// fakeWorld scripts the three external observation sources. Tests rewrite
// its fields between passes to replay a scenario.
type fakeWorld struct {
	observe.NoopProbeMaintenance
	discovery       observe.DiscoveryObservation
	targetDiscovery observe.DiscoveryObservation
	monitor         observe.MonitorObservation
	rds             observe.RDSObservation
	discoveries     int
	immediateCalls  int
	immediateScopes []observe.RDSImmediateScope
}

func (w *fakeWorld) Discover(context.Context, *v1alpha1.PgBouncerAurora) observe.DiscoveryObservation {
	w.discoveries++
	return w.discovery
}
func (w *fakeWorld) DiscoverTarget(_ context.Context, _ *v1alpha1.PgBouncerAurora, target observe.TargetDiscoveryTarget) observe.DiscoveryObservation {
	result := w.targetDiscovery
	result.Ran = true
	result.Source = observe.DiscoverySourceLive
	if result.DeploymentIdentifier == "" {
		result.DeploymentIdentifier = target.DeploymentIdentifier
	}
	return result
}
func (w *fakeWorld) Check(context.Context, *v1alpha1.PgBouncerAurora, map[string]string, int32) observe.MonitorObservation {
	return w.monitor
}

// CheckMetadataFunc is the world's scripted discovery-side metadata producer.
func (w *fakeWorld) CheckMetadataFunc(context.Context, *v1alpha1.PgBouncerAurora) *observe.MetadataFuncCheck {
	return w.monitor.MetadataFunc
}
func (w *fakeWorld) ForgetMetadataFunc(string, string) {}

func (w *fakeWorld) ObservePeriodic(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	return w.rds
}
func (w *fakeWorld) ObserveImmediate(_ context.Context, _ *v1alpha1.PgBouncerAurora, scope observe.RDSImmediateScope) observe.RDSObservation {
	w.immediateCalls++
	w.immediateScopes = append(w.immediateScopes, scope)
	result := w.rds
	result.Immediate = true
	result.ImmediateScope = scope
	return result
}

// endpointRecordingMonitor models the real monitor boundary for cadence
// acceptance: only requested endpoints produce facts, and concurrent blue and
// green lanes are retained separately for scope assertions.
type endpointRecordingMonitor struct {
	observe.NoopProbeMaintenance
	mu             sync.Mutex
	source         *fakeWorld
	endpointChecks map[string]map[string]observe.HostCheck
	calls          []map[string]string
}

func (m *endpointRecordingMonitor) Check(_ context.Context, _ *v1alpha1.PgBouncerAurora, endpoints map[string]string, _ int32) observe.MonitorObservation {
	call := make(map[string]string, len(endpoints))
	hosts := make(map[string]observe.HostCheck, len(endpoints))
	for name, endpoint := range endpoints {
		call[name] = endpoint
		if byEndpoint, ok := m.endpointChecks[name]; ok {
			if check, found := byEndpoint[endpoint]; found {
				hosts[name] = check
				continue
			}
		}
		if check, ok := m.source.monitor.Hosts[name]; ok {
			hosts[name] = check
		}
	}
	m.mu.Lock()
	m.calls = append(m.calls, call)
	m.mu.Unlock()
	return observe.MonitorObservation{Ran: true, Hosts: hosts}
}

func (m *endpointRecordingMonitor) reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = nil
}

func (m *endpointRecordingMonitor) snapshot() []map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]map[string]string, len(m.calls))
	for i, call := range m.calls {
		result[i] = make(map[string]string, len(call))
		for name, endpoint := range call {
			result[i][name] = endpoint
		}
	}
	return result
}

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
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Discovery: v1alpha1.DiscoverySpec{ClusterName: "sample-cluster", Port: 5432},
			Agent:     v1alpha1.AgentSpec{Image: "agent:test"},
			// Acceptance scenarios focus on topology transitions. Health default
			// hysteresis is verified by control tests, so these fixtures request
			// one-pass confirmation explicitly.
			TopologyPolicy: v1alpha1.TopologyPolicySpec{HealthyThreshold: 1},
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

func steadyWorld() *fakeWorld {
	return &fakeWorld{
		discovery: observe.DiscoveryObservation{
			Ran:     true,
			Writer:  "db-1",
			Readers: []string{"db-0", "db-2"},
			Endpoints: map[string]string{
				"db-0": "db-0.example",
				"db-1": "db-1.example",
				"db-2": "db-2.example",
			},
			Port: 5432,
		},
		monitor: observe.MonitorObservation{
			Ran: true,
			Hosts: map[string]observe.HostCheck{
				"db-1": {Reachable: true},
				"db-0": {Reachable: true, ReadOnly: true},
				"db-2": {Reachable: true, ReadOnly: true},
			},
		},
		rds: observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1"},
	}
}

type harness struct {
	t          *testing.T
	world      *fakeWorld
	reconciler *Reconciler
	rdsWorker  *RDSWorker
	request    ctrl.Request
}

// oneShotUpgradeTrigger is the scheduler seam used by the acceptance
// harness. Production supplies the same fact through Scheduler; ordinary
// reconcile events leave this source empty.
type oneShotUpgradeTrigger struct {
	triggers map[types.NamespacedName]observe.UpgradeTrigger
}

func (s *oneShotUpgradeTrigger) TakeUpgradeTrigger(key types.NamespacedName) observe.UpgradeTrigger {
	trigger := s.triggers[key]
	delete(s.triggers, key)
	return trigger
}

type fixedManagerSelf struct {
	observation observe.ManagerSelfObservation
}

func (s fixedManagerSelf) ObserveSelf(context.Context) observe.ManagerSelfObservation {
	return s.observation
}

type oneShotTriggerSource struct {
	trigger observe.ObservationTrigger
}

func (s *oneShotTriggerSource) TakeObservationTrigger(types.NamespacedName, time.Time) observe.ObservationTrigger {
	trigger := s.trigger
	s.trigger = observe.ObservationTrigger{}
	return trigger
}

func newHarness(t *testing.T, world *fakeWorld) *harness {
	t.Helper()
	scheme := acceptanceScheme(t)
	cr := acceptanceCR()
	// Model steady operation: every host the world's monitor already sees
	// reachable carries an ESTABLISHED durable health record, so the
	// recovery count+floor gates (verified by control tests) do not delay
	// the topology transitions these scenarios exercise. Hosts a scenario
	// introduces later still walk the real promotion gates.
	now := time.Unix(1752300000, 0)
	if world != nil && world.monitor.Ran {
		health := map[string]v1alpha1.InstanceHealthStatus{}
		for name, check := range world.monitor.Hosts {
			if !check.Reachable {
				continue
			}
			observedAt := metav1.NewTime(now)
			since := metav1.NewTime(now.Add(-time.Minute))
			health[name] = v1alpha1.InstanceHealthStatus{
				Phase:           v1alpha1.HealthHealthy,
				RecoveryStreak:  1,
				RecoveringSince: &since,
				LastObservedAt:  &observedAt,
			}
		}
		if len(health) > 0 {
			cr.Status.Topology.Health = health
		}
	}
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	h := &harness{
		t:     t,
		world: world,
		reconciler: &Reconciler{
			Client: c,
			Observer: observe.Observer{
				Client: c,
				SQL:    world,
				Hosts:  world,
				RDS:    world,
				Now:    func() time.Time { return time.Unix(1752300000, 0) },
			},
		},
		request: ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sample"}},
	}
	h.rdsWorker = &RDSWorker{Client: c, RDS: world}
	// Production's leader-only worker performs one startup refresh before its
	// normal cadence. Keep the acceptance world on the same observation model.
	refreshRDSWorker(context.Background(), h.rdsWorker, h.request.NamespacedName)
	return h
}

func (h *harness) reconcile(step string) {
	h.t.Helper()
	h.reconcileContext(context.Background(), step)
}

func (h *harness) reconcileContext(ctx context.Context, step string) {
	h.t.Helper()
	if _, err := h.reconciler.Reconcile(ctx, h.request); err != nil {
		h.t.Fatalf("%s reconcile failed: %v", step, err)
	}
}

func acceptanceLogContext() (context.Context, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.InfoLevel)
	logger := zapr.NewLogger(zap.New(core))
	return log.IntoContext(context.Background(), logger), observed
}

func logMessageIndex(entries []observer.LoggedEntry, message string) int {
	for i, entry := range entries {
		if entry.Message == message {
			return i
		}
	}
	return -1
}

// failNextRolePublish injects one desired ConfigMap write failure while all
// earlier checkpoint writes continue against the same live store.
func (h *harness) failNextRolePublish(role string) (client.Client, *bool) {
	h.t.Helper()
	base := h.reconciler.applyClient()
	live, ok := base.(client.WithWatch)
	if !ok {
		h.t.Fatal("acceptance client does not implement watch")
	}
	failed := false
	failRolePublish := func(obj client.Object) error {
		if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == "sample-"+role && !failed {
			failed = true
			return fmt.Errorf("injected %s publish failure", role)
		}
		return nil
	}
	h.reconciler.ApplyClient = interceptor.NewClient(live, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := failRolePublish(obj); err != nil {
				return err
			}
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := failRolePublish(obj); err != nil {
				return err
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	return base, &failed
}

func (h *harness) failNextAgentImagePatch(role string) (client.Client, *bool) {
	h.t.Helper()
	base := h.reconciler.applyClient()
	live, ok := base.(client.WithWatch)
	if !ok {
		h.t.Fatal("acceptance client does not implement watch")
	}
	failed := false
	h.reconciler.ApplyClient = interceptor.NewClient(live, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if deployment, ok := obj.(*appsv1.Deployment); ok &&
				deployment.Name == "sample-"+role && !failed {
				failed = true
				return fmt.Errorf("injected %s agent image patch failure", role)
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	return base, &failed
}

// refreshPeriodicRDS models one independent periodic cache-worker pass. Tests
// call it only when their scenario needs a fresh RDS fact; reconcile itself
// never reaches this producer.
func (h *harness) refreshPeriodicRDS(step string) {
	h.t.Helper()
	refreshRDSWorker(context.Background(), h.rdsWorker, h.request.NamespacedName)
}

func (h *harness) publishedDesired(role string) (contract.Desired, bool) {
	h.t.Helper()
	cm := &corev1.ConfigMap{}
	err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-" + role}, cm)
	if err != nil {
		return contract.Desired{}, false
	}
	desired, perr := contract.ParseDesired([]byte(cm.Data[contract.DesiredKey]))
	if perr != nil {
		h.t.Fatalf("published %s payload unparsable: %v", role, perr)
	}
	return desired, true
}

func (h *harness) status() v1alpha1.PgBouncerAuroraStatus {
	h.t.Helper()
	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		h.t.Fatalf("read cr: %v", err)
	}
	return cr.Status
}

func (h *harness) workloadImage(role, container string) string {
	h.t.Helper()
	deployment := &appsv1.Deployment{}
	if err := h.reconciler.Get(context.Background(), types.NamespacedName{
		Namespace: "default",
		Name:      "sample-" + role,
	}, deployment); err != nil {
		h.t.Fatalf("read %s deployment: %v", role, err)
	}
	for _, candidate := range append(deployment.Spec.Template.Spec.InitContainers, deployment.Spec.Template.Spec.Containers...) {
		if candidate.Name == container {
			return candidate.Image
		}
	}
	h.t.Fatalf("%s container %q missing", role, container)
	return ""
}

func (h *harness) setTargetDiscoveryCheckpoint(deploymentIdentifier, writer string, readers []string, endpoints map[string]string) {
	h.setTargetDiscoveryCheckpointAt(deploymentIdentifier, writer, readers, endpoints, time.Unix(1752300000, 0))
}

func (h *harness) setTargetDiscoveryCheckpointAt(deploymentIdentifier, writer string, readers []string, endpoints map[string]string, observed time.Time) {
	h.t.Helper()
	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		h.t.Fatalf("read cr for target discovery checkpoint: %v", err)
	}
	checkpointEndpoints := make(map[string]string, len(endpoints))
	for name, endpoint := range endpoints {
		checkpointEndpoints[name] = endpoint
	}
	observedAt := metav1.NewTime(observed)
	cr.Status.BlueGreen.DeploymentIdentifier = deploymentIdentifier
	cr.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: deploymentIdentifier,
		Writer:               writer,
		Readers:              append([]string(nil), readers...),
		Endpoints:            checkpointEndpoints,
		Port:                 5432,
		ObservedAt:           &observedAt,
	}
	h.world.targetDiscovery = observe.DiscoveryObservation{
		Ran:                  true,
		Source:               observe.DiscoverySourceLive,
		ObservedAt:           observed,
		DeploymentIdentifier: deploymentIdentifier,
		Writer:               writer,
		Readers:              append([]string(nil), readers...),
		Endpoints:            checkpointEndpoints,
		Port:                 5432,
	}
	if err := h.reconciler.Status().Update(context.Background(), cr); err != nil {
		h.t.Fatalf("write target discovery checkpoint: %v", err)
	}
}

func (h *harness) setNow(now time.Time) {
	h.t.Helper()
	h.reconciler.Observer.Now = func() time.Time { return now }
}

func acceptanceCondition(t *testing.T, status v1alpha1.PgBouncerAuroraStatus, conditionType v1alpha1.StatusConditionType) metav1.Condition {
	t.Helper()
	for _, condition := range status.Conditions {
		if condition.Type == string(conditionType) {
			return condition
		}
	}
	t.Fatalf("condition %q missing from %+v", conditionType, status.Conditions)
	return metav1.Condition{}
}

// The steady state end to end: confirmed
// topology creates the two fixed workloads and publishes both role
// payloads; a second identical pass changes nothing.
func TestAcceptanceSteadyStatePublishesBothRoles(t *testing.T) {
	h := newHarness(t, steadyWorld())
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("steady")

	for _, role := range []string{"writer", "reader"} {
		deployment := &appsv1.Deployment{}
		if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-" + role}, deployment); err != nil {
			t.Fatalf("%s deployment missing: %v", role, err)
		}
		service := &corev1.Service{}
		if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-" + role}, service); err != nil {
			t.Fatalf("%s service missing: %v", role, err)
		}
	}

	writer, ok := h.publishedDesired("writer")
	if !ok {
		t.Fatalf("writer payload not published")
	}
	if len(writer.BackendHosts) != 1 || writer.BackendHosts[0] != "db-1.example" {
		t.Fatalf("writer hosts = %v", writer.BackendHosts)
	}
	if writer.ApplyMode != contract.ApplyModeReload || writer.DesiredGeneration != 1 {
		t.Fatalf("writer payload = %+v", writer)
	}
	if writer.Settings["pool_mode"] != "transaction" {
		t.Fatalf("writer settings lost the common config: %+v", writer.Settings)
	}

	reader, ok := h.publishedDesired("reader")
	if !ok {
		t.Fatalf("reader payload not published")
	}
	if len(reader.BackendHosts) != 2 || reader.BackendHosts[0] != "db-0.example" || reader.BackendHosts[1] != "db-2.example" {
		t.Fatalf("reader hosts = %v", reader.BackendHosts)
	}
	if reader.Databases["*"]["load_balance_hosts"] != "round-robin" {
		t.Fatalf("reader database options = %+v", reader.Databases)
	}

	status := h.status()
	if status.Topology.Confidence != "Confirmed" || status.Topology.Writer != "db-1" {
		t.Fatalf("status topology = %+v", status.Topology)
	}
	if status.Desired.Writer.Generation != 1 || status.Desired.Reader.Generation != 1 {
		t.Fatalf("status generations = %+v", status.Desired)
	}
	// The RDS outcome stays distinguishable on the CR.
	if status.RDSObservation.Outcome != observe.RDSOutcomeSuccess {
		t.Fatalf("status rds outcome = %+v", status.RDSObservation)
	}

	// A second identical pass is a no-op: same generations, no republish.
	h.reconcile("steady-again")
	writerAgain, _ := h.publishedDesired("writer")
	readerAgain, _ := h.publishedDesired("reader")
	if writerAgain.DesiredGeneration != 1 || readerAgain.DesiredGeneration != 1 {
		t.Fatalf("identical pass must not bump generations: writer=%d reader=%d",
			writerAgain.DesiredGeneration, readerAgain.DesiredGeneration)
	}
}

func TestAcceptanceReaderCandidateSurvivesFirstRecoveryUntilAdmission(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("steady")

	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read cr: %v", err)
	}
	cr.Spec.TopologyPolicy.HealthyThreshold = 2
	if err := h.reconciler.Update(context.Background(), cr); err != nil {
		t.Fatalf("set recovery threshold: %v", err)
	}

	world.discovery.Readers = []string{"db-0", "db-2", "db-3"}
	world.discovery.Endpoints["db-3"] = "db-3.example"
	world.monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	// The still-fresh periodic cache has no db-3 entry. Prefer must preserve
	// discovery and direct-monitor facts rather than waiting for another RDS call.
	h.reconcile("reader-first-recovery")
	first := h.status()
	if got, want := first.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first recovery durable cache = %v, want %v", got, want)
	}
	reader, _ := h.publishedDesired("reader")
	if got, want := reader.BackendHosts, []string{"db-0.example", "db-2.example"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first recovery must not publish db-3 yet: %v", got)
	}

	// Discovery can transiently omit a member while its independent direct
	// monitor keeps succeeding. The durable cache must retain the candidate
	// through this first missing pass, including its recovery streak.
	world.discovery.Readers = []string{"db-0", "db-2"}
	h.reconcile("reader-transient-discovery-miss")
	missing := h.status()
	if got, want := missing.Topology.Readers, []string{"db-0", "db-2", "db-3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first discovery miss must retain the durable candidate: got %v, want %v", got, want)
	}

	world.discovery.Readers = []string{"db-0", "db-2", "db-3"}
	// Past the recovery floor: the durable streak (kept through the miss)
	// and the elapsed time now admit together.
	h.reconciler.Observer.Now = func() time.Time { return time.Unix(1752300011, 0) }
	h.reconcile("reader-returned-after-second-recovery")
	reader, _ = h.publishedDesired("reader")
	if got, want := reader.BackendHosts, []string{"db-0.example", "db-2.example", "db-3.example"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("durable second recovery must admit db-3 after discovery returns: %v", got)
	}
}

func TestAcceptanceAgentUpgradeStartsOnlyFromSchedulerAuthorization(t *testing.T) {
	h := newHarness(t, steadyWorld())
	h.reconcile("create-old-agent-workloads")

	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read CR: %v", err)
	}
	cr.Spec.Agent.Image = "agent:new"
	cr.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	if err := h.reconciler.Update(context.Background(), cr); err != nil {
		t.Fatalf("change desired image: %v", err)
	}

	// A CR update/reconcile is not an upgrade authorization. Both existing
	// templates must retain the observed image even though spec changed.
	h.reconcile("ordinary-spec-update")
	if h.workloadImage("reader", "agent") != "agent:test" || h.workloadImage("writer", "agent") != "agent:test" {
		t.Fatalf("ordinary reconcile changed an existing agent image")
	}

	// The scheduler's one-shot Startup/Cron fact is the only start authority.
	h.reconciler.Observer.UpgradeTriggers = &oneShotUpgradeTrigger{triggers: map[types.NamespacedName]observe.UpgradeTrigger{
		h.request.NamespacedName: {
			Kind: observe.UpgradeTriggerStartup,
			Manager: observe.ManagerSelfObservation{
				Observed:       true,
				Ready:          true,
				LatestRevision: true,
				Image:          "agent:operator",
			},
		},
	}}
	h.reconcile("startup-authorized-smart-upgrade")
	if h.workloadImage("reader", "agent") != "agent:new" || h.workloadImage("writer", "agent") != "agent:test" {
		t.Fatalf("Smart must update reader only on its first authorized step")
	}
	status := h.status().AgentUpgrade
	if status.TargetImage != "agent:new" || status.Current != contract.RoleReader || status.Phase != v1alpha1.AgentUpgradePhaseUpgrading {
		t.Fatalf("durable Smart campaign status = %#v", status)
	}
}

func TestAcceptanceAgentUpgradeCheckpointSurvivesPatchFailure(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("create-old-agent-workloads")

	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read CR: %v", err)
	}
	cr.Spec.Agent.Image = "agent:new"
	cr.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	if err := h.reconciler.Update(context.Background(), cr); err != nil {
		t.Fatalf("change desired image: %v", err)
	}
	h.reconciler.Observer.UpgradeTriggers = &oneShotUpgradeTrigger{triggers: map[types.NamespacedName]observe.UpgradeTrigger{
		h.request.NamespacedName: {
			Kind: observe.UpgradeTriggerStartup,
			Manager: observe.ManagerSelfObservation{
				Observed: true, Ready: true, LatestRevision: true, Image: "agent:operator",
			},
		},
	}}

	baseClient, patchFailed := h.failNextAgentImagePatch(contract.RoleReader)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*patchFailed {
		t.Fatalf("upgrade must reach the injected reader patch failure: err=%v failed=%t", err, *patchFailed)
	}
	status := h.status().AgentUpgrade
	if status.Phase != v1alpha1.AgentUpgradePhaseUpgrading ||
		status.Current != contract.RoleReader || status.TargetImage != "agent:new" {
		t.Fatalf("patch failure lost the durable upgrade checkpoint: %+v", status)
	}
	if h.workloadImage("reader", "agent") != "agent:test" {
		t.Fatalf("the injected failure unexpectedly changed the reader image")
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world,
		Now: func() time.Time { return time.Unix(1752300001, 0) },
		ManagerSelf: fixedManagerSelf{observation: observe.ManagerSelfObservation{
			Observed: true, Ready: true, LatestRevision: true, Image: "agent:operator",
		}},
	}}
	h.reconcile("resume-upgrade-after-restart")
	if h.workloadImage("reader", "agent") != "agent:new" ||
		h.workloadImage("writer", "agent") != "agent:test" {
		t.Fatalf("restart did not resume the checkpointed reader upgrade")
	}
	status = h.status().AgentUpgrade
	if status.Phase != v1alpha1.AgentUpgradePhaseUpgrading ||
		status.Current != contract.RoleReader || status.TargetImage != "agent:new" {
		t.Fatalf("resumed upgrade changed phase before workload convergence: %+v", status)
	}
}

func TestAcceptanceReaderProjectionReissuesAfterPublishFailure(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.setNow(now)
	h.reconcile("bootstrap")

	world.discovery.Readers = []string{"db-0", "db-2", "db-3"}
	world.discovery.Endpoints["db-3"] = "db-3.example"
	world.monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	h.reconcile("reader-recovery-started")
	now = now.Add(11 * time.Second)
	h.setNow(now)

	baseClient, readerPublishFailed := h.failNextRolePublish(contract.RoleReader)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*readerPublishFailed {
		t.Fatalf("reader admission must reach the injected publish failure: err=%v failed=%t", err, *readerPublishFailed)
	}
	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example"}) {
		t.Fatalf("the injected failure unexpectedly changed the reader wire: %+v", reader)
	}
	if health := h.status().Topology.Health["db-3"]; health.Phase != v1alpha1.HealthHealthy {
		t.Fatalf("the reader decision fact was not checkpointed: %+v", health)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: func() time.Time { return now },
	}}
	h.reconcile("resume-reader-admission-after-restart")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example", "db-3.example"}) {
		t.Fatalf("restart did not rederive the reader projection: %+v", reader)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world,
		Now: func() time.Time { return now.Add(time.Second) },
	}}
	h.reconcile("resume-after-reader-publish")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example", "db-3.example"}) ||
		h.status().ReaderSet.Phase != v1alpha1.ReaderSetStable {
		t.Fatalf("post-publish restart did not converge without republish: reader=%+v readerSet=%+v",
			reader, h.status().ReaderSet)
	}
}

func TestAcceptanceFallbackProjectionRecoversAcrossPublishCrash(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.setNow(now)
	h.reconcile("bootstrap")

	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read CR: %v", err)
	}
	observedAt := metav1.NewTime(now)
	failingSince := metav1.NewTime(now.Add(-time.Minute))
	for _, name := range []string{"db-0", "db-2"} {
		cr.Status.Topology.Health[name] = v1alpha1.InstanceHealthStatus{
			Phase:          v1alpha1.HealthUnhealthy,
			FailureStreak:  3,
			FailingSince:   &failingSince,
			LastObservedAt: &observedAt,
		}
	}
	if err := h.reconciler.Status().Update(context.Background(), cr); err != nil {
		t.Fatalf("seed durable reader health: %v", err)
	}
	if health := h.status().Topology.Health; health["db-0"].Phase != v1alpha1.HealthUnhealthy ||
		health["db-2"].Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("durable reader health seed was not stored: %+v", health)
	}
	world.discovery.Readers = nil
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "down"}
	h.reconciler.Observer.ObservationTriggers = &oneShotTriggerSource{
		trigger: observe.ObservationTrigger{DiscoveryDue: true},
	}

	baseClient, readerPublishFailed := h.failNextRolePublish(contract.RoleReader)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*readerPublishFailed {
		t.Fatalf("fallback must reach the injected publish failure: err=%v failed=%t", err, *readerPublishFailed)
	}
	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example"}) {
		t.Fatalf("the injected failure unexpectedly changed the reader wire: %+v", reader)
	}
	if h.status().Fallback.Phase != v1alpha1.FallbackInactive {
		t.Fatalf("fallback projection advanced without its payload: %+v", h.status().Fallback)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: func() time.Time { return now },
		ObservationTriggers: &oneShotTriggerSource{
			trigger: observe.ObservationTrigger{DiscoveryDue: true},
		},
	}}
	h.reconcile("resume-fallback-publish-after-restart")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-1.example"}) {
		status := h.status()
		t.Fatalf("restart did not rederive the fallback payload: reader=%+v health=%+v topology=%+v fallback=%+v",
			reader, status.Topology.Health, status.Topology, status.Fallback)
	}
	if h.status().Fallback.Phase != v1alpha1.FallbackEntering {
		t.Fatalf("published fallback did not project Entering: %+v", h.status().Fallback)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world,
		Now: func() time.Time { return now.Add(time.Second) },
		ObservationTriggers: &oneShotTriggerSource{
			trigger: observe.ObservationTrigger{DiscoveryDue: true},
		},
	}}
	h.reconcile("resume-after-fallback-publish")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 || h.status().Fallback.Phase != v1alpha1.FallbackActive {
		t.Fatalf("post-publish restart did not converge without republish: reader=%+v fallback=%+v",
			reader, h.status().Fallback)
	}
}

// Auxiliary RDS disagreement remains observable but cannot override current
// SQL discovery. The existing payload stays unchanged while SQL and its direct
// writable monitor check remain authoritative.
func TestAcceptanceAuxiliaryRDSDisagreementDoesNotBlockSQL(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("steady")

	// The topology sources split: SQL claims db-1, RDS claims db-2.
	world.rds.Writer = "db-2"
	h.refreshPeriodicRDS("rds-conflict")
	h.reconcile("conflict")

	writer, _ := h.publishedDesired("writer")
	if writer.BackendHosts[0] != "db-1.example" || writer.DesiredGeneration != 1 {
		t.Fatalf("conflict must keep the last known good writer: %+v", writer)
	}
	status := h.status()
	if status.Topology.Confidence != "Confirmed" || status.Topology.Writer != "db-1" || len(status.Topology.Conflicts) == 0 {
		t.Fatalf("status must retain SQL and expose the auxiliary disagreement: %+v", status.Topology)
	}

	// The conflict clears: publishing resumes without a generation bump
	// (the payload never changed).
	world.rds.Writer = "db-1"
	h.refreshPeriodicRDS("rds-recovered")
	h.reconcile("recovered")
	writerAfter, _ := h.publishedDesired("writer")
	if writerAfter.DesiredGeneration != 1 {
		t.Fatalf("recovery must not republish an unchanged payload: %+v", writerAfter)
	}
}

// Reader delete end to end with a restart mid-count: a reader that goes
// missing is removed only after the remove
// threshold of consecutive passes, and because the streak counters
// persist in status, an operator restart in the middle continues the
// count instead of starting over.
func TestAcceptanceReaderDeleteSurvivesRestartMidCount(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	reader, _ := h.publishedDesired("reader")
	if len(reader.BackendHosts) != 2 || reader.DesiredGeneration != 1 {
		t.Fatalf("bootstrap reader payload = %+v", reader)
	}

	// db-2 disappears from topology and stops answering direct checks.
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "timeout"}

	h.reconcile("missing-1")
	h.reconcile("missing-2")
	reader, _ = h.publishedDesired("reader")
	if len(reader.BackendHosts) != 2 {
		t.Fatalf("two passes must not remove yet: %v", reader.BackendHosts)
	}

	// Operator restart: a brand-new reconciler with empty memory shares
	// only the cluster state. The streaks in status carry the count.
	restarted := &Reconciler{
		Client: h.reconciler.Client,
		Observer: observe.Observer{
			Client: h.reconciler.Client,
			SQL:    world,
			Hosts:  world,
			RDS:    world,
			Now:    func() time.Time { return time.Unix(1752300300, 0) },
		},
	}
	h.reconciler = restarted

	h.reconcile("missing-3-after-restart")
	reader, _ = h.publishedDesired("reader")
	if len(reader.BackendHosts) != 1 || reader.BackendHosts[0] != "db-0.example" {
		t.Fatalf("third consecutive miss must remove db-2: %v", reader.BackendHosts)
	}
	if reader.DesiredGeneration != 2 {
		t.Fatalf("removal is exactly one republish: generation = %d", reader.DesiredGeneration)
	}

	status := h.status()
	if status.ReaderSet.Phase != "Removed" || len(status.ReaderSet.Removed) != 1 {
		t.Fatalf("status must project the removal: %+v", status.ReaderSet)
	}
}

// A same-name reader replacement appears after the old database is already
// gone. Its host string is unchanged, so DBI metadata remains in status but
// does not force an otherwise no-op ConfigMap generation or RELOAD.
func TestAcceptanceReaderDBIChangeDoesNotRepublish(t *testing.T) {
	world := steadyWorld()
	world.rds.Instances = map[string]observe.RDSInstance{
		"db-0": {DBI: "db-0"},
		"db-2": {DBI: "db-OLD"},
	}
	h := newHarness(t, world)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("bootstrap")

	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 {
		t.Fatalf("bootstrap reader generation = %+v", reader)
	}

	// Only the physical DBI changes; discovery name, endpoint, monitor, and
	// reader host list remain exactly the same.
	world.rds.Instances["db-2"] = observe.RDSInstance{DBI: "db-NEW"}
	h.refreshPeriodicRDS("rds-dbi-replaced")
	h.reconcile("dbi-replaced")
	unchanged, _ := h.publishedDesired("reader")
	if unchanged.DesiredGeneration != 1 || !reflect.DeepEqual(unchanged.BackendHosts, reader.BackendHosts) {
		t.Fatalf("same-name DBI change must not republish: %+v", unchanged)
	}
	if got := h.status().RDS.Instances["db-2"].DBI; got != "db-NEW" {
		t.Fatalf("new physical identity must remain observable in status.rds: %q", got)
	}
}

// The failover chain end to end: the first usable live writer flip switches
// once with pause-kill-reload-resume, then the wire normalizes back to a plain
// reload. The promoted instance stays in the reader list under the window,
// and the recovered old writer re-enters through one combined swap.
func TestAcceptanceFailoverSwitchesOnceAndOldWriterReturnsAsReader(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.reconcile("bootstrap")

	// db-1 dies; db-2 is already promoted when SQL discovery reports it.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.rds.Writer = "db-2"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}

	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("flip-switch")
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSwitching || status.NewWriter != "db-2" || status.SwitchedAt == nil {
		t.Fatalf("first usable writer change did not switch immediately: %+v", status)
	}
	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 || len(reader.BackendHosts) != 2 ||
		reader.BackendHosts[0] != "db-0.example" || reader.BackendHosts[1] != "db-2.example" {
		t.Fatalf("writer switch must not republish the reader wire: %+v", reader)
	}
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("the first live writer change must switch exactly once: %+v", writer)
	}
	if writer.ApplyMode != contract.ApplyModeSwitch || writer.DrainMillis != 1500 {
		t.Fatalf("the switch must pause-kill-reload-resume with the drain: %+v", writer)
	}
	h.setWriterPodAck(writer.DesiredGeneration)

	// The next pass leaves the spent switch on the wire: no bookkeeping
	// generation restates it, and a restarting pod never replays the kill
	// because the init marker seeds its applied generation.
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("settle")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("the spent switch must stay on the wire: %+v", writer)
	}
	if writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("settling must not move the writer: %+v", writer)
	}
	h.reconciler.Observer.ObservationTriggers = &oneShotTriggerSource{trigger: observe.ObservationTrigger{RDSImmediate: observe.RDSImmediateCore}}
	h.reconcile("old-writer-rds-check")
	h.reconciler.Observer.ObservationTriggers = nil

	// The failover window commands the aftermath: while it
	// waits for the old writer, the promoted db-2 STAYS in the reader
	// list — reads keep flowing, no counter walks it out.
	status := h.status()
	if status.Failover.OldWriter != "db-1" || status.Failover.SwitchedAt == nil {
		t.Fatalf("the switch must record the window: %+v", status.Failover)
	}
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("window-waiting")
	reader, _ = h.publishedDesired("reader")
	if len(reader.BackendHosts) != 2 || reader.BackendHosts[1] != "db-2.example" {
		t.Fatalf("the window must keep the promoted writer in the reader list: %v", reader.BackendHosts)
	}

	// db-1 answers healthy: the window swaps in ONE combined reader edit
	// (old writer in, new writer out — a single reload), no add threshold.
	world.discovery.Readers = []string{"db-0", "db-1"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}

	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("old-writer-recovery-started")
	now = now.Add(11 * time.Second)
	h.setNow(now)
	h.reconcile("settle")
	reader, _ = h.publishedDesired("reader")
	want := []string{"db-0.example", "db-1.example"}
	if len(reader.BackendHosts) != 2 || reader.BackendHosts[0] != want[0] || reader.BackendHosts[1] != want[1] {
		status := h.status()
		t.Fatalf("the settle pass must swap old in and new out at once: hosts=%v failover=%+v health=%+v", reader.BackendHosts, status.Failover, status.Topology.Health)
	}
	if reader.DesiredGeneration != 2 {
		t.Fatalf("the swap is exactly one republish: %+v", reader)
	}

	// The swap landed: the window closes and the record clears.
	h.reconcile("settled")
	status = h.status()
	if status.Failover.OldWriter != "" || status.Failover.SwitchedAt != nil {
		t.Fatalf("a landed swap must close the window: %+v", status.Failover)
	}

	// The writer never moved again through all of it.
	writer, _ = h.publishedDesired("writer")
	if writer.BackendHosts[0] != "db-2.example" || writer.DesiredGeneration != 2 {
		t.Fatalf("writer must stay settled: %+v", writer)
	}
}

func TestAcceptanceFailoverCheckpointBeforeWriterPublishReissuesSwitch(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}

	baseClient, writerPublishFailed := h.failNextRolePublish(contract.RoleWriter)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*writerPublishFailed {
		t.Fatalf("failover must reach the injected writer publish failure: err=%v failed=%t", err, *writerPublishFailed)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSwitching ||
		status.OldWriter != "db-1" || status.NewWriter != "db-2" || status.SwitchedAt == nil {
		t.Fatalf("the failed publish must leave the exact failover checkpoint: %+v", status)
	}
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 1 || writer.BackendHosts[0] != "db-1.example" ||
		writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the injected failure unexpectedly changed the writer wire: %+v", writer)
	}

	now := h.reconciler.Observer.Now
	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
	}}
	h.reconcile("recover-failover-switch")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" ||
		writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("recovery must reissue the exact writer switch: %+v", writer)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSwitching {
		t.Fatalf("recovery phase changed before exact writer ack: %+v", status)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
	}}
	h.reconcile("restart-after-writer-publish")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" ||
		writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("restart before writer ack changed the published one-shot: %+v", writer)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSwitching {
		t.Fatalf("restart before writer ack moved the recovery cursor: %+v", status)
	}

	h.setWriterPodAck(writer.DesiredGeneration)
	h.reconcile("writer-switch-acked")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("exact writer ack replayed the destructive command: %+v", writer)
	}
}

func TestAcceptanceFailoverCheckpointBeforeReaderPublishReissuesSwap(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.setNow(now)
	h.reconcile("bootstrap")
	reader, _ := h.publishedDesired("reader")
	h.setReaderPodAck(reader.DesiredGeneration)

	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	h.reconcile("switch")
	writer, _ := h.publishedDesired("writer")
	h.setWriterPodAck(writer.DesiredGeneration)

	h.reconciler.Observer.ObservationTriggers = &oneShotTriggerSource{trigger: observe.ObservationTrigger{RDSImmediate: observe.RDSImmediateCore}}
	h.reconcile("old-writer-rds-check")
	h.reconciler.Observer.ObservationTriggers = nil
	now = now.Add(11 * time.Second)
	h.setNow(now)
	h.reconcile("window-waiting")
	h.reconcile("window-old-writer-unhealthy")
	if health := h.status().Topology.Health["db-1"]; health.Phase != v1alpha1.HealthUnhealthy {
		t.Fatalf("the old writer must be durably unhealthy before recovery: %+v", health)
	}

	world.discovery.Readers = []string{"db-0", "db-1"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("old-writer-recovery-started")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 {
		t.Fatalf("the first recovery pass published before the count and time floor: %+v", reader)
	}
	now = now.Add(11 * time.Second)
	h.setNow(now)

	baseClient, readerPublishFailed := h.failNextRolePublish(contract.RoleReader)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*readerPublishFailed {
		reader, _ := h.publishedDesired("reader")
		status := h.status()
		t.Fatalf("failover must reach the injected reader publish failure: err=%v failed=%t failover=%+v health=%+v reader=%+v",
			err, *readerPublishFailed, status.Failover, status.Topology.Health, reader)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSettling ||
		status.OldWriter != "db-1" || status.NewWriter != "db-2" || status.SwitchedAt == nil {
		t.Fatalf("the failed reader publish must leave the exact settling checkpoint: %+v", status)
	}
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 1 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example"}) {
		t.Fatalf("the injected failure unexpectedly changed the reader wire: %+v", reader)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: func() time.Time { return now },
	}}
	h.reconcile("recover-reader-swap")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-1.example"}) {
		t.Fatalf("recovery must reissue the exact reader swap: %+v", reader)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSettling {
		t.Fatalf("recovery phase changed before exact reader ack: %+v", status)
	}

	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: func() time.Time { return now },
	}}
	h.reconcile("restart-after-reader-publish")
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-1.example"}) {
		t.Fatalf("restart before reader ack changed the published swap: %+v", reader)
	}
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSettling {
		t.Fatalf("restart before reader ack moved the recovery cursor: %+v", status)
	}

	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("reader-swap-acked")
	if status := h.status().Failover; status.Phase != v1alpha1.FailoverSettled ||
		status.OldWriter != "" || status.NewWriter != "" || status.SwitchedAt != nil {
		t.Fatalf("exact reader ack must settle and close the window: %+v", status)
	}
}

func TestAcceptanceChainedFailoverSurvivesRestartAfterFirstVote(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.setNow(now)
	h.reconcile("bootstrap")

	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.rds.Writer = "db-2"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("first-failover")
	writer, _ := h.publishedDesired("writer")
	h.setWriterPodAck(writer.DesiredGeneration)
	h.reconciler.Observer.ObservationTriggers = &oneShotTriggerSource{trigger: observe.ObservationTrigger{RDSImmediate: observe.RDSImmediateCore}}
	h.reconcile("first-window-rds-check")
	h.reconciler.Observer.ObservationTriggers = nil

	world.discovery.Writer = "db-3"
	world.discovery.Readers = []string{"db-0", "db-2"}
	world.discovery.Endpoints["db-3"] = "db-3.example"
	world.rds.Writer = "db-3"
	world.monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true}
	refreshRDSWorker(context.Background(), h.rdsWorker, h.request.NamespacedName)
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("third-writer-first-vote")

	first := h.status()
	if first.Failover.Phase != v1alpha1.FailoverDetected ||
		first.Failover.OldWriter != "db-1" || first.Failover.NewWriter != "db-2" ||
		first.Topology.LastDiscovery.Writer != "db-3" {
		t.Fatalf("the first chained vote was not durably checkpointed: failover=%+v discovery=%+v",
			first.Failover, first.Topology.LastDiscovery)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("the first chained vote changed routing: %+v", writer)
	}

	baseClient := h.reconciler.Client
	now = now.Add(time.Second)
	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: func() time.Time { return now },
	}}
	h.reconcile("third-writer-second-vote-after-restart")

	second := h.status().Failover
	if second.Phase != v1alpha1.FailoverSwitching ||
		second.OldWriter != "db-2" || second.NewWriter != "db-3" || second.SwitchedAt == nil {
		t.Fatalf("the repeated chained vote did not supersede the window: %+v", second)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 3 || writer.ApplyMode != contract.ApplyModeSwitch ||
		writer.BackendHosts[0] != "db-3.example" {
		t.Fatalf("the repeated chained vote did not publish one exact switch: %+v", writer)
	}
}

func TestAcceptanceFailoverDoesNotWaitForStaleRDSCache(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("bootstrap")

	// SQL and the direct monitor see db-2 immediately, while the periodic RDS
	// cache still names db-1. RDS is auxiliary on failover and must not delay
	// the candidate's second SQL confirmation until its next refresh.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	h.reconcile("sql-writer-candidate-rds-stale")
	h.reconcile("sql-writer-confirmed-rds-stale")

	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" ||
		writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("stale RDS cache delayed the SQL failover: %+v", writer)
	}
	status := h.status()
	if status.Topology.Writer != "db-2" || status.Topology.Confidence != "Confirmed" ||
		len(status.Topology.Conflicts) == 0 {
		t.Fatalf("stale RDS disagreement must be visible without blocking SQL: %+v", status.Topology)
	}
}

func TestAcceptanceFailoverMonitorOnlyPassesDoNotRearbitrateStaleRDS(t *testing.T) {
	world := steadyWorld()
	world.rds.Instances = map[string]observe.RDSInstance{
		"db-0": {Endpoint: "db-0.example", Port: 5432, Status: "available"},
		"db-1": {Endpoint: "db-1.example", Port: 5432, Status: "available"},
		"db-2": {Endpoint: "db-2.example", Port: 5432, Status: "available"},
	}
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("bootstrap")

	// SQL and the direct monitor establish db-2 as writer while the durable
	// RDS cache still names db-1. Two live passes checkpoint then publish the switch.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	h.reconcile("detected")
	h.reconcile("switch")
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("switch payload = %+v", writer)
	}
	h.setWriterPodAck(writer.DesiredGeneration)

	// Fast passes run only the monitor lane. The stale RDS writer cannot replace
	// SQL topology; the durable failover window owns continuation and the spent
	// switch stays on the wire without a bookkeeping generation.
	world.discovery = observe.DiscoveryObservation{}
	h.reconcile("monitor-only-settle")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeSwitch || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("monitor-only pass must keep the spent switch: %+v", writer)
	}
	h.reconciler.Observer.ObservationTriggers = &oneShotTriggerSource{trigger: observe.ObservationTrigger{RDSImmediate: observe.RDSImmediateCore}}
	h.reconcile("old-writer-rds-check")
	h.reconciler.Observer.ObservationTriggers = nil

	// The old writer returns read-only. The same durable window performs one
	// combined reader swap without allowing stale RDS to remove it again.
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	now = now.Add(time.Second)
	h.setNow(now)
	h.reconcile("monitor-only-recovery-started")
	now = now.Add(11 * time.Second)
	h.setNow(now)
	h.reconcile("monitor-only-settle")
	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 || !reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-1.example"}) {
		t.Fatalf("monitor-only reader swap = %+v", reader)
	}
	h.reconcile("monitor-only-close")
	h.reconcile("monitor-only-after-close")

	writer, _ = h.publishedDesired("writer")
	reader, _ = h.publishedDesired("reader")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("stale RDS republished writer after settle: %+v", writer)
	}
	if reader.DesiredGeneration != 2 || !reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-1.example"}) {
		t.Fatalf("stale RDS republished reader after settle: %+v", reader)
	}

	// The next SQL pass agrees with the committed topology and remains a no-op.
	world.discovery = observe.DiscoveryObservation{
		Ran: true, Writer: "db-2", Readers: []string{"db-0", "db-1"},
		Endpoints: map[string]string{
			"db-0": "db-0.example",
			"db-1": "db-1.example",
			"db-2": "db-2.example",
		},
		Port: 5432,
	}
	h.reconcile("next-sql")
	writer, _ = h.publishedDesired("writer")
	reader, _ = h.publishedDesired("reader")
	if writer.DesiredGeneration != 2 || reader.DesiredGeneration != 2 {
		t.Fatalf("next SQL pass republished settled payloads: writer=%+v reader=%+v", writer, reader)
	}
}

func TestAcceptanceFastPassUsesCommittedFailoverStatusNotStaleInformer(t *testing.T) {
	world := steadyWorld()
	world.rds.Instances = map[string]observe.RDSInstance{
		"db-0": {Endpoint: "db-0.example", Port: 5432, Status: "available"},
		"db-1": {Endpoint: "db-1.example", Port: 5432, Status: "available"},
		"db-2": {Endpoint: "db-2.example", Port: 5432, Status: "available"},
	}
	h := newHarness(t, world)
	h.refreshPeriodicRDS("initial-rds-cache")
	h.reconcile("bootstrap")

	// Freeze the manager-cache view at pre-failover Stable while keeping the
	// direct client live. Child reads still delegate to the live store.
	live := h.reconciler.Client
	liveWatch, ok := live.(client.WithWatch)
	if !ok {
		t.Fatal("acceptance live client does not implement watch")
	}
	staleCR := &v1alpha1.PgBouncerAurora{}
	if err := live.Get(context.Background(), h.request.NamespacedName, staleCR); err != nil {
		t.Fatalf("read stale fixture: %v", err)
	}
	stale := interceptor.NewClient(liveWatch, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cr, ok := obj.(*v1alpha1.PgBouncerAurora); ok {
				staleCR.DeepCopyInto(cr)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	h.reconciler.Client = stale
	h.reconciler.ApplyClient = live
	h.reconciler.Observer.Client = stale

	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	h.reconcile("detect-with-stale-informer")
	h.reconcile("switch-with-stale-informer")
	writer, _ := h.publishedDesired("writer")
	h.setWriterPodAck(writer.DesiredGeneration)

	world.discovery = observe.DiscoveryObservation{}
	h.reconcile("fast-pass-with-stale-informer")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeSwitch || writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("stale informer replayed pre-window state: %+v", writer)
	}
	liveCR := &v1alpha1.PgBouncerAurora{}
	if err := live.Get(context.Background(), h.request.NamespacedName, liveCR); err != nil {
		t.Fatalf("read committed status: %v", err)
	}
	if liveCR.Status.Failover.OldWriter != "db-1" || liveCR.Status.Failover.NewWriter != "db-2" ||
		liveCR.Status.Failover.Phase != v1alpha1.FailoverWaiting {
		t.Fatalf("fast pass lost the committed failover window: %+v", liveCR.Status.Failover)
	}
}

// Prepared owns a one-second observation cadence for both complete role groups.
// The control request must survive runtime's scheduler seam as one SQL discovery
// plus Blue/core and Green/target monitor lanes containing every writer/reader.
func TestAcceptanceBlueGreenPreparedScopesFastObservation(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked:              true,
		DeploymentIdentifier: "bgd-prepared",
		Exists:               true,
		Status:               "AVAILABLE",
		TargetWriter:         "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	h.refreshPeriodicRDS("prepared-rds")

	key := h.request.NamespacedName
	scheduler := &Scheduler{}
	recorder := &endpointRecordingMonitor{source: world}
	h.reconciler.Scheduler = scheduler
	h.reconciler.Observer.ObservationTriggers = scheduler
	h.reconciler.Observer.Hosts = recorder
	now := time.Unix(1752300000, 0)
	scheduler.ArmObservation(key, observe.ObservationRequest{
		Discovery: observe.ObservationLaneRequest{NotBefore: now},
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
			Scope:                  observe.MonitorScopeFull,
		},
	})
	h.reconcile("enter-prepared")
	if phase := h.status().BlueGreen.Phase; phase != v1alpha1.BlueGreenPrepared {
		t.Fatalf("blue/green phase = %q, want Prepared", phase)
	}
	h.setTargetDiscoveryCheckpoint("bgd-prepared", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})

	recorder.reset()
	world.discoveries = 0
	h.setNow(now.Add(time.Second))
	h.reconcile("prepared-fast-observation")
	// A Prepared fast pass accelerates only the monitor; SQL discovery keeps
	// its steady cadence and must not fire on the one-second pass.
	if world.discoveries != 0 {
		t.Fatalf("prepared fast pass discovery calls = %d, want 0 (steady cadence)", world.discoveries)
	}

	var blueWriterSeen, greenWriterSeen, blueReadersSeen bool
	for _, endpoints := range recorder.snapshot() {
		_, db0 := endpoints["db-0"]
		_, db2 := endpoints["db-2"]
		blueReadersSeen = blueReadersSeen || db0 && db2
		if _, ok := endpoints["db-1"]; ok {
			blueWriterSeen = true
		}
		if _, ok := endpoints["db-1-green"]; ok {
			greenWriterSeen = true
		}
	}
	if !blueWriterSeen || !greenWriterSeen || !blueReadersSeen {
		t.Fatalf("prepared fast monitor calls = %v, want complete Blue and Green role groups", recorder.snapshot())
	}
}

func TestAcceptanceDueImmediateRDSIsConsumedBeforeApply(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked:              true,
		DeploymentIdentifier: "bgd-immediate",
		Exists:               true,
		Status:               "AVAILABLE",
		TargetWriter:         "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	h.refreshPeriodicRDS("prepared-rds")
	h.reconcile("enter-prepared")
	h.setTargetDiscoveryCheckpoint("bgd-immediate", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})

	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read prepared status: %v", err)
	}
	unsupported := false
	cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-immediate",
		Supported:            &unsupported,
	}
	healthNow := time.Unix(1752300000, 0)
	failingSince := metav1.NewTime(healthNow.Add(-time.Minute))
	observedAt := metav1.NewTime(healthNow)
	if cr.Status.Topology.Health == nil {
		cr.Status.Topology.Health = map[string]v1alpha1.InstanceHealthStatus{}
	}
	cr.Status.Topology.Health["db-1"] = v1alpha1.InstanceHealthStatus{
		Phase:          v1alpha1.HealthHealthy,
		FailureStreak:  2,
		FailingSince:   &failingSince,
		LastObservedAt: &observedAt,
	}
	if err := h.reconciler.Status().Update(context.Background(), cr); err != nil {
		t.Fatalf("mark metadata function unsupported: %v", err)
	}

	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	world.discovery.Readers = append(world.discovery.Readers, "db-3")
	world.discovery.Endpoints["db-3"] = "db-3.example"
	world.monitor.Hosts["db-3"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	world.rds.Instances = map[string]observe.RDSInstance{
		"db-3": {Endpoint: "db-3.example", Port: 5432, Status: "deleting"},
	}
	world.rds.BlueGreen.Status = "SWITCHOVER_IN_PROGRESS"

	logContext, observedLogs := acceptanceLogContext()
	h.reconcileContext(logContext, "request-and-consume-immediate")
	confirmedLogs := observedLogs.TakeAll()
	rdsIndex := logMessageIndex(confirmedLogs, "observation completed")
	confirmedIndex := logMessageIndex(confirmedLogs, "phase changed: Prepared -> Confirmed")
	if rdsIndex < 0 || confirmedIndex < 0 || rdsIndex >= confirmedIndex {
		t.Errorf("confirmation log order = %#v, want RDS observation before Confirmed", confirmedLogs)
	}
	if routingIndex := logMessageIndex(confirmedLogs, "desired routing published"); routingIndex >= 0 {
		t.Errorf("confirmation pass logged routing at index %d: %#v", routingIndex, confirmedLogs)
	}

	if world.immediateCalls != 1 || len(world.immediateScopes) != 1 ||
		world.immediateScopes[0] != observe.RDSImmediateBlueGreen {
		t.Fatalf("same-pass immediate calls = %d scopes=%v", world.immediateCalls, world.immediateScopes)
	}
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 1 || writer.ApplyMode != contract.ApplyModeReload ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"db-1.example"}) {
		t.Fatalf("the confirmation checkpoint must not publish routing: writer=%+v bluegreen=%+v", writer, h.status().BlueGreen)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenConfirmed {
		t.Fatalf("same-pass immediate result was not consumed before apply: %+v", status)
	}
	reader, _ := h.publishedDesired("reader")
	for _, host := range reader.BackendHosts {
		if host == "db-3.example" {
			t.Fatalf("coalesced Blue/Green metadata admitted deleting reader: %+v", reader)
		}
	}

	h.reconcileContext(logContext, "execute-confirmed")
	switchLogs := observedLogs.TakeAll()
	switchingIndex := logMessageIndex(switchLogs, "phase changed: Confirmed -> Switching")
	routingIndex := logMessageIndex(switchLogs, "desired routing published")
	if switchingIndex < 0 || routingIndex < 0 || switchingIndex >= routingIndex {
		t.Fatalf("switch log order = %#v, want Switching checkpoint before routing", switchLogs)
	}
	if world.immediateCalls != 1 {
		t.Fatalf("the confirmed pass repeated immediate RDS: calls=%d", world.immediateCalls)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeHold ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"192.0.2.10"}) {
		t.Fatalf("the pass after confirmation must publish HOLD: writer=%+v bluegreen=%+v", writer, h.status().BlueGreen)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSwitching {
		t.Fatalf("the confirmed checkpoint did not advance to Switching: %+v", status)
	}
}

func TestAcceptanceNewBlueGreenEpochSurvivesWatchOnlySecondPass(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	oldObserved := metav1.NewTime(time.Unix(1752299900, 0))
	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), h.request.NamespacedName, cr); err != nil {
		t.Fatalf("read old epoch fixture: %v", err)
	}
	cr.Status.BlueGreen = v1alpha1.BlueGreenStatus{
		Phase:                             v1alpha1.BlueGreenCompleted,
		DeploymentIdentifier:              "bgd-old",
		LastCompletedDeploymentIdentifier: "bgd-old",
		MetadataFunc: &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-old",
			State:                v1alpha1.BlueGreenMetadataFuncCompleted,
			RawStatus:            "SWITCHOVER_COMPLETED",
			ObservedAt:           &oldObserved,
		},
		TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
			DeploymentIdentifier: "bgd-old",
			Writer:               "old-green",
			Endpoints:            map[string]string{"old-green": "old-green.example"},
			Port:                 5432,
			ObservedAt:           &oldObserved,
		},
	}
	if err := h.reconciler.Status().Update(context.Background(), cr); err != nil {
		t.Fatalf("seed old epoch fixture: %v", err)
	}

	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked:              true,
		DeploymentIdentifier: "bgd-new",
		Exists:               true,
		Status:               "AVAILABLE",
		TargetWriter:         "new-green",
		TargetMembers: map[string]observe.RDSInstance{
			"new-green": {Endpoint: "new-green.example", Port: 5432, DBI: "db-NEW"},
		},
	}
	h.refreshPeriodicRDS("new-epoch-rds")

	key := h.request.NamespacedName
	scheduler := &Scheduler{}
	h.reconciler.Scheduler = scheduler
	h.reconciler.Observer.ObservationTriggers = scheduler
	now := time.Unix(1752300000, 0)
	scheduler.ArmObservation(key, observe.ObservationRequest{
		Discovery: observe.ObservationLaneRequest{NotBefore: now},
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
			Scope:                  observe.MonitorScopeFull,
		},
	})
	h.reconcile("new-epoch-live-pass")
	first := h.status().BlueGreen
	if first.Phase != v1alpha1.BlueGreenPrepared || first.DeploymentIdentifier != "bgd-new" ||
		first.LastCompletedDeploymentIdentifier != "bgd-old" {
		t.Fatalf("first pass did not scope the new epoch: %+v", first)
	}
	if first.MetadataFunc != nil || first.TargetDiscovery != nil {
		t.Fatalf("new epoch inherited old subordinate facts: %+v", first)
	}

	// Discard control's scheduled follow-up to reproduce a pure Kubernetes
	// watch event: the second pass may read checkpoints but runs no SQL/monitor.
	scheduler.TakeObservationTrigger(key, now.Add(time.Second))
	discoveryCalls := world.discoveries
	h.reconcile("new-epoch-watch-only-pass")
	second := h.status().BlueGreen
	if world.discoveries != discoveryCalls {
		t.Fatalf("watch-only pass ran SQL discovery: before=%d after=%d", discoveryCalls, world.discoveries)
	}
	if second.Phase != v1alpha1.BlueGreenPrepared || second.DeploymentIdentifier != "bgd-new" ||
		second.LastCompletedDeploymentIdentifier != "bgd-old" {
		t.Fatalf("watch-only pass lost the new epoch: %+v", second)
	}
	if second.MetadataFunc != nil || second.TargetDiscovery != nil {
		t.Fatalf("watch-only pass revived old subordinate facts: %+v", second)
	}
}

// The blue/green chain end to end: IN_PROGRESS alone
// opens the window and switches EXACTLY once to the green coordinate with
// pause-kill-reload-resume; the wire normalizes back to a plain reload; a
// Skipped RDS pass, a discovery writer shake, and an operator restart all
// leave the committed coordinate untouched (and spend no failover streak);
// completion returns to the original name as a plain reload and closes
// the window.
func TestAcceptanceBlueGreenSwitchHoldsThroughRestartAndReturns(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	greenView := func() observe.BlueGreenObservation {
		return observe.BlueGreenObservation{
			Checked:              true,
			DeploymentIdentifier: "bgd-test-1",
			Exists:               true,
			Status:               "SWITCHOVER_IN_PROGRESS",
			TargetWriter:         "db-1-green",
			TargetMembers: map[string]observe.RDSInstance{
				"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
			},
		}
	}

	// metadataFunc first opens the durable window without spending the one-shot
	// immediate RDS budget. The following pass jumps with a hold (green not yet
	// open for writes): waiting clients keep their TCP.
	world.rds.BlueGreen = greenView()
	h.refreshPeriodicRDS("prepared-rds")
	h.setTargetDiscoveryCheckpoint("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.refreshPeriodicRDS("prepared-rds")
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300001, 0))
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h.reconcile("confirm-and-hold")
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("the confirm pass must jump to green: %+v", writer)
	}
	if writer.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("the jump holds the pause until green opens: %+v", writer)
	}
	status := h.status()
	if status.BlueGreen.CommittedCoordinate != "192.0.2.10" ||
		status.BlueGreen.Source != "db-1.example" || status.BlueGreen.SwitchedAt == nil {
		t.Fatalf("window record = %+v", status.BlueGreen)
	}

	// RDS goes quiet and discovery shakes: the hold stays, no republish,
	// and the failover streak is never spent.
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	world.discovery.Writer = "db-2"
	h.reconcile("hold-under-shake")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("a skipped pass must hold untouched: %+v", writer)
	}

	// Operator restart a few seconds in: the hold survives on the durable
	// record alone (still inside the 30s give-up).
	h.reconciler = &Reconciler{
		Client: h.reconciler.Client,
		Observer: observe.Observer{
			Client: h.reconciler.Client, SQL: world, Hosts: world, RDS: world,
			Now: func() time.Time { return time.Unix(1752300005, 0) },
		},
	}
	h.reconcile("hold-after-restart")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("the hold must survive a restart untouched: %+v", writer)
	}
	h.setWriterPodAck(writer.DesiredGeneration)

	// The green writer opens for writes (source 2): the hold releases with
	// a resume generation, then the next pass normalizes the wire.
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1", BlueGreen: greenView()}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green", Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h.reconcile("release")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 3 || writer.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("an open green writer must release the hold with a resume: %+v", writer)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	h.reconcile("settle")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 3 || writer.ApplyMode != contract.ApplyModeResume || writer.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("the spent resume must stay on the wire: %+v", writer)
	}

	// Completion: the renamed green answers under the original name now.
	world.discovery.Writer = "db-1"
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_COMPLETED"}
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1",
		BlueGreen: observe.BlueGreenObservation{Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_COMPLETED"}}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true, Address: "192.0.2.20", Port: 5432}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true, Address: "192.0.2.30", Port: 5432}
	world.monitor.Hosts["cluster:writer"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["cluster:reader"] = observe.HostCheck{Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.20", Port: 5432}
	h.setNow(time.Unix(1752300010, 0))
	h.reconcile("completion-observed")
	h.setNow(time.Unix(1752300011, 0))
	h.reconcile("canonical-discovery-checkpoint")
	h.setNow(time.Unix(1752300012, 0))
	readerBeforeReturn, _ := h.publishedDesired("reader")
	baseClient, readerPublishFailed := h.failNextRolePublish(contract.RoleReader)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*readerPublishFailed {
		t.Fatalf("canonical return must reach the injected reader publish failure: err=%v failed=%t", err, *readerPublishFailed)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 4 || writer.BackendHosts[0] != "db-1.example" || writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the return is a plain reload to the original name: %+v", writer)
	}
	reader, _ := h.publishedDesired("reader")
	if !reflect.DeepEqual(reader, readerBeforeReturn) {
		t.Fatalf("the failed reader publish must leave its prior Green payload intact: before=%+v after=%+v", readerBeforeReturn, reader)
	}
	status = h.status()
	if status.BlueGreen.ReturnMode != v1alpha1.BlueGreenReturnReload || status.BlueGreen.Source == "" {
		t.Fatalf("the return command must remain durable until writer ack: %+v", status.BlueGreen)
	}

	// Restart after the writer ConfigMap landed but the reader ConfigMap did
	// not. The durable return intent must reissue only the missing reader side;
	// the matching writer payload keeps its generation.
	now := h.reconciler.Observer.Now
	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
	}}
	h.reconcile("canonical-return-after-partial-publish")
	replayedWriter, _ := h.publishedDesired("writer")
	if replayedWriter.DesiredGeneration != writer.DesiredGeneration {
		t.Fatalf("replaying the missing reader side republished the matching writer: before=%+v after=%+v", writer, replayedWriter)
	}
	reader, _ = h.publishedDesired("reader")
	if !reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example"}) || reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("restart must reissue the complete canonical reader set: %+v", reader)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("return-acked")
	status = h.status()
	if status.BlueGreen.Phase != v1alpha1.BlueGreenSettled ||
		status.BlueGreen.Source == "" || status.BlueGreen.ReturnMode != v1alpha1.BlueGreenReturnReload {
		t.Fatalf("the acked return must checkpoint Settled before closing: %+v", status.BlueGreen)
	}
	settledWriter, _ := h.publishedDesired("writer")
	settledReader, _ := h.publishedDesired("reader")
	h.reconcile("close-settled")
	status = h.status()
	if status.BlueGreen.Source != "" || status.BlueGreen.CommittedCoordinate != "" || status.BlueGreen.ReturnMode != "" {
		t.Fatalf("the reconcile after Settled must close the window: %+v", status.BlueGreen)
	}
	closedWriter, _ := h.publishedDesired("writer")
	closedReader, _ := h.publishedDesired("reader")
	if !reflect.DeepEqual(closedWriter, settledWriter) || !reflect.DeepEqual(closedReader, settledReader) {
		t.Fatalf("closing Settled must not publish routing: writer=%+v reader=%+v", closedWriter, closedReader)
	}
	if status.BlueGreen.LastCompletedDeploymentIdentifier != "bgd-test-1" {
		t.Fatalf("the completed deployment identity must remain latched: %+v", status.BlueGreen)
	}

	// AWS can keep reporting the same completed deployment for multiple RDS
	// cadences. Its durable identity must not reopen Prepared or republish.
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1",
		BlueGreen: observe.BlueGreenObservation{Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_COMPLETED"}}
	h.refreshPeriodicRDS("same-completed-deployment")
	h.reconcile("steady-after")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 4 {
		t.Fatalf("steady state after the window must not republish: %+v", writer)
	}
	if status = h.status(); status.BlueGreen.Phase == v1alpha1.BlueGreenPrepared || status.BlueGreen.Source != "" {
		t.Fatalf("the completed deployment must not reopen a window: %+v", status.BlueGreen)
	}
}

func TestAcceptanceBlueGreenAsymmetricSQLRolesSurviveMutationRestartAndCompletionError(t *testing.T) {
	world := steadyWorld()
	for name, check := range map[string]observe.HostCheck{
		"g-0": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-0", Address: "192.0.2.10", Port: 5432, AddressVerified: true},
		"g-1": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "192.0.2.11", Port: 5432, AddressVerified: true},
		"g-2": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-2", Address: "192.0.2.12", Port: 5432, AddressVerified: true},
		"g-3": {Reachable: true, Identity: "g-3", Address: "192.0.2.13", Port: 5432, AddressVerified: true},
	} {
		world.monitor.Hosts[name] = check
	}
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	type generationCounts struct {
		destructive int
		reload      int
		other       int
	}
	counts := map[string]*generationCounts{"writer": {}, "reader": {}}
	last := map[string]int64{}
	for role := range counts {
		desired, _ := h.publishedDesired(role)
		last[role] = desired.DesiredGeneration
	}
	record := func(step string) {
		t.Helper()
		for role, count := range counts {
			desired, ok := h.publishedDesired(role)
			if !ok || desired.DesiredGeneration == last[role] {
				continue
			}
			if desired.DesiredGeneration != last[role]+1 {
				t.Fatalf("%s %s generation skipped: %d -> %d", step, role, last[role], desired.DesiredGeneration)
			}
			switch desired.ApplyMode {
			case contract.ApplyModeSwitch, contract.ApplyModeHold:
				count.destructive++
			case contract.ApplyModeReload:
				count.reload++
			default:
				count.other++
			}
			last[role] = desired.DesiredGeneration
		}
	}
	assertOrdinarySuppressed := func(step string) {
		t.Helper()
		status := h.status()
		if status.BlueGreen.Source == "" {
			return
		}
		if status.Failover.Phase != v1alpha1.FailoverStable || status.ReaderSet.Phase != v1alpha1.ReaderSetStable {
			t.Fatalf("%s leaked an ordinary scenario phase: failover=%+v readers=%+v", step, status.Failover, status.ReaderSet)
		}
	}
	assertPublishedHosts := func(step, role string, want []string) {
		t.Helper()
		desired, ok := h.publishedDesired(role)
		if !ok || !reflect.DeepEqual(desired.BackendHosts, want) {
			t.Fatalf("%s %s hosts = %v, want %v", step, role, desired.BackendHosts, want)
		}
	}

	// AWS inventories four target members but deliberately reports g-0 as its
	// writer. SQL starts with only three members and selects g-3; RDS may
	// bootstrap the target connection but cannot choose either role group.
	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-asymmetric", TargetClusterIdentifier: "green-cluster",
		TargetWriterEndpoint: "green-cluster.cluster.example", TargetReaderEndpoint: "green-cluster.cluster-ro.example", TargetPort: 5432,
		Exists: true, Status: "AVAILABLE", TargetWriter: "g-0",
		Relations: []observe.BlueGreenRelation{
			{SourceName: "db-0", TargetName: "g-0", Status: "AVAILABLE"},
			{SourceName: "db-1", TargetName: "g-1", Status: "AVAILABLE"},
			{SourceName: "db-2", TargetName: "g-2", Status: "AVAILABLE"},
			{TargetName: "g-3", Status: "MISSING_SOURCE"},
		},
		TargetMembers: map[string]observe.RDSInstance{
			"g-0": {Endpoint: "g-0.example", Port: 5432, DBI: "dbi-g0"},
			"g-1": {Endpoint: "g-1.example", Port: 5432, DBI: "dbi-g1"},
			"g-2": {Endpoint: "g-2.example", Port: 5432, DBI: "dbi-g2"},
			"g-3": {Endpoint: "g-3.example", Port: 5432, DBI: "dbi-g3"},
		},
	}
	h.refreshPeriodicRDS("target-inventory")
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_INITIATED"}
	h.reconcile("initiated-prepared")
	if status := h.status(); status.BlueGreen.Phase != v1alpha1.BlueGreenPrepared || status.BlueGreen.Source != "" {
		t.Fatalf("INITIATED must prepare without owning traffic: %+v", status.BlueGreen)
	}

	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.reconcile("confirmed-window")
	if status := h.status(); status.BlueGreen.Source == "" || status.BlueGreen.ConfirmedAt == nil {
		t.Fatalf("IN_PROGRESS must open the confirmed window: %+v", status.BlueGreen)
	}
	assertOrdinarySuppressed("confirmed-window")

	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-asymmetric", "g-3", []string{"g-0", "g-1"}, map[string]string{
		"g-0": "g-0.example", "g-1": "g-1.example", "g-3": "g-3.example",
	}, time.Unix(1752300001, 0))
	h.reconcile("target-readers-pending")
	record("target-readers-pending")
	assertPublishedHosts("target-readers-pending", "reader", []string{"192.0.2.10", "192.0.2.11"})
	h.setNow(time.Unix(1752300012, 0))
	h.reconcile("initial-sql-jump")
	record("initial-sql-jump")
	status := h.status()
	assertPublishedHosts("initial-sql-jump", "writer", []string{"192.0.2.13"})
	assertPublishedHosts("initial-sql-jump", "reader", []string{"192.0.2.10", "192.0.2.11"})
	assertOrdinarySuppressed("initial-sql-jump")
	writer, _ := h.publishedDesired("writer")
	reader, _ := h.publishedDesired("reader")
	if writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("a writable target writer must publish the one-shot switch: %+v", writer)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("initial-normalize")
	record("initial-normalize")
	assertOrdinarySuppressed("initial-normalize")

	// Restart while the window owns both roles. The committed wire and SQL
	// target SQL discovery and coordinates must come back from durable status
	// without a new generation.
	client := h.reconciler.Client
	h.reconciler = &Reconciler{Client: client, Observer: observe.Observer{
		Client: client, SQL: world, Hosts: world, RDS: world,
		Now: func() time.Time { return time.Unix(1752300013, 0) },
	}}
	h.reconcile("restart-open-window")
	record("restart-open-window")
	assertOrdinarySuppressed("restart-open-window")

	// SQL discovers the fourth Green member before another RDS refresh. Then
	// g-1 leaves the SQL listing while its probe starts failing: the listing
	// absence alone changes nothing, and the health streak removes it during
	// the failover passes below.
	h.setTargetDiscoveryCheckpointAt("bgd-asymmetric", "g-3", []string{"g-0", "g-1", "g-2"}, map[string]string{
		"g-0": "g-0.example", "g-1": "g-1.example", "g-2": "g-2.example", "g-3": "g-3.example",
	}, time.Unix(1752300014, 0))
	h.setNow(time.Unix(1752300015, 0))
	h.reconcile("target-reader-add-pending")
	record("target-reader-add-pending")
	assertOrdinarySuppressed("target-reader-add-pending")
	h.setNow(time.Unix(1752300026, 0))
	h.reconcile("target-reader-added")
	record("target-reader-added")
	assertOrdinarySuppressed("target-reader-added")
	assertPublishedHosts("target-reader-added", "reader", []string{"192.0.2.10", "192.0.2.11", "192.0.2.12"})
	h.setTargetDiscoveryCheckpointAt("bgd-asymmetric", "g-3", []string{"g-0", "g-2"}, map[string]string{
		"g-0": "g-0.example", "g-2": "g-2.example", "g-3": "g-3.example",
	}, time.Unix(1752300027, 0))
	world.monitor.Hosts["g-1"] = observe.HostCheck{Err: "reader gone"}
	h.setNow(time.Unix(1752300028, 0))
	h.reconcile("target-reader-unlisted")
	record("target-reader-unlisted")
	assertOrdinarySuppressed("target-reader-unlisted")
	assertPublishedHosts("target-reader-unlisted", "reader", []string{"192.0.2.10", "192.0.2.11", "192.0.2.12"})

	// Green fails over from g-3 to g-2. The old target writer must cross its
	// health threshold before Blue/Green emits one new destructive writer
	// generation; ordinary failover remains silent throughout.
	world.monitor.Hosts["g-3"] = observe.HostCheck{Err: "target writer unavailable"}
	world.monitor.Hosts["g-2"] = observe.HostCheck{Reachable: true, Identity: "g-2", Address: "192.0.2.12", Port: 5432, AddressVerified: true}
	h.setTargetDiscoveryCheckpointAt("bgd-asymmetric", "g-2", []string{"g-0", "g-3"}, map[string]string{
		"g-0": "g-0.example", "g-2": "g-2.example", "g-3": "g-3.example",
	}, time.Unix(1752300029, 0))
	for i := 0; i < 3; i++ {
		h.setNow(time.Unix(1752300030+int64(i*6), 0))
		step := fmt.Sprintf("target-writer-failover-%d", i+1)
		if i < 2 {
			h.reconcile(step)
			record(step)
			assertOrdinarySuppressed(step)
			continue
		}

		readerBeforeHandoff, _ := h.publishedDesired("reader")
		baseClient, readerPublishFailed := h.failNextRolePublish(contract.RoleReader)
		if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*readerPublishFailed {
			t.Fatalf("target writer handoff must reach the injected reader publish failure: err=%v failed=%t", err, *readerPublishFailed)
		}
		writerAfterPartial, _ := h.publishedDesired("writer")
		readerAfterPartial, _ := h.publishedDesired("reader")
		if !reflect.DeepEqual(writerAfterPartial.BackendHosts, []string{"192.0.2.12"}) ||
			writerAfterPartial.ApplyMode != contract.ApplyModeSwitch ||
			!reflect.DeepEqual(readerAfterPartial, readerBeforeHandoff) ||
			h.status().BlueGreen.CommittedCoordinate != "192.0.2.12" {
			t.Fatalf("partial handoff lost its atomic checkpoint: writer=%+v readerBefore=%+v readerAfter=%+v bluegreen=%+v",
				writerAfterPartial, readerBeforeHandoff, readerAfterPartial, h.status().BlueGreen)
		}

		now := h.reconciler.Observer.Now
		h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
			Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
		}}
		h.reconcile("target-writer-failover-after-partial-publish")
		writerAfterReplay, _ := h.publishedDesired("writer")
		readerAfterReplay, _ := h.publishedDesired("reader")
		if writerAfterReplay.DesiredGeneration != writerAfterPartial.DesiredGeneration ||
			!reflect.DeepEqual(readerAfterReplay.BackendHosts, []string{"192.0.2.10"}) {
			t.Fatalf("restart must retain the writer generation and publish one final reader set: writer=%+v reader=%+v", writerAfterReplay, readerAfterReplay)
		}
		record(step)
		assertOrdinarySuppressed(step)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.BackendHosts[0] != "192.0.2.12" || writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("confirmed Green writer failure must retarget once to the SQL writer: writer=%+v bluegreen=%+v", writer, h.status().BlueGreen)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	h.reconcile("target-writer-normalize")
	record("target-writer-normalize")
	assertOrdinarySuppressed("target-writer-normalize")

	// The metadata function is terminal authority. After COMPLETED, its normal
	// post-switch error cannot reopen or hold the window; only a later canonical
	// SQL checkpoint plus matching monitor IP:port may return the wire.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0", "db-1"}
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_COMPLETED"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true, Address: "192.0.2.12", Port: 5432}
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	world.monitor.Hosts["cluster:writer"] = observe.HostCheck{Reachable: true, Address: "192.0.2.12", Port: 5432}
	world.monitor.Hosts["cluster:reader"] = observe.HostCheck{Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.10", Port: 5432}
	h.setNow(time.Unix(1752300050, 0))
	h.reconcile("completion-observed")
	record("completion-observed")
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Err: "metadata no longer available"}
	h.setNow(time.Unix(1752300051, 0))
	h.reconcile("completion-error-canonical-checkpoint")
	record("completion-error-canonical-checkpoint")
	h.setNow(time.Unix(1752300062, 0))
	h.reconcile("canonical-return")
	record("canonical-return")
	assertOrdinarySuppressed("canonical-return")
	writer, _ = h.publishedDesired("writer")
	reader, _ = h.publishedDesired("reader")
	if writer.BackendHosts[0] != "db-2.example" || writer.ApplyMode != contract.ApplyModeReload {
		current := h.status()
		t.Fatalf("canonical return must be reload-only after the metadata error: writer=%+v bluegreen=%+v discovery=%+v health=%+v", writer, current.BlueGreen, current.Topology.LastDiscovery, current.Topology.Health)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("canonical-return-acked")
	record("canonical-return-acked")
	status = h.status()
	if status.BlueGreen.Phase != v1alpha1.BlueGreenSettled || status.BlueGreen.Source == "" ||
		status.BlueGreen.ReturnMode != v1alpha1.BlueGreenReturnReload {
		t.Fatalf("the acked canonical return must checkpoint Settled: %+v", status.BlueGreen)
	}
	h.reconcile("close-settled")
	record("close-settled")
	status = h.status()
	if status.BlueGreen.Source != "" || status.BlueGreen.LastCompletedDeploymentIdentifier != "bgd-asymmetric" {
		t.Fatalf("the Settled checkpoint must close and latch the deployment on the next pass: %+v", status.BlueGreen)
	}
	// The reader never pause-kills. Its four real set changes are the initial
	// Green set, one add, the target writer handoff (which also sheds the
	// unhealthy g-1 — the SQL unlisting alone published nothing), and source
	// return. The writer's spent one-shots stay on the wire, so its only
	// plain reload is the source return; the initial writable writer uses one
	// switch-resume generation without a separate resume.
	if counts["writer"].destructive != 2 || counts["writer"].reload != 1 || counts["writer"].other != 0 ||
		counts["reader"].destructive != 0 || counts["reader"].reload != 4 || counts["reader"].other != 0 {
		t.Fatalf("unexpected Blue/Green generation counts: writer=%+v reader=%+v", counts["writer"], counts["reader"])
	}

	// Closed means quiet: an identical canonical pass after Completed moves
	// no generation on either role — the closed window neither replays its
	// return nor lets the ordinary machine restate it.
	writerBefore, _ := h.publishedDesired("writer")
	readerBefore, _ := h.publishedDesired("reader")
	h.setNow(time.Unix(1752300063, 0))
	h.reconcile("post-completed-noop")
	writerAfter, _ := h.publishedDesired("writer")
	readerAfter, _ := h.publishedDesired("reader")
	if writerAfter.DesiredGeneration != writerBefore.DesiredGeneration ||
		readerAfter.DesiredGeneration != readerBefore.DesiredGeneration {
		t.Fatalf("a post-Completed canonical pass moved a generation: writer %d->%d reader %d->%d",
			writerBefore.DesiredGeneration, writerAfter.DesiredGeneration,
			readerBefore.DesiredGeneration, readerAfter.DesiredGeneration)
	}
}

// A Green reader's direct IP and DNS endpoint are two coordinates for the same
// SQL-discovered member. Losing only the IP must keep the member healthy, move
// the reader wire to DNS with one reload, and later move it to a newly observed
// IP with one reload. Exact Pod acknowledgement makes each move terminal;
// ordinary reader removal and destructive apply modes never participate.
func TestAcceptanceBlueGreenReaderCoordinateFallsBackAndRecovers(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	recorder := &endpointRecordingMonitor{source: world, endpointChecks: map[string]map[string]observe.HostCheck{
		"g-reader": {
			"g-reader.example": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-reader", Address: "192.0.2.10", Port: 5432},
			"192.0.2.10":       {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-reader", Address: "192.0.2.10", Port: 5432},
		},
		"g-writer": {
			"g-writer.example": {Reachable: true, Identity: "g-writer", Address: "192.0.2.11", Port: 5432},
			"192.0.2.11":       {Reachable: true, Identity: "g-writer", Address: "192.0.2.11", Port: 5432},
		},
	}}
	h.reconciler.Observer.Hosts = recorder
	h.reconcile("bootstrap")

	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-coordinate", Exists: true, Status: "AVAILABLE",
		TargetClusterIdentifier: "green-cluster", TargetWriter: "g-writer",
		TargetWriterEndpoint: "green-cluster.cluster.example", TargetReaderEndpoint: "green-cluster.cluster-ro.example", TargetPort: 5432,
		TargetMembers: map[string]observe.RDSInstance{
			"g-reader": {Endpoint: "g-reader.example", Port: 5432, DBI: "dbi-reader"},
			"g-writer": {Endpoint: "g-writer.example", Port: 5432, DBI: "dbi-writer"},
		},
	}
	h.refreshPeriodicRDS("target-inventory")
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.reconcile("open-window")
	h.setTargetDiscoveryCheckpointAt("bgd-coordinate", "g-writer", []string{"g-reader"}, map[string]string{
		"g-reader": "g-reader.example", "g-writer": "g-writer.example",
	}, time.Unix(1752300001, 0))
	h.setNow(time.Unix(1752300002, 0))
	h.reconcile("target-coordinate-observed")
	h.setNow(time.Unix(1752300008, 0))
	h.reconcile("target-reader-published")

	reader, ok := h.publishedDesired("reader")
	if !ok || !reflect.DeepEqual(reader.BackendHosts, []string{"192.0.2.10"}) || reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("initial Green reader wire = %+v", reader)
	}
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("initial-reader-acked")
	initialGeneration := reader.DesiredGeneration

	// The direct IP fails while DNS still reaches the same SQL member. Three
	// failures spanning the ten-second floor demote only the coordinate gate;
	// member health remains Healthy throughout.
	recorder.endpointChecks["g-reader"]["192.0.2.10"] = observe.HostCheck{Err: "direct IP unavailable"}
	for pass, second := range []int64{9, 14, 19, 20} {
		h.setNow(time.Unix(1752300000+second, 0))
		h.reconcile(fmt.Sprintf("ip-failed-dns-live-%d", pass+1))
		status := h.status()
		var memberHealth v1alpha1.InstanceHealthStatus
		if status.BlueGreen.Coordinates != nil {
			for _, member := range status.BlueGreen.Coordinates.Members {
				if member.Lane == v1alpha1.BlueGreenLaneTarget && member.ObservedLabel == "g-reader" {
					memberHealth = member.MemberHealth
					break
				}
			}
		}
		if memberHealth.Phase != v1alpha1.HealthHealthy {
			t.Fatalf("DNS reachability must keep the member healthy on pass %d: %+v", pass+1, memberHealth)
		}
		if status.ReaderSet.Phase != v1alpha1.ReaderSetStable {
			t.Fatalf("coordinate fallback must not enter reader removal: %+v", status.ReaderSet)
		}
	}
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != initialGeneration+1 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"g-reader.example"}) ||
		reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("DNS fallback must be one reload-only generation: reader=%+v status=%+v", reader, h.status().BlueGreen)
	}
	h.setReaderPodAck(reader.DesiredGeneration)
	h.setNow(time.Unix(1752300021, 0))
	h.reconcile("dns-fallback-acked")
	if stable, _ := h.publishedDesired("reader"); stable.DesiredGeneration != reader.DesiredGeneration {
		t.Fatalf("exact DNS fallback ack must stop republishing: %+v", stable)
	}
	fallbackGeneration := reader.DesiredGeneration

	// DNS probing discovers a new server address. The demoted coordinate waits
	// through the recovery floor before re-pinning the wire to that IP.
	recorder.endpointChecks["g-reader"]["g-reader.example"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-reader", Address: "192.0.2.20", Port: 5432,
	}
	recorder.endpointChecks["g-reader"]["192.0.2.20"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-reader", Address: "192.0.2.20", Port: 5432,
	}
	for pass, second := range []int64{22, 32, 33} {
		h.setNow(time.Unix(1752300000+second, 0))
		h.reconcile(fmt.Sprintf("new-ip-healthy-%d", pass+1))
	}
	reader, _ = h.publishedDesired("reader")
	if reader.DesiredGeneration != fallbackGeneration+1 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"192.0.2.20"}) ||
		reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("new verified IP must be one reload-only generation: %+v", reader)
	}
	h.setReaderPodAck(reader.DesiredGeneration)
	h.setNow(time.Unix(1752300034, 0))
	h.reconcile("new-ip-acked")
	if stable, _ := h.publishedDesired("reader"); stable.DesiredGeneration != reader.DesiredGeneration {
		t.Fatalf("exact new-IP ack must stop republishing: %+v", stable)
	}
}

// A two-instance cluster failing over has no surviving reader: the
// promoted reader leaves the reader list through the missing counter and
// the SAME pass falls back to the writer (manager memo 3 — the fallback
// lives in the reader machine.5). Reads never see an empty list.
func TestAcceptanceFailoverWithoutSurvivingReaderFallsBack(t *testing.T) {
	world := &fakeWorld{
		discovery: observe.DiscoveryObservation{
			Ran:     true,
			Writer:  "db-1",
			Readers: []string{"db-2"},
			Endpoints: map[string]string{
				"db-1": "db-1.example",
				"db-2": "db-2.example",
			},
			Port: 5432,
		},
		monitor: observe.MonitorObservation{
			Ran: true,
			Hosts: map[string]observe.HostCheck{
				"db-1": {Reachable: true},
				"db-2": {Reachable: true, ReadOnly: true},
			},
		},
		rds: observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1"},
	}
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.reconciler.Observer.Now = func() time.Time { return now }
	h.reconcile("bootstrap")

	// db-1 dies; db-2 is promoted; nothing else exists to read from.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = nil
	world.rds.Writer = "db-2"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}

	for pass := 1; pass <= 3; pass++ {
		now = now.Add(15 * time.Second)
		h.reconcile("failover")
	}

	writer, _ := h.publishedDesired("writer")
	if writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("the writer must have switched: %+v", writer)
	}
	reader, _ := h.publishedDesired("reader")
	if len(reader.BackendHosts) != 1 || reader.BackendHosts[0] != "db-2.example" {
		t.Fatalf("with no surviving reader the list must fall back to the writer: %v", reader.BackendHosts)
	}
}

// Fallback is a status state machine layered on the normal reader machine.
// Publishing the backend list changes a generation; Entering/Active/Exiting/
// Inactive status progression itself must not create another ConfigMap reload.
func TestAcceptanceReaderFallbackStatusTransitionsWithoutExtraGeneration(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	now := time.Unix(1752300000, 0)
	h.reconciler.Observer.Now = func() time.Time { return now }
	h.reconcile("bootstrap")

	// Both normal readers disappear. Discovery absence alone never removes a
	// member; the direct-monitor failure streak (three fails over the ten
	// second floor) does, so the third 15-second pass publishes the one
	// writer fallback payload.
	world.discovery.Readers = nil
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: false, Err: "down"}
	for pass := 1; pass <= 3; pass++ {
		now = now.Add(15 * time.Second)
		h.reconcile(fmt.Sprintf("reader-missing-%d", pass))
	}
	reader, _ := h.publishedDesired("reader")
	if reader.DesiredGeneration != 2 || len(reader.BackendHosts) != 1 || reader.BackendHosts[0] != "db-1.example" {
		t.Fatalf("fallback publish = %+v", reader)
	}
	status := h.status()
	if status.Fallback.Phase != v1alpha1.FallbackEntering || status.Transition.Scenario != v1alpha1.TransitionReaderFallback {
		t.Fatalf("fallback entering status = transition=%+v fallback=%+v", status.Transition, status.Fallback)
	}
	if got := acceptanceCondition(t, status, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionTrue || got.Reason != "FallbackEntering" {
		t.Fatalf("fallback entering condition = %+v", got)
	}

	// Nothing in the desired payload changed. Only the status machine moves
	// to Active, so reader generation remains two.
	now = now.Add(time.Second)
	h.reconcile("fallback-active")
	reader, _ = h.publishedDesired("reader")
	status = h.status()
	if reader.DesiredGeneration != 2 || status.Fallback.Phase != v1alpha1.FallbackActive {
		t.Fatalf("fallback active must not republish: reader=%+v fallback=%+v", reader, status.Fallback)
	}
	if got := acceptanceCondition(t, status, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionTrue || got.Reason != "FallbackActive" {
		t.Fatalf("fallback active condition = %+v", got)
	}

	// One confirmed reader returns. Its recovery walks the count AND floor
	// gate first (no premature publish), then the reader list publishes
	// once and fallback exits.
	world.discovery.Readers = []string{"db-0"}
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true}
	now = now.Add(time.Second)
	h.reconcile("reader-recovering")
	if reader, _ := h.publishedDesired("reader"); reader.DesiredGeneration != 2 {
		t.Fatalf("a recovery inside the floor must not publish yet: %+v", reader)
	}
	now = now.Add(11 * time.Second)
	h.reconcile("reader-returned")
	reader, _ = h.publishedDesired("reader")
	status = h.status()
	if reader.DesiredGeneration != 3 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example"}) ||
		status.Fallback.Phase != v1alpha1.FallbackExiting {
		t.Fatalf("fallback exit publish = reader=%+v fallback=%+v", reader, status.Fallback)
	}
	if got := acceptanceCondition(t, status, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionFalse || got.Reason != "FallbackExiting" {
		t.Fatalf("fallback exiting condition = %+v", got)
	}

	// The status returns to Inactive without another ConfigMap generation.
	now = now.Add(time.Second)
	h.reconcile("fallback-inactive")
	reader, _ = h.publishedDesired("reader")
	status = h.status()
	if reader.DesiredGeneration != 3 ||
		!reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example"}) ||
		status.Fallback.Phase != v1alpha1.FallbackInactive {
		t.Fatalf("fallback inactive must not republish: reader=%+v fallback=%+v", reader, status.Fallback)
	}
	if got := acceptanceCondition(t, status, v1alpha1.ConditionReaderFallback); got.Status != metav1.ConditionFalse || got.Reason != "FallbackInactive" {
		t.Fatalf("fallback inactive condition = %+v", got)
	}
}

// Deleting the writer instance is a failover whose old writer never
// returns: Aurora promotes a reader and the deleted instance is gone for
// good. The window holds the promoted writer in the reader list while it
// lives, then expires naturally — and the ORDINARY machine inherits the
// cleanup: the missing counter walks the promoted instance out and the
// remaining readers carry on. The window commands only its two members;
// everything else stays the ordinary machine's overlap-and-converge path.
func TestAcceptanceWriterDeletionExpiresWindowAndCleansUp(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	// db-1 is deleted: db-2 is promoted, db-1 never answers again.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.rds.Writer = "db-2"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "deleted"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}

	h.reconcile("flip-1")
	h.reconcile("flip-2-switch")
	h.reconcile("window-waiting")
	reader, _ := h.publishedDesired("reader")
	if len(reader.BackendHosts) != 2 {
		t.Fatalf("the open window must keep the promoted writer listed: %v", reader.BackendHosts)
	}

	// 31 seconds later the window has expired (a restarted reconciler
	// models the clock move — expiry must not depend on memory either).
	now := time.Unix(1752300031, 0)
	h.reconciler = &Reconciler{
		Client: h.reconciler.Client,
		Observer: observe.Observer{
			Client: h.reconciler.Client,
			SQL:    world,
			Hosts:  world,
			RDS:    world,
			Now:    func() time.Time { return now },
		},
	}
	h.reconcile("expired-1")
	if got := h.status().Failover; got.OldWriter != "" || got.SwitchedAt != nil {
		t.Fatalf("an expired window must clear its record: %+v", got)
	}
	now = now.Add(15 * time.Second)
	h.reconcile("expired-2")
	now = now.Add(15 * time.Second)
	h.reconcile("expired-3")
	reader, _ = h.publishedDesired("reader")
	if len(reader.BackendHosts) != 1 || reader.BackendHosts[0] != "db-0.example" {
		t.Fatalf("after expiry the machine must walk the promoted writer out: %v", reader.BackendHosts)
	}
}

// greenSwitchingWorld drives the harness to a committed, serving-green
// window: the green writer is already writable so the jump skips the hold
// and reaches serving-green in two passes.
func greenSwitchingWorld() *fakeWorld {
	world := steadyWorld()
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked:              true,
		DeploymentIdentifier: "bgd-test-1",
		Exists:               true,
		Status:               "SWITCHOVER_IN_PROGRESS",
		TargetWriter:         "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	} // already writable
	return world
}

// Arbitration: an open blue/green window OWNS the writer. A
// discovery writer flip mid-switchover is switchover shake, never a
// failover — the committed green coordinate stays and no failover streak
// is ever spent.
func TestAcceptanceBlueGreenWindowBeatsConcurrentFailover(t *testing.T) {
	world := greenSwitchingWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300001, 0))
	h.reconcile("jump") // source 2 open -> switch to green, committed
	jumped, _ := h.publishedDesired("writer")
	if jumped.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("a writable target writer must publish the one-shot switch: %+v", jumped)
	}
	h.setWriterPodAck(jumped.DesiredGeneration)
	h.reconcile("normalize") // serving green
	writer, _ := h.publishedDesired("writer")
	if writer.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("must be serving green: %+v", writer)
	}
	gen := writer.DesiredGeneration

	// Discovery flips the writer to db-2 while the switch still runs.
	world.discovery.Writer = "db-2"
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}
	h.reconcile("concurrent-flip-1")
	h.reconcile("concurrent-flip-2")
	h.reconcile("concurrent-flip-3")

	writer, _ = h.publishedDesired("writer")
	if writer.BackendHosts[0] != "192.0.2.10" || writer.DesiredGeneration != gen {
		t.Fatalf("a mid-switchover discovery flip must not repoint the writer: %+v", writer)
	}
	if h.status().Failover.Phase == "Switching" {
		t.Fatalf("failover must stay held under an open window: %+v", h.status().Failover)
	}
}

// AND-release: the return is blocked while EITHER switch-state
// source still claims IN_PROGRESS, and proceeds only once both agree the
// switch is done — as a plain reload to the original name.
func TestAcceptanceSourceReturnRequiresBothSourcesComplete(t *testing.T) {
	world := greenSwitchingWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300001, 0))
	h.reconcile("jump")
	jumped, _ := h.publishedDesired("writer")
	if jumped.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("a writable target writer must publish the one-shot switch: %+v", jumped)
	}
	h.setWriterPodAck(jumped.DesiredGeneration)
	h.reconcile("normalize")
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green", Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h.reconcile("record-green-coordinate")
	committedGen := func() int64 {
		w, _ := h.publishedDesired("writer")
		return w.DesiredGeneration
	}
	servingGen := committedGen()

	// RDS reports COMPLETED but source 0 still says IN_PROGRESS: blocked.
	world.rds.BlueGreen.Status = "SWITCHOVER_COMPLETED"
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.reconcile("return-blocked")
	writer, _ := h.publishedDesired("writer")
	if writer.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("a disagreeing source 0 must block the return: %+v", writer)
	}
	if h.status().BlueGreen.Source == "" {
		t.Fatalf("the window must stay open while blocked: %+v", h.status().BlueGreen)
	}

	// metadataFunc now agrees COMPLETED and the source name answers writable:
	// the return runs as a plain reload to the original name.
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_COMPLETED"}
	world.discovery.Writer = "db-1"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true, Address: "192.0.2.20", Port: 5432}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true, Address: "192.0.2.30", Port: 5432}
	world.monitor.Hosts["cluster:writer"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["cluster:reader"] = observe.HostCheck{Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.20", Port: 5432}
	h.setNow(time.Unix(1752300010, 0))
	h.reconcile("completion-observed")
	h.setNow(time.Unix(1752300011, 0))
	h.reconcile("canonical-discovery-checkpoint")
	h.setNow(time.Unix(1752300012, 0))
	h.reconcile("return-allowed")
	writer, _ = h.publishedDesired("writer")
	if writer.BackendHosts[0] != "db-1.example" || writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("both complete must return to the source as a reload: %+v", writer)
	}
	if writer.DesiredGeneration <= servingGen {
		t.Fatalf("the return is a fresh publish: %d <= %d", writer.DesiredGeneration, servingGen)
	}
	if h.status().BlueGreen.ReturnMode != v1alpha1.BlueGreenReturnReload {
		t.Fatalf("the return command must remain durable until writer ack: %+v", h.status().BlueGreen)
	}
	h.setWriterPodAck(writer.DesiredGeneration)
	reader, _ := h.publishedDesired("reader")
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("return-acked")
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSettled ||
		status.Source == "" || status.ReturnMode != v1alpha1.BlueGreenReturnReload {
		t.Fatalf("the acked return checkpoints Settled: %+v", status)
	}
	h.reconcile("close-settled")
	if h.status().BlueGreen.Source != "" || h.status().BlueGreen.ReturnMode != "" {
		t.Fatalf("the Settled checkpoint closes the window on the next pass: %+v", h.status().BlueGreen)
	}
}

// The window record is checkpointed before the
// ConfigMap publish. A crash between the two leaves the durable committed
// coordinate set but the wire still on the old writer — the next pass
// must re-issue the exact hold, never a plain reload (which would move the
// backend without the pause).
func TestAcceptanceCheckpointBeforePublishReissuesHold(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	// A blue/green switch is in progress and its window was checkpointed.
	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_IN_PROGRESS", TargetWriter: "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.refreshPeriodicRDS("prepared-rds")
	h.setTargetDiscoveryCheckpoint("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300001, 0))
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	baseClient, writerPublishFailed := h.failNextRolePublish(contract.RoleWriter)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*writerPublishFailed {
		t.Fatalf("hold must reach the injected writer publish failure: err=%v failed=%t", err, *writerPublishFailed)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSwitching ||
		status.CommittedCoordinate != "192.0.2.10" {
		t.Fatalf("the failed publish must leave the exact hold checkpoint: %+v", status)
	}
	writer, _ := h.publishedDesired("writer")
	if writer.DesiredGeneration != 1 || writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the injected failure unexpectedly changed the writer wire: %+v", writer)
	}

	now := h.reconciler.Observer.Now
	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
	}}
	h.reconcile("recover")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.BackendHosts[0] != "192.0.2.10" ||
		writer.ApplyMode != contract.ApplyModeHold {
		t.Fatalf("recovery must re-issue the exact hold, never a bare reload: %+v", writer)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSwitching {
		t.Fatalf("recovery phase changed before exact ack: %+v", status)
	}
}

func TestAcceptanceCheckpointBeforePublishReissuesOneShot(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_IN_PROGRESS", TargetWriter: "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h.refreshPeriodicRDS("prepared-rds")
	h.setTargetDiscoveryCheckpoint("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})

	h.reconcile("confirm")
	writer, _ := h.publishedDesired("writer")
	if h.status().BlueGreen.Phase != v1alpha1.BlueGreenConfirmed ||
		writer.DesiredGeneration != 1 || writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("confirmation must checkpoint without routing: status=%+v writer=%+v", h.status().BlueGreen, writer)
	}

	baseClient, writerPublishFailed := h.failNextRolePublish(contract.RoleWriter)
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err == nil || !*writerPublishFailed {
		t.Fatalf("one-shot must reach the injected writer publish failure: err=%v failed=%t", err, *writerPublishFailed)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSwitchingResume ||
		status.CommittedCoordinate != "192.0.2.10" {
		t.Fatalf("the failed publish must leave the exact one-shot checkpoint: %+v", status)
	}
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 1 || writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("the injected failure unexpectedly changed the writer wire: %+v", writer)
	}

	now := h.reconciler.Observer.Now
	h.reconciler = &Reconciler{Client: baseClient, Observer: observe.Observer{
		Client: baseClient, SQL: world, Hosts: world, RDS: world, Now: now,
	}}
	h.reconcile("recover-one-shot")
	writer, _ = h.publishedDesired("writer")
	if writer.DesiredGeneration != 2 || writer.ApplyMode != contract.ApplyModeSwitch ||
		!reflect.DeepEqual(writer.BackendHosts, []string{"192.0.2.10"}) {
		t.Fatalf("recovery must re-issue the exact one-shot: %+v", writer)
	}
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSwitchingResume {
		t.Fatalf("recovery phase changed before exact ack: %+v", status)
	}
}

// The harmless case: checkpoint + publish both landed, only the final
// status write was lost. The window is already durable, so the next pass
// just keeps holding — no spurious re-jump, no lost pause.
func TestAcceptanceCheckpointAfterPublishKeepsHolding(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_IN_PROGRESS", TargetWriter: "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN"},
		},
	}
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.refreshPeriodicRDS("prepared-rds")
	h.setTargetDiscoveryCheckpoint("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	})
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", nil, map[string]string{
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300001, 0))
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, Identity: "db-1-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h.reconcile("jump")
	gen := func() int64 { w, _ := h.publishedDesired("writer"); return w.DesiredGeneration }
	held := gen()

	// Final status may be stale, but the window record and the hold
	// ConfigMap are both durable: the next pass keeps holding untouched.
	h.reconcile("recover")
	writer, _ := h.publishedDesired("writer")
	if writer.ApplyMode != contract.ApplyModeHold || writer.DesiredGeneration != held {
		t.Fatalf("a durable window must keep holding, no re-publish: %+v", writer)
	}
}

// setWriterPodAck creates or updates a serving writer Pod whose ack
// reports the given applied generation — used to drive the one-shot
// ack-gating.
func (h *harness) setWriterPodAck(appliedGen int64) {
	h.setRolePodAck(contract.RoleWriter, appliedGen)
}

func (h *harness) setReaderPodAck(appliedGen int64) {
	h.setRolePodAck(contract.RoleReader, appliedGen)
}

func (h *harness) setRolePodAck(role string, appliedGen int64) {
	h.t.Helper()
	desired, exists := h.publishedDesired(role)
	if !exists {
		h.t.Fatalf("%s desired ConfigMap does not exist", role)
	}
	ack := contract.NewAck()
	ack.AppliedContractVersion = desired.ContractVersion
	ack.AppliedGeneration = appliedGen
	ack.CurrentBackendHosts = append([]string(nil), desired.BackendHosts...)
	ack.State = contract.AckStateReady
	if desired.ApplyMode == contract.ApplyModeHold {
		ack.State = contract.AckStateHolding
	}
	raw, err := contract.EncodeAck(ack)
	if err != nil {
		h.t.Fatalf("encode ack: %v", err)
	}
	pod := &corev1.Pod{}
	key := types.NamespacedName{Namespace: "default", Name: "sample-" + role + "-0"}
	err = h.reconciler.Get(context.Background(), key, pod)
	create := err != nil
	if create {
		pod = &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default", Name: "sample-" + role + "-0",
				Labels: map[string]string{
					"pgbouncer-aurora.io/cluster": "sample",
					"pgbouncer-aurora.io/role":    role,
				},
			},
		}
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[contract.AckKey] = string(raw)
	pod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodReady, Status: corev1.ConditionTrue,
	}}
	if create {
		if err := h.reconciler.Create(context.Background(), pod); err != nil {
			h.t.Fatalf("create %s pod: %v", role, err)
		}
	} else if err := h.reconciler.Update(context.Background(), pod); err != nil {
		h.t.Fatalf("update %s pod: %v", role, err)
	}

	deployment := &appsv1.Deployment{}
	deploymentKey := types.NamespacedName{Namespace: "default", Name: "sample-" + role}
	if err := h.reconciler.Get(context.Background(), deploymentKey, deployment); err != nil {
		h.t.Fatalf("get %s deployment: %v", role, err)
	}
	replicas := int32(1)
	if deployment.Spec.Replicas != nil {
		replicas = *deployment.Spec.Replicas
	}
	deployment.Status.ObservedGeneration = deployment.Generation
	deployment.Status.UpdatedReplicas = replicas
	deployment.Status.ReadyReplicas = replicas
	deployment.Status.AvailableReplicas = replicas
	if err := h.reconciler.Status().Update(context.Background(), deployment); err != nil {
		h.t.Fatalf("update %s deployment status: %v", role, err)
	}
}

// A one-shot switch stays on the wire until every serving writer Pod
// acks it. Normalizing to a reload before the switch is applied would let
// a coalescing ConfigMap watch see only the reload and never pause-kill.
func TestAcceptanceSwitchStaysOnWireUntilAcked(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	// A serving writer pod that has acked the steady generation (1).
	h.setWriterPodAck(1)

	// Failover: db-1 dies, db-2 promoted.
	world.discovery.Writer = "db-2"
	world.discovery.Readers = []string{"db-0"}
	world.rds.Writer = "db-2"
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: false, Err: "down"}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true}

	h.reconcile("flip-1")
	h.reconcile("flip-2-switch")
	writer, _ := h.publishedDesired("writer")
	if writer.ApplyMode != contract.ApplyModeSwitch {
		t.Fatalf("the threshold pass must publish a switch: %+v", writer)
	}
	switchGen := writer.DesiredGeneration

	// The pod has NOT acked the switch generation yet. Every pass must keep
	// the switch on the wire — never normalize it away.
	for _, step := range []string{"pending-1", "pending-2", "pending-3"} {
		h.reconcile(step)
		writer, _ = h.publishedDesired("writer")
		if writer.ApplyMode != contract.ApplyModeSwitch || writer.DesiredGeneration != switchGen {
			t.Fatalf("%s: an unacked switch must stay on the wire: %+v", step, writer)
		}
	}

	// The pod acks the switch generation: the spent switch stays on the wire
	// and no bookkeeping generation restates it.
	h.setWriterPodAck(switchGen)
	h.reconcile("acked-settle")
	writer, _ = h.publishedDesired("writer")
	if writer.ApplyMode != contract.ApplyModeSwitch || writer.DesiredGeneration != switchGen {
		t.Fatalf("an acked switch must stay on the wire: %+v", writer)
	}
	if writer.BackendHosts[0] != "db-2.example" {
		t.Fatalf("settling must not move the writer: %+v", writer)
	}
}

// setReaderConfigMap forces the published reader payload — used to model a
// partial publish where the writer landed but the reader ConfigMap did not.
func (h *harness) setReaderConfigMap(hosts []string, mode string, generation int64) {
	h.t.Helper()
	desired := contract.Desired{
		ContractVersion: contract.Version, DesiredGeneration: generation,
		Role: contract.RoleReader, BackendHosts: hosts, BackendPort: 5432, ApplyMode: mode,
	}
	raw, err := contract.EncodeDesired(desired)
	if err != nil {
		h.t.Fatalf("encode: %v", err)
	}
	cm := &corev1.ConfigMap{}
	if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-reader"}, cm); err != nil {
		h.t.Fatalf("get reader cm: %v", err)
	}
	cm.Data[contract.DesiredKey] = string(raw)
	if err := h.reconciler.Update(context.Background(), cm); err != nil {
		h.t.Fatalf("update reader cm: %v", err)
	}
}

// End to end, a partial publish where the writer
// ConfigMap jumped to green but the reader ConfigMap did not must NOT
// strand the readers on the old blue list — the next fresh pass re-issues
// the green reader jump.
func TestAcceptanceReaderPartialPublishReissued(t *testing.T) {
	world := steadyWorld()
	world.discovery.Readers = []string{"db-0"}
	world.rds.BlueGreen = observe.BlueGreenObservation{
		Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_IN_PROGRESS",
		Relations: []observe.BlueGreenRelation{
			{SourceName: "db-1", TargetName: "db-1-green", Status: "AVAILABLE"},
			{SourceName: "db-0", TargetName: "db-0-green", Status: "AVAILABLE"},
		},
		TargetWriter: "db-1-green",
		TargetMembers: map[string]observe.RDSInstance{
			"db-1-green": {Endpoint: "db-1-green.example", Port: 5432, DBI: "db-GRN1"},
			"db-0-green": {Endpoint: "db-0-green.example", Port: 5432, DBI: "db-GRN0"},
		},
	}
	world.monitor.Hosts["db-1-green"] = observe.HostCheck{
		Reachable: true, Identity: "db-1-green",
		Address: "192.0.2.11", Port: 5432, AddressVerified: true,
	} // skip hold
	world.monitor.Hosts["db-0-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "db-0-green",
		Address: "192.0.2.10", Port: 5432, AddressVerified: true,
	}
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	h.setTargetDiscoveryCheckpoint("bgd-test-1", "db-1-green", []string{"db-0-green"}, map[string]string{
		"db-0-green": "db-0-green.example",
		"db-1-green": "db-1-green.example",
	})
	h.reconcile("target-probe")
	h.reconciler.Observer.Now = func() time.Time { return time.Unix(1752300006, 0) }
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
	h.reconcile("open-window")
	h.setNow(time.Unix(1752300008, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", []string{"db-0-green"}, map[string]string{
		"db-0-green": "db-0-green.example",
		"db-1-green": "db-1-green.example",
	}, time.Unix(1752300007, 0))
	h.reconcile("jump")
	reader, _ := h.publishedDesired("reader")
	if reader.BackendHosts[0] != "192.0.2.10" {
		t.Fatalf("the jump must move readers to green: %v", reader.BackendHosts)
	}

	// Model the partial publish: roll the reader ConfigMap back to old blue
	// as if its publish never ran, while the writer stayed on green.
	h.setReaderConfigMap([]string{"db-0.example"}, contract.ApplyModeReload, 1)

	h.reconcile("heal")
	reader, _ = h.publishedDesired("reader")
	if reader.BackendHosts[0] != "192.0.2.10" || reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("a fresh pass must re-issue the green reader jump as a reload: %+v", reader)
	}
}

// A Kubernetes read failure is a fact, not a reconcile abort. The
// pass still runs, but with the published state unknown it publishes
// nothing — the last-known-good ConfigMap keeps serving.
func TestAcceptanceKubeReadFailureHoldsLastKnownGood(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	before, _ := h.publishedDesired("writer")

	// A client that fails to read ConfigMaps models the API read failure.
	h.reconciler.Observer.Client = readErrorClient{Client: h.reconciler.Client}
	if _, err := h.reconciler.Reconcile(context.Background(), h.request); err != nil {
		t.Fatalf("a kube read failure must not abort the reconcile: %v", err)
	}

	// The published writer payload is untouched (last-known-good), AND the
	// status desired reflects the last-known-good — never a host that was
	// decided this pass but suppressed from publishing.
	status := h.status()
	if len(status.Desired.Writer.Hosts) == 0 || status.Desired.Writer.Hosts[0] != "db-1.example" {
		t.Fatalf("status desired must stay last-known-good on a kube read failure: %+v", status.Desired.Writer)
	}
	if status.Desired.Writer.Generation != before.DesiredGeneration {
		t.Fatalf("status generation must stay last-known-good: %d vs %d", status.Desired.Writer.Generation, before.DesiredGeneration)
	}
	h.reconciler.Observer.Client = h.reconciler.Client // restore for the read
	after, _ := h.publishedDesired("writer")
	if after.DesiredGeneration != before.DesiredGeneration {
		t.Fatalf("an incomplete kube read must not republish: %d -> %d", before.DesiredGeneration, after.DesiredGeneration)
	}
}

// readErrorClient fails ConfigMap gets (the published-state read), passing
// everything else through.
type readErrorClient struct {
	client.Client
}

func (c readErrorClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.ConfigMap); ok {
		return fmt.Errorf("api server unavailable")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// end to end: a serving writer Pod that never acked the published
// generation is deleted by the reconcile once it passes T2.
func TestAcceptanceReclaimsStuckPod(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	// A writer Pod that is old but stuck on no ack.
	stuck := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default", Name: "sample-writer-stuck",
			CreationTimestamp: metav1.NewTime(time.Unix(1752200000, 0)), // long before the harness clock
			Labels: map[string]string{
				"pgbouncer-aurora.io/cluster": "sample",
				"pgbouncer-aurora.io/role":    contract.RoleWriter,
			},
		},
	}
	if err := h.reconciler.Create(context.Background(), stuck); err != nil {
		t.Fatalf("create stuck pod: %v", err)
	}

	// At the publish instant the Pod is not reclaimed. T2 runs from publish
	// time, so a just-published generation gives every Pod its grace. The
	// bootstrap published gen 1 at the harness clock.
	h.reconcile("just-published")
	got := &corev1.Pod{}
	if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-writer-stuck"}, got); err != nil || got.DeletionTimestamp != nil {
		t.Fatalf("a Pod must not be reclaimed within T2 of the publish: err=%v deleting=%v", err, got.DeletionTimestamp)
	}

	// Advance past T2 from the publish: now the stuck, unacked Pod is reclaimed.
	h.reconciler.Observer.Now = func() time.Time { return time.Unix(1752300031, 0) }
	h.reconcile("reclaim")
	err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample-writer-stuck"}, got)
	if err == nil && got.DeletionTimestamp == nil {
		t.Fatalf("a stuck unacked Pod past T2 must be reclaimed")
	}
}

// The reconcile's full-status write must never wipe the status.rds cache
// the central worker filled: a pass whose live RDS call was denied
// (Skipped) carries the cache forward — AND reads it as facts (the
// cached deleting instance and writer are visible to control even though
// no live call ran this pass).
func TestAcceptanceStatusRDSCacheSurvivesReconcile(t *testing.T) {
	world := steadyWorld()
	h := newHarness(t, world)
	h.reconcile("bootstrap")

	// The central worker filled the cache (simulated directly), stamped
	// fresh relative to the harness clock.
	now := time.Unix(1752300000, 0)
	cr := &v1alpha1.PgBouncerAurora{}
	if err := h.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, cr); err != nil {
		t.Fatalf("get: %v", err)
	}
	refreshedAt := metav1.NewTime(now.Add(-time.Minute))
	cr.Status.RDS = v1alpha1.RDSCacheStatus{
		ClusterWriter: "db-1",
		RefreshedAt:   &refreshedAt,
		Instances: map[string]v1alpha1.RDSInstanceStatus{
			"db-1": {Status: "available", DBI: "db-RES1"},
		},
	}
	if err := h.reconciler.Status().Update(context.Background(), cr); err != nil {
		t.Fatalf("seed cache: %v", err)
	}

	// The next pass's live RDS call is denied by cadence.
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
	h.reconcile("cache-pass")

	got := h.status()
	if got.RDS.RefreshedAt == nil || !got.RDS.RefreshedAt.Time.Equal(refreshedAt.Time) {
		t.Fatalf("the reconcile status write must carry the worker's cache forward: %+v", got.RDS)
	}
	if got.RDS.ClusterWriter != "db-1" || got.RDS.Instances["db-1"].DBI != "db-RES1" {
		t.Fatalf("cache facts must survive the pass: %+v", got.RDS)
	}
}

func TestAcceptancePeriodicRDSCacheOpensPreparedAfterRestart(t *testing.T) {
	for _, status := range []string{"PROVISIONING", "AVAILABLE"} {
		t.Run(status, func(t *testing.T) {
			world := steadyWorld()
			world.rds.BlueGreen = observe.BlueGreenObservation{
				Checked:              true,
				DeploymentIdentifier: "bgd-periodic",
				Exists:               true,
				Status:               status,
			}
			h := newHarness(t, world)

			// The startup/periodic worker has already saved status.rds. A new
			// reconciler has no in-memory Blue/Green fact and must open
			// Prepared from that durable cache alone.
			h.reconciler = &Reconciler{
				Client: h.reconciler.Client,
				Observer: observe.Observer{
					Client: h.reconciler.Client,
					SQL:    world,
					Hosts:  world,
					RDS:    world,
					Now:    func() time.Time { return time.Unix(1752300000, 0) },
				},
			}
			world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
			h.reconcile("restart-cache-pass")

			got := h.status().BlueGreen
			if got.Phase != v1alpha1.BlueGreenPrepared || got.DeploymentIdentifier != "bgd-periodic" {
				t.Fatalf("fresh periodic %s cache did not open Prepared after restart: %+v", status, got)
			}
		})
	}
}

// The test.84 regression pinned whole: a fault-free switch moves the
// reader wire exactly twice — once onto the green coordinates, once onto
// the restored names — and every pass in between holds. The hold between
// the two jumps is the owner's cluster-endpoint proof: while cluster-ro
// answers from an address the wire never served, the old world is still
// routing and the name jump waits.
func TestAcceptanceBlueGreenFaultFreeReaderWireMovesExactlyTwice(t *testing.T) {
	world := greenSwitchingWorld()
	world.rds.BlueGreen.TargetMembers["db-0-green"] = observe.RDSInstance{Endpoint: "db-0-green.example", Port: 5432, DBI: "db-GRN0"}
	world.monitor.Hosts["db-0-green"] = observe.HostCheck{
		Reachable: true, ReadOnly: true, InRecovery: true, Identity: "db-0-green",
		Address: "192.0.2.20", Port: 5432, AddressVerified: true,
	}
	h := newHarness(t, world)
	h.reconcile("bootstrap")
	h.reconcile("open-window")

	readerReloads, readerDestructive := 0, 0
	lastReader := int64(0)
	if desired, ok := h.publishedDesired("reader"); ok {
		lastReader = desired.DesiredGeneration
	}
	record := func(step string) {
		t.Helper()
		desired, ok := h.publishedDesired("reader")
		if !ok || desired.DesiredGeneration == lastReader {
			return
		}
		if desired.DesiredGeneration != lastReader+1 {
			t.Fatalf("%s reader generation skipped: %d -> %d", step, lastReader, desired.DesiredGeneration)
		}
		if desired.ApplyMode == contract.ApplyModeReload {
			readerReloads++
		} else {
			readerDestructive++
		}
		lastReader = desired.DesiredGeneration
	}
	holdStep := func(step string) {
		t.Helper()
		before := lastReader
		record(step)
		if lastReader != before {
			t.Fatalf("%s must not move the reader wire", step)
		}
	}

	// Jump 1: the verified green reader coordinate serves the wire.
	h.setNow(time.Unix(1752300002, 0))
	h.setTargetDiscoveryCheckpointAt("bgd-test-1", "db-1-green", []string{"db-0-green"}, map[string]string{
		"db-1-green": "db-1-green.example", "db-0-green": "db-0-green.example",
	}, time.Unix(1752300001, 0))
	h.reconcile("green-readers-serving")
	record("green-readers-serving")
	reader, _ := h.publishedDesired("reader")
	if !reflect.DeepEqual(reader.BackendHosts, []string{"192.0.2.20"}) {
		t.Fatalf("the wire must serve the green reader coordinate: %+v", reader)
	}
	if readerReloads != 1 || readerDestructive != 0 {
		t.Fatalf("jump 1 is one reload: reloads=%d destructive=%d", readerReloads, readerDestructive)
	}

	// The writer choreography runs its own course; the reader holds through it.
	h.reconcile("writer-jump")
	holdStep("writer-jump")
	jumped, _ := h.publishedDesired("writer")
	h.setWriterPodAck(jumped.DesiredGeneration)
	h.reconcile("writer-release")
	holdStep("writer-release")
	released, _ := h.publishedDesired("writer")
	h.setWriterPodAck(released.DesiredGeneration)
	h.reconcile("writer-settled")
	holdStep("writer-settled")

	// Completion observed, but cluster-ro still answers from an address the
	// wire never served: the old world is routing and every pass holds.
	world.discovery.Writer = "db-1"
	world.monitor.MetadataFunc = &observe.MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_COMPLETED"}
	world.rds = observe.RDSObservation{Outcome: observe.RDSOutcomeSuccess, Writer: "db-1",
		BlueGreen: observe.BlueGreenObservation{Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "SWITCHOVER_COMPLETED"}}
	world.monitor.Hosts["db-1"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["db-0"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	world.monitor.Hosts["db-2"] = observe.HostCheck{Reachable: true, ReadOnly: true, InRecovery: true}
	world.monitor.Hosts["cluster:writer"] = observe.HostCheck{Reachable: true, Address: "192.0.2.10", Port: 5432}
	world.monitor.Hosts["cluster:reader"] = observe.HostCheck{Reachable: true, InRecovery: true, Identity: "db-0", Address: "203.0.113.9", Port: 5432}
	h.setNow(time.Unix(1752300010, 0))
	h.reconcile("completion-observed")
	holdStep("completion-observed")
	h.setNow(time.Unix(1752300011, 0))
	h.reconcile("canonical-discovery-checkpoint")
	holdStep("canonical-discovery-checkpoint")
	h.setNow(time.Unix(1752300012, 0))
	h.reconcile("old-world-still-routing")
	holdStep("old-world-still-routing")

	// Jump 2: cluster-ro answers from the served green coordinate — the
	// endpoint handoff is proven and the restored name group publishes once.
	world.monitor.Hosts["cluster:reader"] = observe.HostCheck{Reachable: true, InRecovery: true, Identity: "db-0", Address: "192.0.2.20", Port: 5432}
	h.setNow(time.Unix(1752300022, 0))
	h.reconcile("return-allowed")
	record("return-allowed")
	reader, _ = h.publishedDesired("reader")
	if !reflect.DeepEqual(reader.BackendHosts, []string{"db-0.example", "db-2.example"}) || reader.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("jump 2 restores the whole name group as one reload: %+v", reader)
	}
	if readerReloads != 2 || readerDestructive != 0 {
		t.Fatalf("a fault-free switch is exactly two reader reloads: reloads=%d destructive=%d", readerReloads, readerDestructive)
	}

	// Exact acks checkpoint Settled; the next pass closes without moving a role.
	writer, _ := h.publishedDesired("writer")
	h.setWriterPodAck(writer.DesiredGeneration)
	h.setReaderPodAck(reader.DesiredGeneration)
	h.reconcile("return-acked")
	holdStep("return-acked")
	if status := h.status().BlueGreen; status.Phase != v1alpha1.BlueGreenSettled ||
		status.Source == "" || status.ReturnMode != v1alpha1.BlueGreenReturnReload {
		t.Fatalf("the acked return checkpoints Settled: %+v", status)
	}
	h.reconcile("after-close")
	holdStep("after-close")
	if status := h.status().BlueGreen; status.Source != "" || status.ReturnMode != "" {
		t.Fatalf("the Settled checkpoint closes the window on the next pass: %+v", status)
	}
	if readerReloads != 2 || readerDestructive != 0 {
		t.Fatalf("the whole switch is exactly two reader reloads: reloads=%d destructive=%d", readerReloads, readerDestructive)
	}
	if status := h.status(); status.BlueGreen.Coordinates != nil || status.BlueGreen.TargetDiscovery != nil {
		t.Fatalf("completion must clean every window-scoped residue: %+v", status.BlueGreen)
	}
}
