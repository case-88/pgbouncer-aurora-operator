package runtime

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// scriptedBlueGreenMonitor is a mutable Monitor whose green-probe and source-0
// answers are rewritten between reconcile passes to replay an observed live
// coordinate flap. Tier-1 name probes answer from nameProbe; tier-2 IP probes
// answer ipReachable, mirroring twoTierMonitor.
type scriptedBlueGreenMonitor struct {
	mu                sync.Mutex
	health            map[string]domain.HealthStatus
	nameProbe         map[string]domain.GreenProbe
	ipReachable       bool
	switchoverCapable bool
	switchoverRows    []observe.SwitchoverMetadata
}

func (m *scriptedBlueGreenMonitor) set(fn func(*scriptedBlueGreenMonitor)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	fn(m)
}

func (m *scriptedBlueGreenMonitor) Check(context.Context, *v1alpha1.PgBouncerAurora, []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.health, nil
}

func (m *scriptedBlueGreenMonitor) ProbeGreen(_ context.Context, _ *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]domain.GreenProbe{}
	for _, inst := range instances {
		if net.ParseIP(inst.Endpoint) != nil {
			out[inst.Name] = domain.GreenProbe{Reachable: m.ipReachable}
		} else if probe, ok := m.nameProbe[inst.Name]; ok {
			out[inst.Name] = probe
		}
	}
	return out
}

func (m *scriptedBlueGreenMonitor) ProbeSwitchoverMetadata(context.Context, *v1alpha1.PgBouncerAurora, string, int32) (observe.SwitchoverProbe, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return observe.SwitchoverProbe{Capable: m.switchoverCapable, Rows: m.switchoverRows}, nil
}

// writerPublish is one observed desired-config publish on the writer ConfigMap.
type writerPublish struct {
	Host       string
	ApplyMode  string
	Generation int64
}

// recordWriterPublishes wires an interceptor that appends every desired-config
// write (create or update) so the test can assert how many holds were issued.
func recordWriterPublishes(t *testing.T, publishes *[]writerPublish, mu *sync.Mutex) interceptor.Funcs {
	record := func(obj client.Object) {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			return
		}
		payload, ok := cm.Data[contract.DesiredConfigMapDesiredKey]
		if !ok {
			return
		}
		desired, err := contract.ParseDesiredConfig([]byte(payload))
		if err != nil {
			t.Fatalf("published desired config is unparsable: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		*publishes = append(*publishes, writerPublish{
			Host:       desired.ExpectedBackendHost,
			ApplyMode:  string(desired.ApplyMode),
			Generation: desired.DesiredGeneration,
		})
	}
	return interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			record(obj)
			return c.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			record(obj)
			return c.Update(ctx, obj, opts...)
		},
	}
}

// TestReconcileBlueGreenCoordinateSequenceKeepsGreenIPStable replays the live
// 2026-07-11 incident at the reconciler level: during one switchover the
// published writer backend flapped green-IP -> source-DNS -> green-IP and a
// second pause-kill-reload-hold was issued. The acceptance contract (plan §4.3):
//  1. while source 0 / RDS metadata report SWITCHOVER_IN_PROGRESS the published
//     backend never returns to the source coordinate,
//  2. losing the green IP observation mid-switch does not publish a new
//     generation (the hold is kept as-is),
//  3. exactly one pause-kill-reload-hold is issued for the whole switch, and
//  4. the green writer opening read-write releases the hold with a resume on
//     the same green coordinate.
func TestReconcileBlueGreenCoordinateSequenceKeepsGreenIPStable(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
	resource.Spec.Secrets.Manager = "manager-secret"
	managerSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "manager-secret", Namespace: resource.Namespace},
		StringData: map[string]string{
			contract.ManagerKeyDiscoveryUsername: "disc",
			contract.ManagerKeyDiscoveryPassword: "disc-pw",
			contract.ManagerKeyAdminUsername:     "admin",
			contract.ManagerKeyAdminPassword:     "admin-pw",
		},
		Data: map[string][]byte{
			contract.ManagerKeyDiscoveryUsername: []byte("disc"),
			contract.ManagerKeyDiscoveryPassword: []byte("disc-pw"),
			contract.ManagerKeyAdminUsername:     []byte("admin"),
			contract.ManagerKeyAdminPassword:     []byte("admin-pw"),
		},
	}

	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "SWITCHOVER_IN_PROGRESS"},
		SourceWriter:        "pg-0",
		GreenWriter:         "pg-0-green",
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})

	monitor := &scriptedBlueGreenMonitor{
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		},
		nameProbe: map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: false, Address: "10.0.0.42", Port: 5432},
		},
		ipReachable:       true,
		switchoverCapable: true,
		switchoverRows: []observe.SwitchoverMetadata{
			{Role: "writer", Endpoint: "pg-0.x.rds", Port: 5432, Status: "SWITCHOVER_IN_PROGRESS"},
		},
	}

	var publishes []writerPublish
	var publishMu sync.Mutex
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret).
		WithInterceptorFuncs(recordWriterPublishes(t, &publishes, &publishMu)).
		Build()

	reconciler := &PgBouncerAuroraReconciler{
		Client:         fakeClient,
		Scheme:         scheme,
		Discovery:      fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleWriter}}}},
		Monitor:        monitor,
		Writer:         &apply.WriterApplier{Client: fakeClient, AgentImage: "agent:test"},
		BlueGreenCache: cache,
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}

	reconcilePass := func(step string) {
		t.Helper()
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile failed: %v", step, err)
		}
		stored := &v1alpha1.PgBouncerAurora{}
		if err := fakeClient.Get(ctx, request.NamespacedName, stored); err != nil {
			t.Fatalf("%s get resource: %v", step, err)
		}
		aged := metav1.NewTime(time.Now().Add(-time.Hour))
		stored.Status.LastDiscoveryTime = &aged
		stored.Status.LastMonitorTime = &aged
		if err := fakeClient.Status().Update(ctx, stored); err != nil {
			t.Fatalf("%s age observation status: %v", step, err)
		}
	}

	lastPublish := func(step string) writerPublish {
		t.Helper()
		publishMu.Lock()
		defer publishMu.Unlock()
		if len(publishes) == 0 {
			t.Fatalf("%s: no writer desired config was published", step)
		}
		return publishes[len(publishes)-1]
	}
	holdCount := func() int {
		publishMu.Lock()
		defer publishMu.Unlock()
		count := 0
		for _, publish := range publishes {
			if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
				count++
			}
		}
		return count
	}

	// Step 1 — switchover in progress, green IP probed reachable: the writer
	// jumps to the green direct IP under exactly one pause-kill-reload-hold.
	reconcilePass("step1")
	entered := lastPublish("step1")
	if entered.Host != "10.0.0.42" || entered.ApplyMode != string(contract.ApplyModePauseKillReloadHold) {
		t.Fatalf("step1 publish must hold on the green direct IP: %+v", entered)
	}
	if holdCount() != 1 {
		t.Fatalf("step1 expects exactly one hold, got %d (%+v)", holdCount(), publishes)
	}

	// Step 2 — the live flap: mid-switch the green IP observation disappears
	// (probe loses the address and the direct IP stops answering) while source 0
	// still reports SWITCHOVER_IN_PROGRESS. The published backend must stay on
	// the committed green coordinate: no source-DNS publish, no new generation,
	// no second hold or kill.
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.nameProbe = map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: false},
		}
		m.ipReachable = false
	})
	beforeLen := len(publishes)
	reconcilePass("step2")
	publishMu.Lock()
	flapPublishes := publishes[beforeLen:]
	publishMu.Unlock()
	for _, publish := range flapPublishes {
		if publish.Host == "pg-0.x.rds" {
			t.Fatalf("step2 republished the source coordinate during the switchover: %+v", publish)
		}
		if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
			t.Fatalf("step2 issued a second hold: %+v", publish)
		}
		if publish.Generation != entered.Generation {
			t.Fatalf("step2 advanced the desired generation during the flap: %+v (entered %+v)", publish, entered)
		}
	}
	if holdCount() != 1 {
		t.Fatalf("step2 expects the hold count to stay at one, got %d (%+v)", holdCount(), publishes)
	}

	// Step 3 — the green writer opens read-write: the hold is released with a
	// resume on the committed green coordinate, never via the source DNS.
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.nameProbe = map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: true, Address: "10.0.0.42", Port: 5432},
		}
		m.ipReachable = true
	})
	reconcilePass("step3")
	released := lastPublish("step3")
	if released.ApplyMode != string(contract.ApplyModeResume) {
		t.Fatalf("step3 must release the hold with a resume: %+v", released)
	}
	if released.Host == "pg-0.x.rds" {
		t.Fatalf("step3 released via the source coordinate: %+v", released)
	}
	if holdCount() != 1 {
		t.Fatalf("the whole switch must issue exactly one hold, got %d (%+v)", holdCount(), publishes)
	}
}

// TestReconcileSourceReturnRequiresBothSourcesComplete pins plan §4.3's
// release clause: returning the writer to the source endpoint is allowed only
// after BOTH observations — source 0 (the metadata function) and the RDS
// blue/green metadata — report the switchover complete. One completed source
// while the other still says IN_PROGRESS must keep the green coordinate.
func TestReconcileSourceReturnRequiresBothSourcesComplete(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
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

	cache := observe.NewBlueGreenCache()
	inProgress := observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "SWITCHOVER_IN_PROGRESS"},
		SourceWriter:        "pg-0",
		GreenWriter:         "pg-0-green",
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	}
	cache.Set("bg-cluster", inProgress)
	monitor := &scriptedBlueGreenMonitor{
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		},
		nameProbe: map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: false, Address: "10.0.0.42", Port: 5432},
		},
		ipReachable:       true,
		switchoverCapable: true,
		switchoverRows: []observe.SwitchoverMetadata{
			{Role: "writer", Endpoint: "pg-0.x.rds", Port: 5432, Status: "SWITCHOVER_IN_PROGRESS"},
		},
	}

	var publishes []writerPublish
	var publishMu sync.Mutex
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret).
		WithInterceptorFuncs(recordWriterPublishes(t, &publishes, &publishMu)).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         fakeClient,
		Scheme:         scheme,
		Discovery:      fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleWriter}}}},
		Monitor:        monitor,
		Writer:         &apply.WriterApplier{Client: fakeClient, AgentImage: "agent:test"},
		BlueGreenCache: cache,
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}
	reconcilePass := func(step string) {
		t.Helper()
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile failed: %v", step, err)
		}
		stored := &v1alpha1.PgBouncerAurora{}
		if err := fakeClient.Get(ctx, request.NamespacedName, stored); err != nil {
			t.Fatalf("%s get resource: %v", step, err)
		}
		aged := metav1.NewTime(time.Now().Add(-time.Hour))
		stored.Status.LastDiscoveryTime = &aged
		stored.Status.LastMonitorTime = &aged
		if err := fakeClient.Status().Update(ctx, stored); err != nil {
			t.Fatalf("%s age observation status: %v", step, err)
		}
	}
	assertNoSourcePublish := func(step string, since int) {
		t.Helper()
		publishMu.Lock()
		defer publishMu.Unlock()
		for _, publish := range publishes[since:] {
			if publish.Host == "pg-0.x.rds" {
				t.Fatalf("%s published the source endpoint before both sources completed: %+v", step, publish)
			}
		}
	}

	// Confirm + hold on green, then the green writer opens and the hold is
	// released with a resume — still on the green coordinate.
	reconcilePass("confirm")
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.nameProbe = map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: true, Address: "10.0.0.42", Port: 5432},
		}
	})
	reconcilePass("release-hold")

	// Source 0 completes first; RDS metadata still says IN_PROGRESS. The
	// writer must stay on green.
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.switchoverRows = []observe.SwitchoverMetadata{
			{Role: "writer", Endpoint: "pg-0.x.rds", Port: 5432, Status: "SWITCHOVER_COMPLETED"},
		}
	})
	mark := len(publishes)
	reconcilePass("source0-complete-only")
	assertNoSourcePublish("source0-complete-only", mark)

	// Both sources complete: the deployment status flips to completed, the
	// suspicion evidence drains, and the source endpoint (now routing to the
	// promoted green) may be published again — with a plain reload, no kill.
	completed := inProgress
	completed.Deployment = observe.BlueGreenDeploymentMetadata{Status: "SWITCHOVER_COMPLETED"}
	cache.Set("bg-cluster", completed)
	// The blue/green window must run out before the writer may leave green;
	// expire it instead of waiting.
	stored := &v1alpha1.PgBouncerAurora{}
	if err := fakeClient.Get(ctx, request.NamespacedName, stored); err != nil {
		t.Fatalf("get resource for window expiry: %v", err)
	}
	if stored.Status.BlueGreenWindow.StartedAt != nil {
		expired := metav1.NewTime(time.Now().Add(-time.Minute))
		stored.Status.BlueGreenWindow.ExpiresAt = &expired
		if err := fakeClient.Status().Update(ctx, stored); err != nil {
			t.Fatalf("expire blue/green window: %v", err)
		}
	}
	reconcilePass("both-complete")
	publishMu.Lock()
	last := publishes[len(publishes)-1]
	publishMu.Unlock()
	if last.Host != "pg-0.x.rds" {
		t.Fatalf("after both sources complete the writer must return to the source endpoint: %+v", last)
	}
	if last.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
		t.Fatalf("the source return must not be another hold: %+v", last)
	}
}

// TestReconcileBlueGreenHoldSurvivesOperatorRestart replays plan §4.2's restart
// clause: the operator restarts while a pause-kill-reload-hold is on the wire.
// Everything the verdict needs must come from durable state (the published
// ConfigMap and CR status) plus fresh observation — a brand-new reconciler
// (empty in-memory gates, snapshots, fast-mode registries) must keep the hold
// through a coordinate flap and still release it once the green writer opens.
func TestReconcileBlueGreenHoldSurvivesOperatorRestart(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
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

	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "SWITCHOVER_IN_PROGRESS"},
		SourceWriter:        "pg-0",
		GreenWriter:         "pg-0-green",
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	monitor := &scriptedBlueGreenMonitor{
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		},
		nameProbe: map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: false, Address: "10.0.0.42", Port: 5432},
		},
		ipReachable:       true,
		switchoverCapable: true,
		switchoverRows: []observe.SwitchoverMetadata{
			{Role: "writer", Endpoint: "pg-0.x.rds", Port: 5432, Status: "SWITCHOVER_IN_PROGRESS"},
		},
	}

	var publishes []writerPublish
	var publishMu sync.Mutex
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret).
		WithInterceptorFuncs(recordWriterPublishes(t, &publishes, &publishMu)).
		Build()
	discovery := fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleWriter}}}}
	newReconciler := func() *PgBouncerAuroraReconciler {
		return &PgBouncerAuroraReconciler{
			Client:         fakeClient,
			Scheme:         scheme,
			Discovery:      discovery,
			Monitor:        monitor,
			Writer:         &apply.WriterApplier{Client: fakeClient, AgentImage: "agent:test"},
			BlueGreenCache: cache,
		}
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}
	reconcilePass := func(step string, reconciler *PgBouncerAuroraReconciler) {
		t.Helper()
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile failed: %v", step, err)
		}
		stored := &v1alpha1.PgBouncerAurora{}
		if err := fakeClient.Get(ctx, request.NamespacedName, stored); err != nil {
			t.Fatalf("%s get resource: %v", step, err)
		}
		aged := metav1.NewTime(time.Now().Add(-time.Hour))
		stored.Status.LastDiscoveryTime = &aged
		stored.Status.LastMonitorTime = &aged
		if err := fakeClient.Status().Update(ctx, stored); err != nil {
			t.Fatalf("%s age observation status: %v", step, err)
		}
	}
	holdCount := func() int {
		publishMu.Lock()
		defer publishMu.Unlock()
		count := 0
		for _, publish := range publishes {
			if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
				count++
			}
		}
		return count
	}

	// Before the restart: the switch confirms and the hold lands on green.
	first := newReconciler()
	reconcilePass("pre-restart", first)
	if holdCount() != 1 {
		t.Fatalf("pre-restart expects the single hold, got %d (%+v)", holdCount(), publishes)
	}

	// Restart: a brand-new reconciler with empty in-memory state observes the
	// flap (green IP gone, switchover still in progress). The hold must be kept
	// purely from durable state — no second hold, no source publish.
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.nameProbe = map[string]domain.GreenProbe{"pg-0-green": {Reachable: false}}
		m.ipReachable = false
	})
	restarted := newReconciler()
	beforeLen := len(publishes)
	reconcilePass("post-restart-flap", restarted)
	publishMu.Lock()
	flapPublishes := publishes[beforeLen:]
	publishMu.Unlock()
	for _, publish := range flapPublishes {
		if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) || publish.Host == "pg-0.x.rds" {
			t.Fatalf("post-restart flap must keep the hold from durable state: %+v", publish)
		}
	}

	// The restarted operator still owns the release: green opens read-write.
	monitor.set(func(m *scriptedBlueGreenMonitor) {
		m.nameProbe = map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: true, Address: "10.0.0.42", Port: 5432},
		}
		m.ipReachable = true
	})
	reconcilePass("post-restart-release", restarted)
	publishMu.Lock()
	last := publishes[len(publishes)-1]
	publishMu.Unlock()
	if last.ApplyMode != string(contract.ApplyModeResume) {
		t.Fatalf("restarted operator must release the hold with a resume: %+v", last)
	}
	if holdCount() != 1 {
		t.Fatalf("restart must not add a second hold, got %d (%+v)", holdCount(), publishes)
	}
}
