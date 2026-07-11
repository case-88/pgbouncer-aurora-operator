package runtime

import (
	"context"
	"sync"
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
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// TestReconcileArbitrationBlueGreenEvidenceBeatsFailover pins plan §4.2's
// contention clause, direction one: while the switchover is explicitly in
// progress, a concurrent discovery writer change (blue topology reads move
// during a switchover) must NOT hand the writer to the failover path — the
// committed green hold stays published untouched.
func TestReconcileArbitrationBlueGreenEvidenceBeatsFailover(t *testing.T) {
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
			"pg-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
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
	discovery := &sequenceDiscovery{results: []domain.DiscoveryResult{
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleWriter},
		}},
		// Mid-switchover the blue topology read flips the writer to another
		// instance — a classic failover signal arriving during the switch.
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-1", Endpoint: "pg-1.x.rds", Port: 5432, Role: domain.RoleWriter},
			{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleReader},
		}},
	}}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret).
		WithInterceptorFuncs(recordWriterPublishes(t, &publishes, &publishMu)).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         fakeClient,
		Scheme:         scheme,
		Discovery:      discovery,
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

	// Pass 1: the switch confirms and the hold lands on the green coordinate.
	reconcilePass("confirm")
	publishMu.Lock()
	entered := publishes[len(publishes)-1]
	publishMu.Unlock()
	if entered.Host != "10.0.0.42" || entered.ApplyMode != string(contract.ApplyModePauseKillReloadHold) {
		t.Fatalf("confirm pass must hold on the green coordinate: %+v", entered)
	}

	// Pass 2: the discovery writer flips while the switchover is still in
	// progress. Blue/green evidence owns the writer: no publish to the new
	// discovery writer, the green hold stays as-is.
	beforeLen := len(publishes)
	reconcilePass("contention")
	publishMu.Lock()
	contentionPublishes := publishes[beforeLen:]
	publishMu.Unlock()
	for _, publish := range contentionPublishes {
		if publish.Host == "pg-1.x.rds" || publish.Host == "pg-0.x.rds" {
			t.Fatalf("mid-switchover discovery flip must not repoint the writer: %+v", publish)
		}
		if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
			t.Fatalf("contention must not issue a second hold: %+v", publish)
		}
	}
}

// TestReconcileArbitrationFailoverSuppressesBlueGreenSuspicion pins direction
// two: with a failover window open (discovery writer changed) and no explicit
// switchover evidence, a coordinated-outage blue/green SUSPICION must stay
// suppressed — the failover writer is published and no suspicion window opens.
func TestReconcileArbitrationFailoverSuppressesBlueGreenSuspicion(t *testing.T) {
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

	// A blue/green deployment exists (prepared, not switching) and the green
	// side answers probes — the raw ingredients of a suspicion.
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		SourceWriter:        "pg-0",
		GreenWriter:         "pg-0-green",
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	monitor := &scriptedBlueGreenMonitor{
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: false},
			"pg-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		},
		nameProbe: map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: false, Address: "10.0.0.42", Port: 5432},
		},
		ipReachable:       true,
		switchoverCapable: true,
		switchoverRows:    nil,
	}

	var publishes []writerPublish
	var publishMu sync.Mutex
	discovery := &sequenceDiscovery{results: []domain.DiscoveryResult{
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleWriter},
			{Name: "pg-1", Endpoint: "pg-1.x.rds", Port: 5432, Role: domain.RoleReader},
		}},
		// The writer moves: a plain failover with no switchover evidence.
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-1", Endpoint: "pg-1.x.rds", Port: 5432, Role: domain.RoleWriter},
			{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: domain.RoleReader},
		}},
	}}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, managerSecret).
		WithInterceptorFuncs(recordWriterPublishes(t, &publishes, &publishMu)).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         fakeClient,
		Scheme:         scheme,
		Discovery:      discovery,
		Monitor:        monitor,
		Writer:         &apply.WriterApplier{Client: fakeClient, AgentImage: "agent:test"},
		BlueGreenCache: cache,
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}
	reconcilePass := func(step string) *v1alpha1.PgBouncerAurora {
		t.Helper()
		if _, err := reconciler.Reconcile(ctx, request); err != nil {
			t.Fatalf("%s reconcile failed: %v", step, err)
		}
		stored := &v1alpha1.PgBouncerAurora{}
		if err := fakeClient.Get(ctx, request.NamespacedName, stored); err != nil {
			t.Fatalf("%s get resource: %v", step, err)
		}
		aged := metav1.NewTime(time.Now().Add(-time.Hour))
		fresh := stored.DeepCopy()
		fresh.Status.LastDiscoveryTime = &aged
		fresh.Status.LastMonitorTime = &aged
		if err := fakeClient.Status().Update(ctx, fresh); err != nil {
			t.Fatalf("%s age observation status: %v", step, err)
		}
		return stored
	}

	reconcilePass("steady")
	stored := reconcilePass("failover")

	published, err := reconciler.Writer.CurrentPublished(ctx, resource)
	if err != nil {
		t.Fatalf("read published state: %v", err)
	}
	if published.BackendHost != "pg-1.x.rds" {
		t.Fatalf("failover must repoint the writer to the new discovery writer: %q", published.BackendHost)
	}
	if stored.Status.BlueGreenWindow.StartedAt != nil {
		t.Fatalf("suspicion must stay suppressed while failover owns the pass: %+v", stored.Status.BlueGreenWindow)
	}
	publishMu.Lock()
	defer publishMu.Unlock()
	for _, publish := range publishes {
		if publish.ApplyMode == string(contract.ApplyModePauseKillReloadHold) {
			t.Fatalf("no blue/green hold may be issued from a suppressed suspicion: %+v", publish)
		}
		if publish.Host == "10.0.0.42" || publish.Host == "pg-0-green.x.rds" {
			t.Fatalf("no green coordinate may be published from a suppressed suspicion: %+v", publish)
		}
	}
}
