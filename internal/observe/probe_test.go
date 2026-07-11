package observe

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type mapDBFactory struct {
	dbs  map[string]*sql.DB
	seen []postgres.ConnInfo
}

func (f *mapDBFactory) Open(ctx context.Context, info postgres.ConnInfo) (*sql.DB, error) {
	f.seen = append(f.seen, info)
	return f.dbs[info.Host], nil
}

type blockingDBFactory struct {
	dbs     map[string]*sql.DB
	delay   time.Duration
	current int32
	max     int32
}

func (f *blockingDBFactory) Open(ctx context.Context, info postgres.ConnInfo) (*sql.DB, error) {
	current := atomic.AddInt32(&f.current, 1)
	for {
		maxSeen := atomic.LoadInt32(&f.max)
		if current <= maxSeen || atomic.CompareAndSwapInt32(&f.max, maxSeen, current) {
			break
		}
	}
	time.Sleep(f.delay)
	atomic.AddInt32(&f.current, -1)
	return f.dbs[info.Host], nil
}

type contextBlockingDBFactory struct{}

func (f contextBlockingDBFactory) Open(ctx context.Context, info postgres.ConnInfo) (*sql.DB, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestProbeMonitorDirectDBHealthy(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}
	monitor := ProbeMonitor{Client: c, DBFactory: factory}
	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if !result["db-1"].Healthy {
		t.Fatalf("health = %#v", result["db-1"])
	}
	if result["db-1"].ReadyReplicas != 1 {
		t.Fatalf("ready replicas = %d", result["db-1"].ReadyReplicas)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestProbeMonitorCheckWithReadinessDoesNotListPods(t *testing.T) {
	resource, baseClient := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}
	listCalls := 0
	client := fake.NewClientBuilder().WithScheme(baseClient.Scheme()).WithObjects(
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-auth", Namespace: "default"}, Data: map[string][]byte{
			"discovery_username": []byte("svc"),
			"admin_username":     []byte("adm"),
			"admin_password":     []byte("apw"),
			"discovery_password": []byte("pw"),
		}},
	).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				listCalls++
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	monitor := ProbeMonitor{Client: client, DBFactory: factory}
	result, err := monitor.CheckWithReadiness(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Role: domain.RoleWriter}}, map[string]int32{"db-1": 1})
	if err != nil {
		t.Fatal(err)
	}
	if !result["db-1"].Healthy {
		t.Fatalf("health = %#v", result["db-1"])
	}
	if listCalls != 0 {
		t.Fatalf("pod list calls = %d, want 0", listCalls)
	}
}

func TestReadyReplicasForInstanceUsesFixedWriterLabel(t *testing.T) {
	raw := map[string]int{
		render.WriterInstanceName: 2,
		"db-reader":               1,
	}
	if got := readyReplicasForRawInstance(raw, "db-writer", v1alpha1.RoleWriter); got != 2 {
		t.Fatalf("fixed writer ready replicas = %d, want 2", got)
	}
	if got := readyReplicasForRawInstance(raw, "db-reader", v1alpha1.RoleReader); got != 1 {
		t.Fatalf("reader ready replicas = %d, want 1", got)
	}

	status := map[string]int32{
		render.WriterInstanceName: 2,
		"db-reader":               1,
	}
	if got := readyReplicasForStatus(status, "db-writer", v1alpha1.RoleWriter); got != 2 {
		t.Fatalf("fixed writer status replicas = %d, want 2", got)
	}
}

func TestReadyPodCountsForInstancesIgnoresOldReaderRevision(t *testing.T) {
	for _, test := range []struct {
		name             string
		currentReady     int32
		currentPodReady  corev1.ConditionStatus
		wantReadyReplica int
	}{
		{name: "current revision not ready", currentReady: 0, currentPodReady: corev1.ConditionFalse, wantReadyReplica: 0},
		{name: "current revision ready", currentReady: 1, currentPodReady: corev1.ConditionTrue, wantReadyReplica: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			if err := appsv1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
			replicas := int32(1)
			deploymentUID := types.UID("reader-deployment")
			oldReplicaSetUID := types.UID("old-reader-rs")
			currentReplicaSetUID := types.UID("current-reader-rs")
			deploymentName := render.InstanceResourceName(resource.Name, "db-reader")
			deployment := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      deploymentName,
					Namespace: resource.Namespace,
					UID:       deploymentUID,
					Labels: map[string]string{
						render.LabelManagedBy: render.ManagedByValue,
						render.LabelCluster:   render.ClusterLabelValue(resource.Name),
					},
				},
				Spec: appsv1.DeploymentSpec{Replicas: &replicas},
				Status: appsv1.DeploymentStatus{
					ObservedGeneration: 1,
					UpdatedReplicas:    1,
				},
			}
			oldReplicaSet := &appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "reader-old",
					Namespace: resource.Namespace,
					UID:       oldReplicaSetUID,
					Labels: map[string]string{
						render.LabelManagedBy: render.ManagedByValue,
						render.LabelCluster:   render.ClusterLabelValue(resource.Name),
					},
					Annotations:     map[string]string{render.AnnotationDeploymentRevision: "1"},
					OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: deploymentName, UID: deploymentUID}},
				},
				Status: appsv1.ReplicaSetStatus{ObservedGeneration: 1, ReadyReplicas: 1},
			}
			currentReplicaSet := &appsv1.ReplicaSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "reader-current",
					Namespace: resource.Namespace,
					UID:       currentReplicaSetUID,
					Labels: map[string]string{
						render.LabelManagedBy: render.ManagedByValue,
						render.LabelCluster:   render.ClusterLabelValue(resource.Name),
					},
					Annotations:     map[string]string{render.AnnotationDeploymentRevision: "2"},
					OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: deploymentName, UID: deploymentUID}},
				},
				Status: appsv1.ReplicaSetStatus{ObservedGeneration: 1, ReadyReplicas: test.currentReady},
			}
			oldPod := readyPod("reader-old-pod", "db-reader")
			oldPod.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: oldReplicaSet.Name, UID: oldReplicaSetUID}}
			currentPod := readyPod("reader-current-pod", "db-reader")
			currentPod.Status.Conditions[0].Status = test.currentPodReady
			currentPod.OwnerReferences = []metav1.OwnerReference{{Kind: "ReplicaSet", Name: currentReplicaSet.Name, UID: currentReplicaSetUID}}
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment, oldReplicaSet, currentReplicaSet, oldPod, currentPod).Build()

			got, err := ReadyPodCountsForInstances(context.Background(), cl, resource, []domain.InstanceObservation{{Name: "db-reader", Role: domain.RoleReader}})
			if err != nil {
				t.Fatal(err)
			}
			if got["db-reader"] != test.wantReadyReplica {
				t.Fatalf("reader readiness = %d, want %d; snapshot=%#v", got["db-reader"], test.wantReadyReplica, got)
			}
		})
	}
}

func TestReadyPodCountsForInstancesFailsClosedWithoutReaderDeployment(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(readyPod("stale-reader-pod", "db-reader")).Build()

	got, err := ReadyPodCountsForInstances(context.Background(), cl, resource, []domain.InstanceObservation{{Name: "db-reader", Role: domain.RoleReader}})
	if err != nil {
		t.Fatal(err)
	}
	if got["db-reader"] != 0 {
		t.Fatalf("reader without a Deployment must be fail-closed, got snapshot=%#v", got)
	}
}

func TestReadyPodCountsForInstancesFailsClosedWhenCurrentReplicaSetIsMissing(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	deploymentUID := types.UID("reader-deployment")
	deploymentName := render.InstanceResourceName(resource.Name, "db-reader")
	replicas := int32(1)
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        deploymentName,
			Namespace:   resource.Namespace,
			UID:         deploymentUID,
			Labels:      map[string]string{render.LabelManagedBy: render.ManagedByValue, render.LabelCluster: render.ClusterLabelValue(resource.Name)},
			Annotations: map[string]string{render.AnnotationDeploymentRevision: "2"},
		},
		Spec:   appsv1.DeploymentSpec{Replicas: &replicas},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, UpdatedReplicas: 1},
	}
	oldReplicaSet := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "reader-old",
			Namespace:   resource.Namespace,
			UID:         types.UID("reader-old-rs"),
			Labels:      map[string]string{render.LabelManagedBy: render.ManagedByValue, render.LabelCluster: render.ClusterLabelValue(resource.Name)},
			Annotations: map[string]string{render.AnnotationDeploymentRevision: "1"},
			OwnerReferences: []metav1.OwnerReference{{
				Kind: "Deployment",
				Name: deploymentName,
				UID:  deploymentUID,
			}},
		},
		Status: appsv1.ReplicaSetStatus{ObservedGeneration: 1, ReadyReplicas: 1},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment, oldReplicaSet, readyPod("stale-reader-pod", "db-reader")).Build()

	got, err := ReadyPodCountsForInstances(context.Background(), cl, resource, []domain.InstanceObservation{{Name: "db-reader", Role: domain.RoleReader}})
	if err != nil {
		t.Fatal(err)
	}
	if got["db-reader"] != 0 {
		t.Fatalf("missing current ReplicaSet must be fail-closed, got snapshot=%#v", got)
	}
}

func TestProbeMonitorDefaultsToDirectProbe(t *testing.T) {
	resource, c := monitorTestResource(t)
	directDB, directMock := newMockDB(t)
	defer func() { _ = directDB.Close() }()
	directMock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{
		"db-1.example": directDB,
	}}
	monitor := ProbeMonitor{Client: c, DBFactory: factory}
	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if !result["db-1"].Healthy {
		t.Fatalf("health = %#v", result["db-1"])
	}
	if len(factory.seen) != 1 {
		t.Fatalf("probe count = %d", len(factory.seen))
	}
	if err := directMock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestProbeMonitorSkipsDisabledInstances(t *testing.T) {
	resource, c := monitorTestResource(t)
	disabled := false
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", Enabled: &disabled}}
	if err := c.Create(context.Background(), readyPod("pod-2", "db-2")); err != nil {
		t.Fatal(err)
	}
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}
	result, err := (ProbeMonitor{Client: c, DBFactory: factory}).Check(context.Background(), resource, []domain.InstanceObservation{
		{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
		{Name: "db-2", Endpoint: "db-2.example", Port: 5432, Role: domain.RoleReader},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := result["db-2"]; ok {
		t.Fatalf("disabled instance should not be monitored: %#v", result)
	}
	if len(factory.seen) != 1 || factory.seen[0].Host != "db-1.example" {
		t.Fatalf("probe targets = %#v", factory.seen)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestProbeMonitorUsesDiscoverySSLMode(t *testing.T) {
	resource, c := monitorTestResource(t)
	resource.Spec.Discovery.SSLMode = "verify-full"
	directDB, directMock := newMockDB(t)
	defer func() { _ = directDB.Close() }()
	directMock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{
		"db-1.example": directDB,
	}}

	result, err := (ProbeMonitor{Client: c, DBFactory: factory}).Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if !result["db-1"].Healthy {
		t.Fatalf("health = %#v", result["db-1"])
	}
	if factory.seen[0].SSLMode != "verify-full" {
		t.Fatalf("discovery SSL mode not used: %#v", factory.seen)
	}
}

func TestProbeMonitorRoleMismatch(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(true, true))
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}}
	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if result["db-1"].Healthy {
		t.Fatalf("expected role mismatch unhealthy")
	}
	if result["db-1"].FailureKind != domain.FailureKindRoleMismatch {
		t.Fatalf("failure kind = %q", result["db-1"].FailureKind)
	}
}

func TestProbeMonitorRedactsPasswordFromDirectDBProbeFailure(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnError(fmt.Errorf("password pw rejected"))
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}}

	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	reason := result["db-1"].Reason
	if strings.Contains(reason, "pw") {
		t.Fatalf("password leaked in reason: %q", reason)
	}
	if !strings.Contains(reason, "[redacted]") {
		t.Fatalf("redacted marker missing from reason: %q", reason)
	}
	if result["db-1"].FailureKind != domain.FailureKindQueryFailed {
		t.Fatalf("failure kind = %q", result["db-1"].FailureKind)
	}
}

func TestRoleProbeAcceptsReadOnlyWriter(t *testing.T) {
	// pg_is_in_recovery=false names the writer as an invariant; read_only=true
	// on top of that is a legal state (a blue/green cutover disabling writes on
	// the source), not a sanity error.
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, true))

	role, readOnly, err := roleProbe(context.Background(), db)
	if err != nil {
		t.Fatalf("read-only writer must be accepted, got error: %v", err)
	}
	if role != domain.RoleWriter || !readOnly {
		t.Fatalf("expected writer with read_only=true, got role=%s readOnly=%v", role, readOnly)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestRoleProbeRejectsWritableReader(t *testing.T) {
	// A reader (in recovery) that claims to be writable is the one genuine
	// sanity error the probe still rejects.
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(true, false))

	if _, _, err := roleProbe(context.Background(), db); err == nil {
		t.Fatalf("a writable reader must still be rejected")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestProbeMonitorUsesInternalMaxConcurrency(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-auth", Namespace: "default"}, Data: map[string][]byte{
		"discovery_username": []byte("svc"),
		"admin_username":     []byte("adm"),
		"admin_password":     []byte("apw"),
		"discovery_password": []byte("pw"),
	}}
	objects := []client.Object{secret}
	instances := make([]domain.InstanceObservation, 0, 5)
	dbs := map[string]*sql.DB{}
	mocks := make([]sqlmock.Sqlmock, 0, 5)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("db-%d", i)
		host := fmt.Sprintf("%s.example", name)
		objects = append(objects, readyPod("pod-"+name, name))
		instances = append(instances, domain.InstanceObservation{Name: name, Endpoint: host, Port: 5432, Role: domain.RoleWriter})
		db, mock := newMockDB(t)
		defer func() { _ = db.Close() }()
		mock.MatchExpectationsInOrder(false)
		mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
		dbs[host] = db
		mocks = append(mocks, mock)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	resource.Spec.Secrets.Manager = "db-auth"
	factory := &blockingDBFactory{dbs: dbs, delay: 10 * time.Millisecond}

	result, err := (ProbeMonitor{Client: c, DBFactory: factory}).Check(context.Background(), resource, instances)
	if err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&factory.max) > int32(defaultWorkersPerCR) {
		t.Fatalf("max concurrency = %d", factory.max)
	}
	for _, instance := range instances {
		if !result[instance.Name].Healthy {
			t.Fatalf("%s health = %#v", instance.Name, result[instance.Name])
		}
	}
	for _, mock := range mocks {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProbeMonitorWorkersPerCROverride(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-auth", Namespace: "default"}, Data: map[string][]byte{
		"discovery_username": []byte("svc"),
		"admin_username":     []byte("adm"),
		"admin_password":     []byte("apw"),
		"discovery_password": []byte("pw"),
	}}
	objects := []client.Object{secret}
	instances := make([]domain.InstanceObservation, 0, 5)
	dbs := map[string]*sql.DB{}
	mocks := make([]sqlmock.Sqlmock, 0, 5)
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("db-%d", i)
		host := fmt.Sprintf("%s.example", name)
		objects = append(objects, readyPod("pod-"+name, name))
		instances = append(instances, domain.InstanceObservation{Name: name, Endpoint: host, Port: 5432, Role: domain.RoleWriter})
		db, mock := newMockDB(t)
		defer func() { _ = db.Close() }()
		mock.MatchExpectationsInOrder(false)
		mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only"}).AddRow(false, false))
		dbs[host] = db
		mocks = append(mocks, mock)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	resource.Spec.Secrets.Manager = "db-auth"
	factory := &blockingDBFactory{dbs: dbs, delay: 10 * time.Millisecond}

	result, err := (ProbeMonitor{Client: c, DBFactory: factory, WorkersPerCR: 2}).Check(context.Background(), resource, instances)
	if err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&factory.max) > 2 {
		t.Fatalf("max concurrency = %d", factory.max)
	}
	for _, instance := range instances {
		if !result[instance.Name].Healthy {
			t.Fatalf("%s health = %#v", instance.Name, result[instance.Name])
		}
	}
	for _, mock := range mocks {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProbeMonitorCheckHasJobScopedDeadline(t *testing.T) {
	resource, c := monitorTestResource(t)
	monitor := ProbeMonitor{Client: c, DBFactory: contextBlockingDBFactory{}, JobTimeout: 20 * time.Millisecond}
	startedAt := time.Now()

	_, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Role: domain.RoleWriter}})

	if err == nil {
		t.Fatalf("expected monitor timeout")
	}
	if elapsed := time.Since(startedAt); elapsed > time.Second {
		t.Fatalf("monitor did not respect job timeout, elapsed=%s", elapsed)
	}
}

func TestProbeMonitorTreatsAuthFailureAsMonitorError(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnError(fmt.Errorf(`password authentication failed for user "svc"`))
	factory := &mapDBFactory{dbs: map[string]*sql.DB{"db-1.example": db}}
	monitor := ProbeMonitor{Client: c, DBFactory: factory}

	_, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}})

	if err == nil {
		t.Fatalf("expected monitor error")
	}
	if !strings.Contains(err.Error(), "monitor configuration failed") {
		t.Fatalf("error should be monitor-level configuration failure: %v", err)
	}
	if strings.Contains(err.Error(), "pw") {
		t.Fatalf("error leaked password: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func newMockDB(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	return db, mock
}

func monitorTestResource(t *testing.T) (*v1alpha1.PgBouncerAurora, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-auth", Namespace: "default"}, Data: map[string][]byte{
		"discovery_username": []byte("svc"),
		"admin_username":     []byte("adm"),
		"admin_password":     []byte("apw"),
		"discovery_password": []byte("pw"),
	}}
	pod := readyPod("pod-1", "db-1")
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret, pod).Build()
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	resource.Spec.Secrets.Manager = "db-auth"
	resource.Spec.PgBouncer.Config.PgBouncer = map[string]string{"listen_port": "6432"}
	return resource, c
}

func TestProbeMonitorRequiresReadyPod(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "db-auth", Namespace: "default"}, Data: map[string][]byte{
		"discovery_username": []byte("svc"),
		"admin_username":     []byte("adm"),
		"admin_password":     []byte("apw"),
		"discovery_password": []byte("pw"),
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	resource.Spec.Secrets.Manager = "db-auth"
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{}}}
	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if result["db-1"].Healthy || result["db-1"].Reason != "pod not ready" || result["db-1"].FailureKind != domain.FailureKindPodNotReady {
		t.Fatalf("health = %#v", result["db-1"])
	}
}

func TestProbeMonitorSkipsCredentialsWhenNoReadyPods(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"}}
	resource.Spec.Secrets.Manager = "missing-db-auth"
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{}}}

	result, err := monitor.Check(context.Background(), resource, []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Role: domain.RoleWriter}})
	if err != nil {
		t.Fatal(err)
	}
	if result["db-1"].Reason != "pod not ready" {
		t.Fatalf("health = %#v", result["db-1"])
	}
}

func readyPod(name string, instance string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   "sample",
			render.LabelInstance:  instance,
		}, Annotations: map[string]string{render.AnnotationClusterName: "sample"}},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func int32Ptr(value int32) *int32 {
	return &value
}
