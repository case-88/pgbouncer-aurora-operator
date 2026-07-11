package runtime

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

type fakeDiscovery struct {
	result domain.DiscoveryResult
	err    error
}

type sequenceDiscovery struct {
	results []domain.DiscoveryResult
	index   int
}

func (s *sequenceDiscovery) Discover(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (domain.DiscoveryResult, error) {
	if len(s.results) == 0 {
		return domain.DiscoveryResult{Trusted: true}, nil
	}
	index := s.index
	if index >= len(s.results) {
		index = len(s.results) - 1
	}
	s.index++
	return s.results[index], nil
}

func (f fakeDiscovery) Discover(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (domain.DiscoveryResult, error) {
	return f.result, f.err
}

type fakeMonitor struct {
	health map[string]domain.HealthStatus
	err    error
}

func (f fakeMonitor) Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	return f.health, f.err
}

func (f fakeMonitor) ProbeGreen(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	return nil
}

func (f fakeMonitor) ProbeSwitchoverMetadata(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpoint string, port int32) (observe.SwitchoverProbe, error) {
	return observe.SwitchoverProbe{}, nil
}

type countingDiscovery struct {
	calls  int
	result domain.DiscoveryResult
}

func (f *countingDiscovery) Discover(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (domain.DiscoveryResult, error) {
	f.calls++
	return f.result, nil
}

type countingMonitor struct {
	calls  int
	health map[string]domain.HealthStatus
}

func (f *countingMonitor) Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	f.calls++
	return f.health, nil
}

func (f *countingMonitor) ProbeGreen(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	return nil
}

func (f *countingMonitor) ProbeSwitchoverMetadata(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpoint string, port int32) (observe.SwitchoverProbe, error) {
	return observe.SwitchoverProbe{}, nil
}

type recordingMonitor struct {
	instances []domain.InstanceObservation
	health    map[string]domain.HealthStatus
}

func (f *recordingMonitor) Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	f.instances = append([]domain.InstanceObservation(nil), instances...)
	return f.health, nil
}

func (f *recordingMonitor) ProbeGreen(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	return nil
}

func (f *recordingMonitor) ProbeSwitchoverMetadata(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpoint string, port int32) (observe.SwitchoverProbe, error) {
	return observe.SwitchoverProbe{}, nil
}

func TestObserveAndDecideShareReadinessSnapshot(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "writer-pod", "writer")
	listCalls := 0
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				listCalls++
			}
			return c.List(ctx, list, opts...)
		},
	}).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: k8sClient,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}

	obs, err := reconciler.observe(ctx, resource, metav1.Now(), logr.Discard())
	if err != nil {
		t.Fatalf("observe failed: %v", err)
	}
	if listCalls != 1 {
		t.Fatalf("pod list calls after observe = %d, want 1", listCalls)
	}
	if obs.readyCounts["writer"] != 1 || obs.readyCounts["db-1"] != 1 {
		t.Fatalf("readiness snapshot = %#v", obs.readyCounts)
	}

	if _, _, err := reconciler.decide(ctx, resource, obs, metav1.Now()); err != nil {
		t.Fatalf("decide failed: %v", err)
	}
	if listCalls != 1 {
		t.Fatalf("pod list calls after decide = %d, want 1", listCalls)
	}
}

func TestReconcileCreatesInstanceAndRoleResources(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
			{Name: "db-2", Endpoint: "db-2.example", Port: 5432, Role: domain.RoleReader, AvailabilityZone: "ap-northeast-2c"},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true, ReadyReplicas: 2, PodsReady: true},
			"db-2": {Healthy: true, ReadyReplicas: 2, PodsReady: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-1")
	assertExists[*corev1.Service](t, ctx, client, "sample-reader-db-1")
	writer := assertExists[*corev1.Service](t, ctx, client, "sample-writer")
	reader := assertExists[*corev1.Service](t, ctx, client, "sample-reader")

	if writer.Spec.Selector[render.LabelWriter] != "true" {
		t.Fatalf("writer selector mismatch: %#v", writer.Spec.Selector)
	}
	if writer.Spec.Selector[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("writer traffic selector mismatch: %#v", writer.Spec.Selector)
	}
	if reader.Spec.Selector[render.LabelReader] != "true" {
		t.Fatalf("reader selector mismatch: %#v", reader.Spec.Selector)
	}
	if reader.Spec.Selector[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("reader traffic selector mismatch: %#v", reader.Spec.Selector)
	}

	deployment := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-1")
	if deployment.Spec.Template.Labels[render.LabelWriter] != "true" || deployment.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("deployment template should contain writer role labels: %#v", deployment.Spec.Template.Labels)
	}
	if deployment.Spec.Template.Labels[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("deployment template should contain traffic label: %#v", deployment.Spec.Template.Labels)
	}
	if _, ok := deployment.Spec.Selector.MatchLabels[render.LabelWriter]; ok {
		t.Fatalf("deployment selector must not contain writer membership label: %#v", deployment.Spec.Selector.MatchLabels)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("writer status mismatch: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	if updated.Status.TopologyHash == "" || updated.Status.MembershipHash == "" {
		t.Fatalf("status hashes should be set: topology=%q membership=%q", updated.Status.TopologyHash, updated.Status.MembershipHash)
	}
	if updated.Status.Instances[0].ConsecutiveSuccesses != 1 || updated.Status.Instances[0].ConsecutiveFailures != 0 {
		t.Fatalf("instance monitor counters mismatch: %#v", updated.Status.Instances[0])
	}
	if updated.Status.ServiceSummary.Writer.ServiceName != "sample-writer" ||
		updated.Status.ServiceSummary.Writer.TotalCandidates != 1 ||
		updated.Status.ServiceSummary.Writer.Healthy != 1 ||
		updated.Status.ServiceSummary.Writer.Members != 1 {
		t.Fatalf("writer service summary mismatch: %#v", updated.Status.ServiceSummary.Writer)
	}
	if updated.Status.ServiceSummary.Reader.ServiceName != "sample-reader" ||
		updated.Status.ServiceSummary.Reader.TotalCandidates != 1 ||
		updated.Status.ServiceSummary.Reader.Healthy != 1 ||
		updated.Status.ServiceSummary.Reader.Members != 1 {
		t.Fatalf("reader service summary mismatch: %#v", updated.Status.ServiceSummary.Reader)
	}
	for _, condition := range []struct {
		typ    string
		status metav1.ConditionStatus
	}{
		{typ: "BackendHealthy", status: metav1.ConditionTrue},
		{typ: "WriterReady", status: metav1.ConditionTrue},
		{typ: "ReaderReady", status: metav1.ConditionTrue},
		{typ: "Frozen", status: metav1.ConditionFalse},
		{typ: "Degraded", status: metav1.ConditionFalse},
	} {
		if !hasCondition(updated.Status.Conditions, condition.typ, condition.status) {
			t.Fatalf("%s=%s condition missing: %#v", condition.typ, condition.status, updated.Status.Conditions)
		}
	}
}

func TestReconcileFailoverKeepsWriterAndReaderPlanInOnePass(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	discovery := &sequenceDiscovery{results: []domain.DiscoveryResult{
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-0", Endpoint: "db-0.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleReader},
		}},
		{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
		}},
	}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Discovery: discovery,
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-0": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
			"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("initial reconcile failed: %v", err)
	}
	stored := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, request.NamespacedName, stored); err != nil {
		t.Fatalf("get initial status: %v", err)
	}
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	stored.Status.LastDiscoveryTime = &old
	if err := client.Status().Update(ctx, stored); err != nil {
		t.Fatalf("age discovery status: %v", err)
	}

	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("failover reconcile failed: %v", err)
	}
	if err := client.Get(ctx, request.NamespacedName, stored); err != nil {
		t.Fatalf("get failover status: %v", err)
	}
	if !reflect.DeepEqual(stored.Status.LastAppliedMembership.Writer, []string{"db-1"}) {
		t.Fatalf("writer membership after failover = %#v", stored.Status.LastAppliedMembership.Writer)
	}
	if !containsMember(stored.Status.LastAppliedMembership.Reader, "db-0") {
		t.Fatalf("old writer must be staged as reader during the failover window: %#v", stored.Status.LastAppliedMembership.Reader)
	}
	if discovery.index < 2 {
		t.Fatalf("reconciler did not consume the second discovery observation: %d", discovery.index)
	}
}

func TestReconcilePatchesTrafficLabelsBeforeRoleServiceSelector(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "writer-pod", "db-1")
	pod.Labels[render.LabelWriter] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	checkedRoleServiceCreate := false
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if svc, ok := obj.(*corev1.Service); ok && svc.Name == render.RoleServiceName(resource.Name, "writer") {
					current := &corev1.Pod{}
					if err := c.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, current); err != nil {
						return err
					}
					if current.Labels[render.LabelTraffic] != render.TrafficTrueValue {
						t.Fatalf("role service selector must not be applied before pod traffic label patch: %#v", current.Labels)
					}
					checkedRoleServiceCreate = true
				}
				return c.Create(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}

	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}); err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if !checkedRoleServiceCreate {
		t.Fatalf("writer role service create was not observed")
	}
}

func TestReconcileRecordsEventForIgnoredInstanceOverridePgBouncerKeys(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{
		Name: "db-1",
		Config: v1alpha1.PgBouncerConfigSpec{
			PgBouncer: map[string]string{
				"auth_file":   "/override/userlist.txt",
				"listen_port": "15432",
			},
		},
	}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	recorder := events.NewFakeRecorder(4)
	reconciler := &PgBouncerAuroraReconciler{
		Client:   client,
		Scheme:   scheme,
		Recorder: recorder,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	select {
	case event := <-recorder.Events:
		for _, expected := range []string{"Warning", "IgnoredInstanceOverrideOptions", "db-1.auth_file", "db-1.listen_port"} {
			if !strings.Contains(event, expected) {
				t.Fatalf("event missing %q: %s", expected, event)
			}
		}
	case <-time.After(time.Second):
		t.Fatalf("expected ignored override warning event")
	}

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	select {
	case event := <-recorder.Events:
		t.Fatalf("ignored override event should not repeat when key set is unchanged: %s", event)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestReconcileForgetsIgnoredInstanceOverrideKeysOnNotFound(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	key := types.NamespacedName{Name: "sample", Namespace: "default"}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		lastReconcileStarted: map[types.NamespacedName]time.Time{
			key: time.Now(),
		},
		ignoredOverrideKeySets: map[types.NamespacedName]string{
			key: "db-1.auth_file",
		},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if _, exists := reconciler.lastReconcileStarted[key]; exists {
		t.Fatalf("reconcile throttle cache was not cleared")
	}
	if _, exists := reconciler.ignoredOverrideKeySets[key]; exists {
		t.Fatalf("ignored override key cache was not cleared")
	}
}

func TestReconcileSkipsApplyWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pods := []client.Object{
		readyManagedPod(resource, "db-1-pod-0", "db-1"),
		readyManagedPod(resource, "db-1-pod-1", "db-1"),
		readyManagedPod(resource, "db-2-pod-0", "db-2"),
		readyManagedPod(resource, "db-2-pod-1", "db-2"),
	}
	readerDeployment, readerReplicaSet := readyReaderRolloutObjects(resource, "db-2")
	applyGets := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource, readerDeployment, readerReplicaSet}, pods...)...).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *corev1.ConfigMap, *corev1.Service, *appsv1.Deployment:
					applyGets++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
		{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
		{Name: "db-2", Endpoint: "db-2.example", Port: 5432, Role: domain.RoleReader, AvailabilityZone: "ap-northeast-2c"},
	}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{
		"db-1": {Healthy: true, ReadyReplicas: 2, PodsReady: true},
		"db-2": {Healthy: true, ReadyReplicas: 2, PodsReady: true},
	}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	applyGets = 0
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	if applyGets != 0 {
		t.Fatalf("cached reconcile should skip desired object GETs, got %d", applyGets)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileSkipsApplyWhenChecksDueButDesiredStateUnchanged(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Second}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Second}
	applyGets := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *corev1.ConfigMap, *corev1.Service, *appsv1.Deployment:
					applyGets++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	past := metav1.NewTime(time.Now().Add(-time.Hour))
	updated.Status.LastDiscoveryTime = &past
	updated.Status.LastMonitorTime = &past
	if err := client.Status().Update(ctx, updated); err != nil {
		t.Fatalf("status update failed: %v", err)
	}
	applyGets = 0
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	if discovery.calls != 1 || monitor.calls != 1 {
		t.Fatalf("checks should run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
	if applyGets != 0 {
		t.Fatalf("unchanged due checks should skip desired object GETs, got %d", applyGets)
	}
}

func TestReconcileRollsDeploymentOnAuthFileSecretResourceVersionChange(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            resource.Spec.PgBouncer.AuthFileSecretRef.Name,
			Namespace:       resource.Namespace,
			UID:             types.UID("secret-uid"),
			ResourceVersion: "1",
		},
		Data: map[string][]byte{"userlist.txt": []byte(`"svc" "md5-old"`)},
	}
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, secret).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	deployment := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-1")
	firstHash := deployment.Spec.Template.Annotations[render.AnnotationAuthFileHash]
	if firstHash != apply.AuthFileMetadataHash(secret) {
		t.Fatalf("auth hash mismatch: got=%q want=%q", firstHash, apply.AuthFileMetadataHash(secret))
	}

	secret.Data["userlist.txt"] = []byte(`"svc" "md5-new"`)
	if err := client.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	deployment = assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-1")
	if deployment.Spec.Template.Annotations[render.AnnotationAuthFileHash] == firstHash {
		t.Fatalf("auth file hash should change during reconcile: %s", firstHash)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("secret-only update should not require expensive checks: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileRestoresMissingOwnedResourceWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	if err := client.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "sample-reader-db-1", Namespace: resource.Namespace}}); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileRepairsConfigMapWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	cm := assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	cm.Data["pgbouncer.ini"] = "broken"
	if err := client.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	updated := assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	if updated.Data["pgbouncer.ini"] == "broken" {
		t.Fatalf("configmap update not repaired")
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileRepairsServiceWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	service := assertExists[*corev1.Service](t, ctx, client, "sample-writer")
	service.Spec.Selector[render.LabelWriter] = "broken"
	if err := client.Update(ctx, service); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	updated := assertExists[*corev1.Service](t, ctx, client, "sample-writer")
	if updated.Spec.Selector[render.LabelWriter] != "true" {
		t.Fatalf("service update not repaired: %#v", updated.Spec.Selector)
	}
	if updated.Spec.Selector[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("traffic selector update not repaired: %#v", updated.Spec.Selector)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileDeletesStaleRoleServiceWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	stale := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      "sample-reader-old-writer",
		Namespace: resource.Namespace,
		Labels: map[string]string{
			render.LabelManagedBy:   render.ManagedByValue,
			render.LabelCluster:     render.ClusterLabelValue(resource.Name),
			render.LabelServiceRole: string(v1alpha1.RoleWriter),
		},
	}}
	if err := client.Create(ctx, stale); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	assertNotFound[*corev1.Service](t, ctx, client, stale.Name)
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestReconcileRepairsPodMembershipWhenChecksNotDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true}}}
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	pod := readyManagedPod(resource, "pod-db-1", "db-1")
	pod.Labels[render.LabelWriter] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	if err := client.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Labels[render.LabelWriter] = ""
	delete(pod.Labels, render.LabelRole)
	if err := client.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	discovery.calls = 0
	monitor.calls = 0

	_, err = reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelWriter] != "true" || updated.Labels[render.LabelRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("membership labels not repaired: %#v", updated.Labels)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("checks should not run: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestPatchPodMembershipAddsBeforeRemoving(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	oldPod := readyManagedPod(resource, "old-fallback-writer", "db-old")
	oldPod.Labels[render.LabelWriter] = "true"
	oldPod.Labels[render.LabelReader] = "true"
	oldPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	newPod := readyManagedPod(resource, "new-reader", "db-new")
	var patchOrder []string
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(resource, oldPod, newPod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if pod, ok := obj.(*corev1.Pod); ok {
					if pod.Name == "new-reader" && pod.Labels[render.LabelReader] == "true" {
						patchOrder = append(patchOrder, "add-new")
					}
					if pod.Name == "old-fallback-writer" && pod.Labels[render.LabelReader] == "" {
						patchOrder = append(patchOrder, "remove-fallback")
					}
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-old", Role: v1alpha1.RoleWriter},
		}, {
			InstanceObservation: domain.InstanceObservation{Name: "db-new", Role: v1alpha1.RoleReader},
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-old"}, Reader: []string{"db-new"}},
	}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	if len(patchOrder) != 2 || patchOrder[0] != "add-new" || patchOrder[1] != "remove-fallback" {
		t.Fatalf("membership patch order = %#v", patchOrder)
	}
}

func TestPatchPodMembershipDropsRoleDerivedReaderMembership(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-reader")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
		}},
		Membership: domain.ServiceMembership{},
	}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelReader] != "" || updated.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("role label should stay but member-reader should be traffic-driven: %#v", updated.Labels)
	}
}

func TestPatchPodMembershipDoesNotPromoteSuppressedTrafficLive(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-reader")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	pod.Labels[render.LabelTraffic] = render.TrafficFalseValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Reader: []string{"db-reader"}},
	}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("live pod traffic should wait for deployment rollout before promotion: %#v", updated.Labels)
	}
	needsUpdate, err := reconciler.podMembershipLabelsNeedUpdate(ctx, resource, plan, resource.Status.MissingInstances, metav1.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if needsUpdate {
		t.Fatalf("suppressed live traffic promotion should not cause repeated pod label drift")
	}
}

func TestPatchPodMembershipResumesAfterPartialFallbackRemovalFailure(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	podA := readyManagedPod(resource, "writer-a", "db-writer")
	podA.Labels[render.LabelWriter] = "true"
	podA.Labels[render.LabelReader] = "true"
	podA.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	podA.Labels[render.LabelTraffic] = render.TrafficTrueValue
	podB := podA.DeepCopy()
	podB.Name = "writer-b"
	failPodB := true
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(resource, podA, podB).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if pod, ok := obj.(*corev1.Pod); ok && pod.Name == "writer-b" && failPodB {
					failPodB = false
					return errors.New("temporary patch failure")
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-writer"}},
	}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err == nil {
		t.Fatal("first reconcile should report the temporary patch failure")
	}
	updatedA := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: podA.Name, Namespace: podA.Namespace}, updatedA); err != nil {
		t.Fatal(err)
	}
	if updatedA.Labels[render.LabelAny] != "true" {
		t.Fatalf("successful add-first patch should not be rolled back: %#v", updatedA.Labels)
	}
	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatalf("second reconcile should resume and converge: %v", err)
	}
	for _, name := range []string{podA.Name, podB.Name} {
		updated := &corev1.Pod{}
		if err := client.Get(ctx, types.NamespacedName{Name: name, Namespace: resource.Namespace}, updated); err != nil {
			t.Fatal(err)
		}
		if updated.Labels[render.LabelWriter] != "true" || updated.Labels[render.LabelReader] != "" || updated.Labels[render.LabelAny] != "true" {
			t.Fatalf("%s fallback labels not converged: %#v", name, updated.Labels)
		}
	}
}

func TestPatchPodMembershipRetriesConflict(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-1")
	pod.Labels[render.LabelReader] = "true"
	patchCount := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(resource, pod).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				patchCount++
				if patchCount == 1 {
					return apierrors.NewConflict(
						schema.GroupResource{Resource: "pods"},
						obj.GetName(),
						errors.New("pod conflict"),
					)
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-1"}},
	}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	if patchCount != 3 {
		t.Fatalf("patch count = %d", patchCount)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelWriter] != "true" || updated.Labels[render.LabelReader] != "" {
		t.Fatalf("membership labels not reconciled: %#v", updated.Labels)
	}
}

func TestPatchPodMembershipIgnoresNotFoundDuringPatch(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()

	t.Run("additions pass", func(t *testing.T) {
		pod := readyManagedPod(resource, "reader", "db-1")
		patchCount := 0
		k8sClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(resource, pod).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					patchCount++
					return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, obj.GetName())
				},
			}).
			Build()
		reconciler := &PgBouncerAuroraReconciler{Client: k8sClient, Scheme: scheme}
		plan := control.Output{
			Instances: []domain.InstancePlan{{
				InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
			}},
			Membership: domain.ServiceMembership{Writer: []string{"db-1"}},
		}

		if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
			t.Fatal(err)
		}
		if patchCount != 1 {
			t.Fatalf("patch count = %d", patchCount)
		}
	})

	t.Run("exact pass", func(t *testing.T) {
		pod := readyManagedPod(resource, "writer", "db-1")
		pod.Labels[render.LabelWriter] = "true"
		pod.Labels[render.LabelReader] = ""
		pod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
		patchCount := 0
		k8sClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(resource, pod).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					patchCount++
					return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, obj.GetName())
				},
			}).
			Build()
		reconciler := &PgBouncerAuroraReconciler{Client: k8sClient, Scheme: scheme}
		plan := control.Output{
			Instances: []domain.InstancePlan{{
				InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
			}},
			Membership: domain.ServiceMembership{Writer: []string{"db-1"}},
		}

		if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
			t.Fatal(err)
		}
		if patchCount != 1 {
			t.Fatalf("patch count = %d", patchCount)
		}
	})
}

func TestPatchPodMembershipRemovesPresentEmptyLabels(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "pod-db-1", "db-1")
	pod.Labels[render.LabelWriter] = ""
	pod.Labels[render.LabelReader] = ""
	pod.Labels[render.LabelRole] = ""
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: k8sClient, Scheme: scheme}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-1"},
	}}}

	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	for _, label := range []string{render.LabelWriter, render.LabelReader, render.LabelRole} {
		if _, ok := updated.Labels[label]; ok {
			t.Fatalf("empty membership label %q should be removed: %#v", label, updated.Labels)
		}
	}
}

func TestUpdateStatusRetriesConflict(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	statusUpdates := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" {
					statusUpdates++
					if statusUpdates == 1 {
						return apierrors.NewConflict(
							schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "pgbouncerauroras"},
							obj.GetName(),
							errors.New("status conflict"),
						)
					}
				}
				return c.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
	}}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: discovery.Instances[0],
			Healthy:             true,
			Reason:              "healthy",
			Replicas:            1,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-1"}},
	}

	err := reconciler.updateStatus(ctx, resource, discovery, plan, v1alpha1.AgentUpgradeStatus{}, nil, true, false, true, "", now, control.Decision{})
	if err != nil {
		t.Fatalf("updateStatus failed: %v", err)
	}
	if statusUpdates != 2 {
		t.Fatalf("status update count = %d", statusUpdates)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("writer status mismatch: %#v", updated.Status.LastAppliedMembership.Writer)
	}
}

func TestUpdateStatusWriterModePreservesDiscoveredWriterBaseline(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Writer: &apply.WriterApplier{},
	}
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter,
	}}}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: discovery.Instances[0],
		Healthy:             true,
		Replicas:            1,
		ReadyReplicas:       1,
	}}, Membership: domain.ServiceMembership{Reader: nil}}

	if err := reconciler.updateStatus(ctx, resource, discovery, plan, v1alpha1.AgentUpgradeStatus{}, nil, true, false, true, "", now, control.Decision{}); err != nil {
		t.Fatalf("updateStatus failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if !reflect.DeepEqual(updated.Status.LastAppliedMembership.Writer, []string{"db-new"}) {
		t.Fatalf("writer mode must preserve discovered writer baseline: %#v", updated.Status.LastAppliedMembership.Writer)
	}
}

func TestUpdateStatusDoesNotObserveNewerGeneration(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Generation = 2
	stored := resource.DeepCopy()
	stored.Generation = 3
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(stored).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
	}}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: discovery.Instances[0],
			Healthy:             true,
			Reason:              "healthy",
			Replicas:            1,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-1"}},
	}

	if err := reconciler.updateStatus(ctx, resource, discovery, plan, v1alpha1.AgentUpgradeStatus{}, nil, true, false, true, "", now, control.Decision{}); err != nil {
		t.Fatalf("updateStatus failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if updated.Status.ObservedGeneration != 2 {
		t.Fatalf("observedGeneration should follow reconciled generation, got %d", updated.Status.ObservedGeneration)
	}
}

func TestReconcileSkipsExpensiveChecksUntilIntervalsAreDue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Hour}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Hour}
	resource.Generation = 1
	resource.Status.ObservedGeneration = 1
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName:     "db-1",
		Endpoint:         "db-1.example",
		Port:             5432,
		Role:             v1alpha1.RoleWriter,
		AvailabilityZone: "ap-northeast-2a",
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-1",
		Endpoint:             "db-1.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		AvailabilityZone:     "ap-northeast-2a",
		Healthy:              true,
		ConsecutiveSuccesses: 7,
		Reason:               "healthy",
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: false, Reason: "should not be used"}}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("expensive checks should be skipped, discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if updated.Status.Instances[0].ConsecutiveSuccesses != 7 {
		t.Fatalf("cached health counters should not advance: %#v", updated.Status.Instances[0])
	}
	if !updated.Status.LastDiscoveryTime.Time.Equal(now.Time) || !updated.Status.LastMonitorTime.Time.Equal(now.Time) {
		t.Fatalf("last check times should be preserved: discovery=%v monitor=%v", updated.Status.LastDiscoveryTime, updated.Status.LastMonitorTime)
	}
}

func TestReconcileRunsMonitorWhenPodReadinessChangesBeforeInterval(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Hour}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Hour}
	resource.Generation = 1
	resource.Status.ObservedGeneration = 1
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-1",
		Endpoint:     "db-1.example",
		Port:         5432,
		Role:         v1alpha1.RoleWriter,
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:    "db-1",
		Endpoint:        "db-1.example",
		Port:            5432,
		Role:            v1alpha1.RoleWriter,
		Healthy:         false,
		ReadyReplicas:   0,
		DesiredReplicas: 1,
		Reason:          "pod not ready",
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-1",
			Namespace: resource.Namespace,
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(resource.Name),
				render.LabelInstance:  "db-1",
			},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}}},
	}
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {
		Healthy:       true,
		ReadyReplicas: 2,
		PodsReady:     true,
		Reason:        "healthy",
	}}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if discovery.calls != 0 || monitor.calls != 1 {
		t.Fatalf("pod readiness change should trigger monitor only, discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if !updated.Status.Instances[0].Healthy || updated.Status.Instances[0].ReadyReplicas != 2 {
		t.Fatalf("readiness-triggered monitor should refresh health: %#v", updated.Status.Instances[0])
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("writer membership should be applied after pod ready: %#v", updated.Status.LastAppliedMembership.Writer)
	}
}

func TestRequeueAfterUsesDefaultAndMinimumIntervals(t *testing.T) {
	resource := sampleResource()
	if got := requeueAfter(resource); got != 3*time.Second {
		t.Fatalf("default requeue interval mismatch: %v", got)
	}

	resource.Spec.Discovery.Interval = metav1.Duration{Duration: 500 * time.Millisecond}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: 200 * time.Millisecond}
	if got := requeueAfter(resource); got != time.Second {
		t.Fatalf("minimum requeue interval mismatch: %v", got)
	}

	resource = sampleResource()
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Minute}
	if got := observe.MonitorInterval(resource); got != 10*time.Second {
		t.Fatalf("monitor default should not inherit discovery interval: %v", got)
	}
	if got := requeueAfter(resource); got != 10*time.Second {
		t.Fatalf("monitor default should keep reconcile responsive: %v", got)
	}

	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Minute}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: 5 * time.Second}
	if got := requeueAfter(resource); got != 5*time.Second {
		t.Fatalf("shorter monitor interval should win: %v", got)
	}
}

func TestReconcileReportsReaderFallback(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true, ReadyReplicas: 2, PodsReady: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if !updated.Status.ServiceSummary.Reader.FallbackFromWriter || updated.Status.ServiceSummary.Reader.Members != 1 {
		t.Fatalf("reader fallback summary mismatch: %#v", updated.Status.ServiceSummary.Reader)
	}
	if updated.Status.ServiceSummary.Reader.TotalCandidates != 1 ||
		updated.Status.ServiceSummary.Reader.Healthy != 1 ||
		updated.Status.ServiceSummary.Reader.Unhealthy != 0 {
		t.Fatalf("reader fallback health summary mismatch: %#v", updated.Status.ServiceSummary.Reader)
	}
	if !hasCondition(updated.Status.Conditions, "ReaderFallback", metav1.ConditionTrue) {
		t.Fatalf("ReaderFallback condition missing: %#v", updated.Status.Conditions)
	}
}

func TestReconcileClearsReaderFallbackOnCachedHealthyReader(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	replicas := int32(1)
	resource.Spec.PgBouncer.Replicas = &replicas
	resource.Generation = 1
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Hour}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Hour}
	resource.Status.ObservedGeneration = 1
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
		{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2c"},
	}
	resource.Status.TopologyHash = domain.HashObject(resource.Status.LastKnownTopology.Instances)
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-new",
		Endpoint:             "db-new.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		AvailabilityZone:     "ap-northeast-2a",
		Healthy:              true,
		ReadyReplicas:        1,
		DesiredReplicas:      1,
		ConsecutiveSuccesses: 3,
		Reason:               "healthy",
	}, {
		InstanceName:         "db-old",
		Endpoint:             "db-old.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleReader,
		AvailabilityZone:     "ap-northeast-2c",
		Healthy:              true,
		ReadyReplicas:        1,
		DesiredReplicas:      1,
		ConsecutiveSuccesses: 1,
		Reason:               "reader recovery fast path",
	}}
	resource.Status.Conditions = []metav1.Condition{
		{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue},
		{Type: "ReaderFallback", Status: metav1.ConditionTrue, Reason: "FallbackFromWriter"},
		{Type: "Degraded", Status: metav1.ConditionTrue, Reason: "Degraded"},
	}
	resource.Status.ServiceSummary.Reader.FallbackFromWriter = true
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{}}
	newWriterPod := readyManagedPod(resource, "pod-db-new", "db-new")
	newWriterPod.Labels[render.LabelWriter] = "true"
	newWriterPod.Labels[render.LabelReader] = "true"
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelReader] = "true"
	readerDeployment, readerReplicaSet := readyReaderRolloutObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, newWriterPod, oldReaderPod, readerDeployment, readerReplicaSet).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme, Discovery: discovery, Monitor: monitor}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("cached reconcile should not run checks: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Reader) != 1 || updated.Status.LastAppliedMembership.Reader[0] != "db-old" {
		t.Fatalf("cached reconcile should clear writer fallback membership: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if updated.Status.ServiceSummary.Reader.FallbackFromWriter {
		t.Fatalf("reader fallback summary should clear: %#v", updated.Status.ServiceSummary.Reader)
	}
	if !hasCondition(updated.Status.Conditions, "ReaderFallback", metav1.ConditionFalse) {
		t.Fatalf("ReaderFallback should transition to false: %#v", updated.Status.Conditions)
	}
	if !hasCondition(updated.Status.Conditions, "Degraded", metav1.ConditionFalse) {
		t.Fatalf("Degraded should transition to false: %#v", updated.Status.Conditions)
	}
}

func TestScheduledReconcileAppliesConfirmedReaderFallback(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	replicas := int32(1)
	resource.Spec.PgBouncer.Replicas = &replicas
	resource.Generation = 1
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Hour}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Hour}
	resource.Status.ObservedGeneration = 1
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
		{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2c"},
	}
	resource.Status.TopologyHash = domain.HashObject(resource.Status.LastKnownTopology.Instances)
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-new",
		Endpoint:             "db-new.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		AvailabilityZone:     "ap-northeast-2a",
		Healthy:              true,
		ReadyReplicas:        1,
		DesiredReplicas:      1,
		ConsecutiveSuccesses: 3,
		Reason:               "healthy",
	}, {
		InstanceName:        "db-old",
		Endpoint:            "db-old.example",
		Port:                5432,
		Role:                v1alpha1.RoleReader,
		AvailabilityZone:    "ap-northeast-2c",
		Healthy:             false,
		ReadyReplicas:       1,
		DesiredReplicas:     1,
		ConsecutiveFailures: 3,
		Reason:              "direct db probe failed: connection refused",
	}}
	resource.Status.Conditions = []metav1.Condition{
		{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue},
	}
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{}}
	newWriterPod := readyManagedPod(resource, "pod-db-new", "db-new")
	newWriterPod.Labels[render.LabelWriter] = "true"
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelReader] = "true"
	readerDeployment, readerReplicaSet := readyReaderRolloutObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, newWriterPod, oldReaderPod, readerDeployment, readerReplicaSet).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      discovery,
		Monitor:        monitor,
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if discovery.calls != 0 || monitor.calls != 0 {
		t.Fatalf("scheduled reconcile should not run checks: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	reader := append([]string(nil), updated.Status.LastAppliedMembership.Reader...)
	sort.Strings(reader)
	if len(reader) != 1 || reader[0] != "db-old" {
		t.Fatalf("scheduled reconcile should keep reader role membership only: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if !updated.Status.ServiceSummary.Reader.FallbackFromWriter {
		t.Fatalf("reader fallback summary should be set: %#v", updated.Status.ServiceSummary.Reader)
	}
	readerService := &corev1.Service{}
	if err := client.Get(ctx, types.NamespacedName{Name: render.RoleServiceName(resource.Name, "reader"), Namespace: resource.Namespace}, readerService); err != nil {
		t.Fatalf("get reader service failed: %v", err)
	}
	if readerService.Spec.Selector[render.LabelAny] != "true" || readerService.Spec.Selector[render.LabelReader] != "" {
		t.Fatalf("reader service should use member-any selector during fallback: %#v", readerService.Spec.Selector)
	}
	writerPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-new", Namespace: resource.Namespace}, writerPod); err != nil {
		t.Fatalf("get writer pod failed: %v", err)
	}
	if writerPod.Labels[render.LabelReader] != "" || writerPod.Labels[render.LabelAny] != "true" {
		t.Fatalf("writer pod should use member-any fallback label only: %#v", writerPod.Labels)
	}
	if writerPod.Labels[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("writer fallback pod should be eligible for traffic: %#v", writerPod.Labels)
	}
	readerPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old", Namespace: resource.Namespace}, readerPod); err != nil {
		t.Fatalf("get unhealthy reader pod failed: %v", err)
	}
	if readerPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("unhealthy reader should keep role membership label: %#v", readerPod.Labels)
	}
	if readerPod.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("confirmed unhealthy reader should be excluded by traffic label: %#v", readerPod.Labels)
	}
}

func TestReconcileExcludesConfirmedUnhealthyReaderByTrafficLabel(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-writer",
		Endpoint:      "db-writer.example",
		Port:          5432,
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}, {
		InstanceName:  "db-reader",
		Endpoint:      "db-reader.example",
		Port:          5432,
		Role:          v1alpha1.RoleReader,
		Healthy:       true,
		ReadyReplicas: 1,
	}}
	writerPod := readyManagedPod(resource, "pod-db-writer", "db-writer")
	writerPod.Labels[render.LabelWriter] = "true"
	readerPod := readyManagedPod(resource, "pod-db-reader", "db-reader")
	readerPod.Labels[render.LabelReader] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, writerPod, readerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-writer", Endpoint: "db-writer.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-reader", Endpoint: "db-reader.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
			"db-reader": {Healthy: false, ReadyReplicas: 1, Reason: "direct db probe failed"},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	reader := append([]string(nil), updated.Status.LastAppliedMembership.Reader...)
	sort.Strings(reader)
	if len(reader) != 1 || reader[0] != "db-reader" {
		t.Fatalf("reader role membership should retain reader only: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if !updated.Status.ServiceSummary.Reader.FallbackFromWriter || updated.Status.ServiceSummary.Reader.Members != 1 {
		t.Fatalf("reader service summary should count only traffic-eligible fallback: %#v", updated.Status.ServiceSummary.Reader)
	}
	readerService := &corev1.Service{}
	if err := client.Get(ctx, types.NamespacedName{Name: render.RoleServiceName(resource.Name, "reader"), Namespace: resource.Namespace}, readerService); err != nil {
		t.Fatalf("get reader service failed: %v", err)
	}
	if readerService.Spec.Selector[render.LabelAny] != "true" || readerService.Spec.Selector[render.LabelReader] != "" {
		t.Fatalf("reader service should use member-any selector during fallback: %#v", readerService.Spec.Selector)
	}
	updatedReaderPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-reader", Namespace: resource.Namespace}, updatedReaderPod); err != nil {
		t.Fatalf("get reader pod failed: %v", err)
	}
	if updatedReaderPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("unhealthy reader should keep member-reader label: %#v", updatedReaderPod.Labels)
	}
	if updatedReaderPod.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("unhealthy reader should be excluded by traffic=false: %#v", updatedReaderPod.Labels)
	}
	updatedWriterPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-writer", Namespace: resource.Namespace}, updatedWriterPod); err != nil {
		t.Fatalf("get writer pod failed: %v", err)
	}
	if updatedWriterPod.Labels[render.LabelReader] != "" || updatedWriterPod.Labels[render.LabelAny] != "true" || updatedWriterPod.Labels[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("writer fallback should be traffic eligible: %#v", updatedWriterPod.Labels)
	}
}

func retainedInstanceDeployment(resource *v1alpha1.PgBouncerAurora, instanceName string, role v1alpha1.Role) *appsv1.Deployment {
	labels := func() map[string]string {
		out := map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(resource.Name),
			render.LabelInstance:  instanceName,
			render.LabelRole:      string(role),
		}
		if role == v1alpha1.RoleWriter {
			out[render.LabelWriter] = "true"
		} else {
			out[render.LabelReader] = "true"
		}
		return out
	}
	metaLabels := labels()
	delete(metaLabels, render.LabelWriter)
	delete(metaLabels, render.LabelReader)
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      render.InstanceResourceName(resource.Name, instanceName),
			Namespace: resource.Namespace,
			Labels:    metaLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels()},
			},
		},
	}
}

func detachTestResource(now metav1.Time) *v1alpha1.PgBouncerAurora {
	resource := sampleResource()
	resource.Generation = 1
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Hour}
	resource.Spec.Monitor.Interval = metav1.Duration{Duration: time.Hour}
	resource.Status.ObservedGeneration = 1
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
	}
	resource.Status.TopologyHash = domain.HashObject(resource.Status.LastKnownTopology.Instances)
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-1",
		Endpoint:             "db-1.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		AvailabilityZone:     "ap-northeast-2a",
		Healthy:              true,
		ReadyReplicas:        1,
		DesiredReplicas:      1,
		ConsecutiveSuccesses: 3,
		Reason:               "healthy",
	}}
	resource.Status.Conditions = []metav1.Condition{
		{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue},
	}
	return resource
}

func TestReconcileDetachesRetainedReaderMembershipPastThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := detachTestResource(now)
	pastMissing := metav1.NewTime(now.Add(-domain.RemoveAfterMissingDuration(resource) - time.Second))
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleReader,
		MissingCount:     3,
		FirstMissingTime: &pastMissing,
		LastMissingTime:  &now,
	}}
	retained := retainedInstanceDeployment(resource, "db-old", v1alpha1.RoleReader)
	retained.Spec.Template.Labels[render.LabelReader] = "true"
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	oldReaderPod.Labels[render.LabelReader] = "true"
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, retained, oldReaderPod, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updatedDeployment := &appsv1.Deployment{}
	if err := client.Get(ctx, types.NamespacedName{Name: retained.Name, Namespace: resource.Namespace}, updatedDeployment); err != nil {
		t.Fatalf("get retained deployment failed: %v", err)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelReader] != "" {
		t.Fatalf("retained template should drop member-reader: %#v", updatedDeployment.Spec.Template.Labels)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("retained template should keep role label: %#v", updatedDeployment.Spec.Template.Labels)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("retained template should mark traffic none: %#v", updatedDeployment.Spec.Template.Labels)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get retained pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelReader] != "" {
		t.Fatalf("retained pod should drop member-reader: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("retained pod should keep role label: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("retained pod should mark traffic none: %#v", updatedPod.Labels)
	}
}

func TestReconcileKeepsMissingReaderMembershipBeforeThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := detachTestResource(now)
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleReader,
		MissingCount:     2,
		FirstMissingTime: &now,
		LastMissingTime:  &now,
	}}
	retained := retainedInstanceDeployment(resource, "db-old", v1alpha1.RoleReader)
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	oldReaderPod.Labels[render.LabelReader] = "true"
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, retained, oldReaderPod, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updatedDeployment := &appsv1.Deployment{}
	if err := client.Get(ctx, types.NamespacedName{Name: retained.Name, Namespace: resource.Namespace}, updatedDeployment); err != nil {
		t.Fatalf("get retained deployment failed: %v", err)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelReader] != "true" {
		t.Fatalf("pre-threshold template should keep member-reader: %#v", updatedDeployment.Spec.Template.Labels)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("pre-threshold pod should keep member-reader: %#v", updatedPod.Labels)
	}
}

func TestReconcileDetachesRetainedWriterMembershipPastThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := detachTestResource(now)
	pastMissing := metav1.NewTime(now.Add(-domain.RemoveAfterMissingDuration(resource) - time.Second))
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old-writer",
		Role:             v1alpha1.RoleWriter,
		MissingCount:     3,
		FirstMissingTime: &pastMissing,
		LastMissingTime:  &now,
	}}
	retained := retainedInstanceDeployment(resource, "db-old-writer", v1alpha1.RoleWriter)
	oldWriterPod := readyManagedPod(resource, "pod-db-old-writer", "db-old-writer")
	oldWriterPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	oldWriterPod.Labels[render.LabelWriter] = "true"
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, retained, oldWriterPod, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updatedDeployment := &appsv1.Deployment{}
	if err := client.Get(ctx, types.NamespacedName{Name: retained.Name, Namespace: resource.Namespace}, updatedDeployment); err != nil {
		t.Fatalf("get retained deployment failed: %v", err)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelWriter] != "" {
		t.Fatalf("retained template should drop member-writer: %#v", updatedDeployment.Spec.Template.Labels)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("retained template should keep role label: %#v", updatedDeployment.Spec.Template.Labels)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("retained template should mark traffic none: %#v", updatedDeployment.Spec.Template.Labels)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old-writer", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get retained pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelWriter] != "" {
		t.Fatalf("retained pod should drop member-writer: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("retained pod should keep role label: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("retained pod should mark traffic none: %#v", updatedPod.Labels)
	}
}

func TestTrafficDetachedInstancesExcludesReappearedInstance(t *testing.T) {
	now := metav1.Now()
	pastMissing := metav1.NewTime(now.Add(-domain.RemoveAfterMissingDuration(nil) - time.Second))
	resource := sampleResource()
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		MissingCount:     3,
		FirstMissingTime: &pastMissing,
	}, {
		InstanceName:     "db-gone",
		MissingCount:     3,
		FirstMissingTime: &pastMissing,
	}, {
		InstanceName:     "db-transient",
		MissingCount:     2,
		FirstMissingTime: &pastMissing,
	}}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-old", Role: v1alpha1.RoleReader},
	}}}

	detached := trafficDetachedInstancesAt(resource, plan, resource.Status.MissingInstances, now)
	if detached["db-old"] {
		t.Fatalf("reappeared instance must not be detached: %#v", detached)
	}
	if !detached["db-gone"] {
		t.Fatalf("threshold-exceeded missing instance must be detached: %#v", detached)
	}
	if detached["db-transient"] {
		t.Fatalf("pre-threshold missing instance must not be detached: %#v", detached)
	}
}

func TestTrafficDetachedInstancesWaitsForRemoveWindow(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-gone",
		MissingCount:     8,
		FirstMissingTime: &now,
	}}

	detached := trafficDetachedInstancesAt(resource, control.Output{}, resource.Status.MissingInstances, now)
	if detached["db-gone"] {
		t.Fatalf("missing instance must not detach before removeAfterMissingSeconds passes: %#v", detached)
	}
}

func TestTrafficDetachedInstancesDoesNotTrafficNoneFailoverOldWriter(t *testing.T) {
	now := metav1.Now()
	pastMissing := metav1.NewTime(now.Add(-domain.RemoveAfterMissingDuration(nil) - time.Second))
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := sampleResource()
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		MissingCount:     8,
		FirstMissingTime: &pastMissing,
	}, {
		InstanceName:     "db-gone",
		MissingCount:     8,
		FirstMissingTime: &pastMissing,
	}}

	detached := trafficDetachedInstancesAt(resource, control.Output{}, resource.Status.MissingInstances, now)
	if detached["db-old"] {
		t.Fatalf("failover window old writer must not become traffic=none: %#v", detached)
	}
	if !detached["db-gone"] {
		t.Fatalf("unprotected missing instance should still be detached: %#v", detached)
	}
}

func TestEffectiveFailoverWindowReconstructsMissingOldWriterBeforeStatusRoundTrip(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	missing := []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleWriter,
		MissingCount:     8,
		FirstMissingTime: &now,
		LastMissingTime:  &now,
	}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-new", Role: domain.RoleWriter},
			Healthy:             true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Writer: []string{"db-new"}, Reader: []string{"db-new"}},
	}

	window := control.EffectiveFailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, domain.DiscoveryResult{Trusted: true}, plan, missing, now)
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("missing old writer should reconstruct effective failover window: %#v", window)
	}
	effective := resource.DeepCopy()
	effective.Status.FailoverWindow = window
	detached := trafficDetachedInstancesAt(effective, plan, missing, now)
	if detached["db-old"] {
		t.Fatalf("reconstructed failover window must protect old writer from traffic=none: %#v", detached)
	}
}

func TestReconcileResumesFailoverWindowFromStatus(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(30 * time.Second))
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter},
	}
	resource.Status.TopologyHash = domain.HashObject(resource.Status.LastKnownTopology.Instances)
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new"}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName: "db-old",
		Endpoint:     "db-old.example",
		Port:         5432,
		Role:         v1alpha1.RoleWriter,
		MissingCount: 8,
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:    "db-new",
		Endpoint:        "db-new.example",
		Port:            5432,
		Role:            v1alpha1.RoleWriter,
		Healthy:         true,
		ReadyReplicas:   1,
		DesiredReplicas: 2,
		Reason:          "healthy",
	}}
	oldWriterPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldWriterPod.Labels[render.LabelWriter] = "true"
	oldWriterPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	oldWriterPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, oldWriterPod).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get updated resource failed: %v", err)
	}
	reader := append([]string(nil), updated.Status.LastAppliedMembership.Reader...)
	sort.Strings(reader)
	if !stringSliceContains(reader, "db-old") {
		t.Fatalf("active failover window should stage old writer as reader membership from status: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: oldWriterPod.Name, Namespace: oldWriterPod.Namespace}, updatedPod); err != nil {
		t.Fatalf("get old writer pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelWriter] != "" || updatedPod.Labels[render.LabelReader] != "true" || updatedPod.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("old writer pod should stage as reader with traffic=false from persisted failover window: %#v", updatedPod.Labels)
	}
}

func TestTrafficIntentSetForceNoneOverridesHealthyReaderAndForceTrue(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true,
			ReadyReplicas:       1,
		}},
		TrafficForceTrue: []string{"db-reader"},
		TrafficForceNone: []string{"db-reader"},
	}

	intent := trafficIntentSet(plan)
	if intent["db-reader"] != render.TrafficNoneValue {
		t.Fatalf("force-none should override healthy reader and force-true: %#v", intent)
	}
}

func TestTrafficIntentSetDefaultsUnhealthyReaderToFalse(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             false,
			ReadyReplicas:       1,
		}},
	}

	intent := trafficIntentSet(plan)
	if intent["db-reader"] != render.TrafficFalseValue {
		t.Fatalf("unhealthy reader should default to traffic=false: %#v", intent)
	}
}

func TestTrafficIntentSetRequiresAllPodsReadyForReaderTraffic(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true,
			ReadyReplicas:       1,
			Replicas:            2,
		}},
	}

	intent := trafficIntentSet(plan)
	if intent["db-reader"] != render.TrafficFalseValue {
		t.Fatalf("not-all-ready reader should stay out of traffic: %#v", intent)
	}
}

func TestScheduledReconcileKeepsMonitorFailedCondition(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := detachTestResource(now)
	resource.Status.Conditions = []metav1.Condition{
		{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue, Reason: "DiscoveryTrusted"},
		{Type: "MonitorSucceeded", Status: metav1.ConditionFalse, Reason: "MonitorFailed", Message: "monitor check failed: probe timeout"},
	}
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if !hasCondition(updated.Status.Conditions, "MonitorSucceeded", metav1.ConditionFalse) {
		t.Fatalf("scheduled reconcile must not overwrite recorded monitor failure: %#v", updated.Status.Conditions)
	}
	for _, condition := range updated.Status.Conditions {
		if condition.Type == "MonitorSucceeded" && condition.Message != "monitor check failed: probe timeout" {
			t.Fatalf("monitor failure message should be preserved: %#v", condition)
		}
	}
	if !hasCondition(updated.Status.Conditions, "Degraded", metav1.ConditionTrue) {
		t.Fatalf("Degraded should keep the monitor failure contribution: %#v", updated.Status.Conditions)
	}
}

func TestReaderFallbackDoesNotDegradeCluster(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
			Healthy:             true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{
			Writer: []string{"db-1"},
			Reader: []string{"db-1"},
		},
		Reasons: []string{"reader fallback to writer"},
	}

	for _, planReason := range []string{
		"reader fallback to writer",
		"reader fallback to writer: no confirmed reader",
		"reader fallback carried: cached health",
	} {
		plan.Reasons = []string{planReason}
		status, reason, message := degradedCondition(
			domain.DiscoveryResult{Trusted: true},
			plan,
			"",
			metav1.ConditionTrue,
			"",
			metav1.ConditionTrue,
			"",
			metav1.ConditionTrue,
			"",
			"",
		)
		if status != metav1.ConditionFalse || reason != "Healthy" || message != "" {
			t.Fatalf("reader fallback %q should not degrade cluster: status=%s reason=%s message=%q", planReason, status, reason, message)
		}
	}
}

func TestReconcileReportsRoleMismatch(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Monitor.FailureThreshold = 1
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {
			Healthy: false,
			Reason:  "role mismatch: discovery=writer monitor=reader",
		}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if !hasCondition(updated.Status.Conditions, "RoleMismatch", metav1.ConditionTrue) {
		t.Fatalf("RoleMismatch condition missing: %#v", updated.Status.Conditions)
	}
}

func TestRoleServiceSummaryUsesRenderedServiceName(t *testing.T) {
	resource := sampleResource()
	resource.Name = "sample-pgbouncer-aurora-operator-cluster-name"
	resource.Spec.Services.Writer.Name = "writer"
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
		Healthy:             true,
	}}, Membership: domain.ServiceMembership{Writer: []string{"db-1"}}}

	summary := serviceSummaryStatus(resource, plan, writerReadiness{})
	if summary.Writer.ServiceName != render.RoleServiceName(resource.Name, "writer") {
		t.Fatalf("service name mismatch: %s", summary.Writer.ServiceName)
	}
	if len(summary.Writer.ServiceName) > 63 {
		t.Fatalf("service name too long: %s", summary.Writer.ServiceName)
	}
}

func TestReconcileDoesNotApplyWhenDiscoveryUntrusted(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"old-db"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:    "old-db",
		Endpoint:        "old-db.example",
		Port:            5432,
		Role:            v1alpha1.RoleWriter,
		Healthy:         true,
		DesiredReplicas: 1,
		ReadyReplicas:   1,
		Reason:          "healthy",
	}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: false, Reason: "timeout", Instances: []domain.InstanceObservation{{
			Name: "new-db", Endpoint: "new-db.example", Role: domain.RoleWriter,
		}}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	service := &corev1.Service{}
	err = client.Get(ctx, types.NamespacedName{Name: "sample-reader-new-db", Namespace: resource.Namespace}, service)
	if err == nil {
		t.Fatalf("unexpected service created during frozen reconcile")
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "old-db" {
		t.Fatalf("last applied membership should be preserved: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	if len(updated.Status.Instances) != 1 || updated.Status.Instances[0].InstanceName != "old-db" || updated.Status.ServiceSummary.Writer.Members != 1 {
		t.Fatalf("frozen status should preserve old instance summary: instances=%#v summary=%#v", updated.Status.Instances, updated.Status.ServiceSummary.Writer)
	}
	if !hasCondition(updated.Status.Conditions, "Frozen", metav1.ConditionTrue) {
		t.Fatalf("Frozen true condition missing: %#v", updated.Status.Conditions)
	}
	if !hasCondition(updated.Status.Conditions, "Reconciled", metav1.ConditionFalse) {
		t.Fatalf("Reconciled false condition missing: %#v", updated.Status.Conditions)
	}
	if !hasCondition(updated.Status.Conditions, "Degraded", metav1.ConditionTrue) {
		t.Fatalf("Degraded true condition missing: %#v", updated.Status.Conditions)
	}
}

func TestReconcileUsesCachedDiscoveryBeforeFailureThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.FailureThreshold = 3
	resource.Status.ConsecutiveDiscoveryFailures = 1
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName:     "old-db",
		Endpoint:         "old-db.example",
		Port:             5432,
		Role:             v1alpha1.RoleWriter,
		AvailabilityZone: "ap-northeast-2a",
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: false, Reason: "timeout"}},
		Monitor:   fakeMonitor{health: map[string]domain.HealthStatus{"old-db": {Healthy: true, ReadyReplicas: 1, PodsReady: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	assertExists[*corev1.Service](t, ctx, client, "sample-reader-old-db")
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if updated.Status.ConsecutiveDiscoveryFailures != 2 {
		t.Fatalf("discovery failures = %d", updated.Status.ConsecutiveDiscoveryFailures)
	}
	if !hasCondition(updated.Status.Conditions, "DiscoveryTrusted", metav1.ConditionTrue) {
		t.Fatalf("cached discovery should stay trusted before threshold: %#v", updated.Status.Conditions)
	}
	if hasCondition(updated.Status.Conditions, "Frozen", metav1.ConditionTrue) {
		t.Fatalf("plan should not freeze before threshold: %#v", updated.Status.Conditions)
	}
}

func TestReconcileFreezesAtDiscoveryFailureThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.FailureThreshold = 3
	resource.Status.ConsecutiveDiscoveryFailures = 2
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "old-db",
		Endpoint:     "old-db.example",
		Port:         5432,
		Role:         v1alpha1.RoleWriter,
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: false, Reason: "timeout"}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if updated.Status.ConsecutiveDiscoveryFailures != 3 {
		t.Fatalf("discovery failures = %d", updated.Status.ConsecutiveDiscoveryFailures)
	}
	if !hasCondition(updated.Status.Conditions, "Frozen", metav1.ConditionTrue) {
		t.Fatalf("plan should freeze at threshold: %#v", updated.Status.Conditions)
	}
}

func TestReconcileKeepsCachedHealthWhenMonitorFails(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:         "db-1",
		Endpoint:             "db-1.example",
		Port:                 5432,
		Role:                 v1alpha1.RoleWriter,
		Healthy:              true,
		ConsecutiveSuccesses: 3,
		Reason:               "healthy",
	}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{err: errors.New("secret missing")},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile should not fail on monitor error: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("writer membership should be preserved: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	if !hasCondition(updated.Status.Conditions, "MonitorSucceeded", metav1.ConditionFalse) {
		t.Fatalf("MonitorSucceeded false condition missing: %#v", updated.Status.Conditions)
	}
	if !hasCondition(updated.Status.Conditions, "Degraded", metav1.ConditionTrue) {
		t.Fatalf("Degraded true condition missing: %#v", updated.Status.Conditions)
	}
	if updated.Status.LastMonitorTime != nil {
		t.Fatalf("failed monitor should not advance LastMonitorTime: %v", updated.Status.LastMonitorTime)
	}
}

func TestReconcilePreservesWriterAndReaderMembershipWhenMonitorFails(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-2"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{
		{
			InstanceName:         "db-1",
			Endpoint:             "db-1.example",
			Port:                 5432,
			Role:                 v1alpha1.RoleWriter,
			Healthy:              true,
			ConsecutiveSuccesses: 3,
			Reason:               "healthy",
		},
		{
			InstanceName:         "db-2",
			Endpoint:             "db-2.example",
			Port:                 5432,
			Role:                 v1alpha1.RoleReader,
			Healthy:              true,
			ConsecutiveSuccesses: 3,
			Reason:               "healthy",
		},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-2", Endpoint: "db-2.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: fakeMonitor{err: errors.New("db-1: monitor configuration failed: password authentication failed for user svc")},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile should not fail on monitor error: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("writer membership should be preserved: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	if len(updated.Status.LastAppliedMembership.Reader) != 1 || updated.Status.LastAppliedMembership.Reader[0] != "db-2" {
		t.Fatalf("reader membership should be preserved: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if !hasCondition(updated.Status.Conditions, "MonitorSucceeded", metav1.ConditionFalse) {
		t.Fatalf("MonitorSucceeded false condition missing: %#v", updated.Status.Conditions)
	}
}

func TestReconcilePatchesLivePodMembership(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: resource.Namespace, Labels: map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   "sample",
		render.LabelInstance:  "db-1",
	}}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleReader,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-1", Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelReader] != "true" {
		t.Fatalf("reader membership label missing on live pod: %#v", updated.Labels)
	}
	if updated.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("role label missing on live pod: %#v", updated.Labels)
	}
}

func TestRequestsForManagedPod(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "pod-1",
		Namespace: "default",
		Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   "sample",
			render.LabelInstance:  "db-1",
		},
	}}

	reconciler := &PgBouncerAuroraReconciler{}
	requests := reconciler.requestsForManagedPod(context.Background(), pod)
	if len(requests) != 1 || requests[0].Name != "sample" || requests[0].Namespace != "default" {
		t.Fatalf("request mismatch: %#v", requests)
	}

	pod.Labels[render.LabelManagedBy] = "other"
	if got := reconciler.requestsForManagedPod(context.Background(), pod); len(got) != 0 {
		t.Fatalf("unmanaged pod should not enqueue: %#v", got)
	}
}

func TestRequestsForManagedPodUsesClusterNameAnnotation(t *testing.T) {
	clusterName := "cluster.with.dot.and-a-very-long-name-that-exceeds-kubernetes-label-value-limit"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "pod-1",
		Namespace: "default",
		Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(clusterName),
			render.LabelInstance:  "db-1",
		},
		Annotations: map[string]string{render.AnnotationClusterName: clusterName},
	}}

	requests := (&PgBouncerAuroraReconciler{}).requestsForManagedPod(context.Background(), pod)
	if len(requests) != 1 || requests[0].Name != clusterName {
		t.Fatalf("request mismatch: %#v", requests)
	}
}

func TestRequestsForManagedPodHonorsWatchName(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "pod-1",
		Namespace: "default",
		Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   "sample",
			render.LabelInstance:  "db-1",
		},
	}}

	if got := (&PgBouncerAuroraReconciler{WatchName: "other"}).requestsForManagedPod(context.Background(), pod); len(got) != 0 {
		t.Fatalf("watch name mismatch should not enqueue: %#v", got)
	}
	if got := (&PgBouncerAuroraReconciler{WatchName: "*"}).requestsForManagedPod(context.Background(), pod); len(got) != 1 {
		t.Fatalf("star watch name should enqueue: %#v", got)
	}
	if got := (&PgBouncerAuroraReconciler{WatchName: "sample"}).requestsForManagedPod(context.Background(), pod); len(got) != 1 {
		t.Fatalf("matching watch name should enqueue: %#v", got)
	}
	if got := (&PgBouncerAuroraReconciler{WatchName: "other,sample"}).requestsForManagedPod(context.Background(), pod); len(got) != 1 {
		t.Fatalf("matching watch names should enqueue: %#v", got)
	}
}

func TestMatchesWatchName(t *testing.T) {
	for _, watchName := range []string{"", "*", " sample ", "other,sample", "other, sample "} {
		if !(&PgBouncerAuroraReconciler{WatchName: watchName}).matchesWatchName("sample") {
			t.Fatalf("watch name %q should match sample", watchName)
		}
	}
	if (&PgBouncerAuroraReconciler{WatchName: "other"}).matchesWatchName("sample") {
		t.Fatalf("different watch name should not match")
	}
}

func TestReconcileHonorsWatchNameBeforeFetchingResource(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).Build()
	discovery := &countingDiscovery{}
	reconciler := &PgBouncerAuroraReconciler{
		Client:    c,
		Scheme:    scheme,
		Discovery: discovery,
		WatchName: "target",
	}

	result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "other", Namespace: "default"}})
	if err != nil {
		t.Fatalf("reconcile should ignore non-target watch name without error: %v", err)
	}
	if result != (ctrl.Result{}) {
		t.Fatalf("result should be empty for ignored watch name: %#v", result)
	}
	if discovery.calls != 0 {
		t.Fatalf("discovery should not be called for ignored watch name, calls=%d", discovery.calls)
	}
}

func TestReconcileThrottlesSameResourceWithinMinimumInterval(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	monitor := &countingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true}}}
	reconciler := &PgBouncerAuroraReconciler{
		Client:               c,
		Scheme:               scheme,
		Discovery:            discovery,
		Monitor:              monitor,
		ReconcileMinInterval: time.Hour,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile failed: %v", err)
	}
	result, err := reconciler.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("second reconcile should throttle without error: %v", err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("throttled reconcile should requeue after remaining interval: %#v", result)
	}
	if discovery.calls != 1 || monitor.calls != 1 {
		t.Fatalf("second reconcile should not run discovery/monitor: discovery=%d monitor=%d", discovery.calls, monitor.calls)
	}
}

func TestGenerationChangedPredicateIgnoresStatusOnlyUpdates(t *testing.T) {
	oldResource := sampleResource()
	oldResource.Generation = 1
	newResource := oldResource.DeepCopy()
	newResource.Status.ObservedGeneration = 1

	p := predicate.GenerationChangedPredicate{}
	if p.Update(event.UpdateEvent{ObjectOld: oldResource, ObjectNew: newResource}) {
		t.Fatalf("status-only update should not pass generation changed predicate")
	}
	newResource.Generation = 2
	if !p.Update(event.UpdateEvent{ObjectOld: oldResource, ObjectNew: newResource}) {
		t.Fatalf("spec generation update should pass generation changed predicate")
	}
}

func TestMaxConcurrentReconcilesDefaultAndOverride(t *testing.T) {
	if got := (&PgBouncerAuroraReconciler{}).maxConcurrentReconciles(); got != 64 {
		t.Fatalf("default max concurrent reconciles mismatch: %d", got)
	}
	if got := (&PgBouncerAuroraReconciler{MaxConcurrentReconciles: 3}).maxConcurrentReconciles(); got != 3 {
		t.Fatalf("overridden max concurrent reconciles mismatch: %d", got)
	}
}

func TestApplyDesiredRollsDeploymentOnAuthFileSecretResourceVersionChange(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:            resource.Spec.PgBouncer.AuthFileSecretRef.Name,
			Namespace:       resource.Namespace,
			UID:             types.UID("secret-uid"),
			ResourceVersion: "1",
		},
		Data: map[string][]byte{"userlist.txt": []byte(`"svc" "md5-old"`)},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, secret).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: c, Scheme: scheme}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
		Replicas:            1,
	}}}

	if err := reconciler.applyDesired(ctx, resource, plan, nil); err != nil {
		t.Fatal(err)
	}
	deployment := assertExists[*appsv1.Deployment](t, ctx, c, "sample-reader-db-1")
	firstHash := deployment.Spec.Template.Annotations[render.AnnotationAuthFileHash]
	if firstHash == "" || firstHash != apply.AuthFileMetadataHash(secret) {
		t.Fatalf("auth file hash mismatch: got=%q want=%q", firstHash, apply.AuthFileMetadataHash(secret))
	}

	secret.Data["userlist.txt"] = []byte(`"svc" "md5-new"`)
	if err := c.Update(ctx, secret); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.applyDesired(ctx, resource, plan, nil); err != nil {
		t.Fatal(err)
	}
	deployment = assertExists[*appsv1.Deployment](t, ctx, c, "sample-reader-db-1")
	if deployment.Spec.Template.Annotations[render.AnnotationAuthFileHash] == firstHash {
		t.Fatalf("auth file hash should change when secret resourceVersion changes: %s", firstHash)
	}
}

func TestDeploymentDbiMetadataNeedsUpdateRequiresNonEmptyIdentity(t *testing.T) {
	resource := sampleResource()
	existing := render.InstanceDeployment(render.InstanceRenderInput{
		Owner: resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{
			Name:          "db-1",
			DbiResourceId: "dbi-old",
		}},
	})
	expected := render.InstanceDeployment(render.InstanceRenderInput{
		Owner: resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{
			Name:          "db-1",
			DbiResourceId: "dbi-new",
		}},
	})

	if !deploymentDbiMetadataNeedsUpdate(existing, expected) {
		t.Fatalf("expected different non-empty DBI identities to require update")
	}

	delete(existing.Labels, render.LabelDbiResourceID)
	if !deploymentDbiMetadataNeedsUpdate(existing, expected) {
		t.Fatalf("expected missing DBI label to be backfilled when desired DBI is known")
	}

	existing.Labels[render.LabelDbiResourceID] = "dbi-old"
	expected.Labels[render.LabelDbiResourceID] = ""
	if deploymentDbiMetadataNeedsUpdate(existing, expected) {
		t.Fatalf("unknown desired DBI should not be treated as replacement")
	}
}

func TestPodTemplateComparisonIgnoresDeprecatedServiceAccountDefaulting(t *testing.T) {
	resource := sampleResource()
	resource.Spec.PgBouncer.ServiceAccountName = "pgbouncer-options"
	expected := render.InstanceDeployment(render.InstanceRenderInput{
		Owner: resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{
			Name: "db-1",
		}},
	})
	existing := expected.DeepCopy()
	existing.Spec.Template.Spec.DeprecatedServiceAccount = "pgbouncer-options"

	if !podTemplateSemanticallyEqual(existing.Spec.Template, expected.Spec.Template) {
		t.Fatalf("deprecated serviceAccount defaulting should not require update")
	}
}

func TestApplyDesiredStoresDbiIdentityOnDeploymentMetadataOnly(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: c, Scheme: scheme}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{
			Name:          "db-1",
			Endpoint:      "db-1.example",
			Port:          5432,
			Role:          domain.RoleWriter,
			DbiResourceId: "dbi-new",
		},
		Replicas: 1,
	}}}

	if err := reconciler.applyDesired(ctx, resource, plan, nil); err != nil {
		t.Fatal(err)
	}

	deployment := assertExists[*appsv1.Deployment](t, ctx, c, "sample-reader-db-1")
	if deployment.Labels[render.LabelDbiResourceID] != "dbi-new" {
		t.Fatalf("deployment DBI label mismatch: %q", deployment.Labels[render.LabelDbiResourceID])
	}
	if deployment.Annotations[render.AnnotationDbiResourceID] != "dbi-new" {
		t.Fatalf("deployment DBI annotation mismatch: %q", deployment.Annotations[render.AnnotationDbiResourceID])
	}
	if value := deployment.Spec.Template.Labels[render.LabelDbiResourceID]; value != "" {
		t.Fatalf("pod template must not carry DBI label: %q", value)
	}
	if value := deployment.Spec.Template.Annotations[render.AnnotationDbiResourceID]; value != "" {
		t.Fatalf("pod template must not carry DBI annotation: %q", value)
	}
	if value := deployment.Spec.Selector.MatchLabels[render.LabelDbiResourceID]; value != "" {
		t.Fatalf("selector must not carry DBI label: %q", value)
	}
}

func TestApplyDesiredPreservesDbiIdentityWhenDesiredDbiUnknown(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	existing := render.InstanceDeployment(render.InstanceRenderInput{
		Owner: resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{
			Name:          "db-1",
			Endpoint:      "db-1.example",
			Port:          5432,
			Role:          domain.RoleWriter,
			DbiResourceId: "dbi-old",
		}},
	})
	if existing.Spec.Template.Annotations == nil {
		existing.Spec.Template.Annotations = map[string]string{}
	}
	existing.Spec.Template.Annotations[render.AnnotationDbiResourceID] = "dbi-old"
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, existing).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: c, Scheme: scheme}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{
			Name:     "db-1",
			Endpoint: "db-1.example",
			Port:     5432,
			Role:     domain.RoleWriter,
		},
		Replicas: 1,
	}}}

	if err := reconciler.applyDesired(ctx, resource, plan, nil); err != nil {
		t.Fatal(err)
	}

	deployment := assertExists[*appsv1.Deployment](t, ctx, c, "sample-reader-db-1")
	if deployment.Labels[render.LabelDbiResourceID] != "dbi-old" {
		t.Fatalf("known deployment DBI label should be preserved while desired DBI is unknown: %q", deployment.Labels[render.LabelDbiResourceID])
	}
	if deployment.Annotations[render.AnnotationDbiResourceID] != "dbi-old" {
		t.Fatalf("known deployment DBI annotation should be preserved while desired DBI is unknown: %q", deployment.Annotations[render.AnnotationDbiResourceID])
	}
	if value := deployment.Spec.Template.Annotations[render.AnnotationDbiResourceID]; value != "" {
		t.Fatalf("legacy pod template DBI annotation should be removed: %q", value)
	}
}

func TestApplyDesiredSkipsAuthSecretLookupWithoutInstances(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	secretGets := 0
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(resource).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Secret); ok {
					secretGets++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: c, Scheme: scheme}

	if err := reconciler.applyDesired(ctx, resource, control.Output{}, nil); err != nil {
		t.Fatal(err)
	}
	if secretGets != 0 {
		t.Fatalf("secret get count = %d", secretGets)
	}
}

func TestApplyDesiredDeletesStaleRoleServices(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Services.Writer.Name = "writer-v2"
	resource.Spec.Services.Reader.Name = "reader-v2"
	staleWriter := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      "sample-writer",
		Namespace: resource.Namespace,
		Labels: map[string]string{
			render.LabelManagedBy:   render.ManagedByValue,
			render.LabelCluster:     render.ClusterLabelValue(resource.Name),
			render.LabelServiceRole: string(v1alpha1.RoleWriter),
		},
	}}
	staleReader := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      "sample-reader",
		Namespace: resource.Namespace,
		Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(resource.Name),
		},
	}, Spec: corev1.ServiceSpec{Selector: map[string]string{render.LabelReader: "true"}}}
	perInstance := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      "sample-reader-db-1",
		Namespace: resource.Namespace,
		Labels: map[string]string{
			render.LabelManagedBy:   render.ManagedByValue,
			render.LabelCluster:     render.ClusterLabelValue(resource.Name),
			render.LabelInstance:    "db-1",
			render.LabelServiceRole: string(v1alpha1.RoleWriter),
		},
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, staleWriter, staleReader, perInstance).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: c, Scheme: scheme}

	if err := reconciler.applyDesired(ctx, resource, control.Output{}, nil); err != nil {
		t.Fatal(err)
	}

	assertNotFound[*corev1.Service](t, ctx, c, "sample-writer")
	assertNotFound[*corev1.Service](t, ctx, c, "sample-reader")
	assertExists[*corev1.Service](t, ctx, c, "sample-writer-v2")
	assertExists[*corev1.Service](t, ctx, c, "sample-reader-v2")
	assertExists[*corev1.Service](t, ctx, c, "sample-reader-db-1")
}

func TestReconcileTracksMissingInstanceAndRetainsResources(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName:     "db-old",
		Endpoint:         "db-old.example",
		Port:             15432,
		Role:             v1alpha1.RoleReader,
		AvailabilityZone: "ap-northeast-2a",
		DbiResourceId:    "dbi-old",
	}}
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old-pod", Namespace: resource.Namespace, Labels: map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   "sample",
		render.LabelInstance:  "db-old",
		render.LabelReader:    "true",
	}}}
	oldObjects := staleInstanceObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource, oldPod}, oldObjects...)...).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-old")
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.MissingInstances) != 1 ||
		updated.Status.MissingInstances[0].InstanceName != "db-old" ||
		updated.Status.MissingInstances[0].MissingCount != 1 {
		t.Fatalf("missing instance status mismatch: %#v", updated.Status.MissingInstances)
	}
	missing := updated.Status.MissingInstances[0]
	if missing.Endpoint != "db-old.example" || missing.Port != 15432 ||
		missing.Role != v1alpha1.RoleReader ||
		missing.AvailabilityZone != "ap-northeast-2a" ||
		missing.DbiResourceId != "dbi-old" {
		t.Fatalf("missing instance should retain last topology metadata: %#v", missing)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "old-pod", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatal(err)
	}
	if updatedPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("missing reader label should be retained before threshold: %#v", updatedPod.Labels)
	}
}

func TestReconcilePreservesMissingInstanceBeforeRemoveThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-old"}}
	resource.Status.LastAppliedMembership.Reader = []string{"db-old"}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old-pod", Namespace: resource.Namespace, Labels: map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
		render.LabelInstance:  "db-old",
		render.LabelReader:    "true",
	}}}
	oldObjects := staleInstanceObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource, oldPod}, oldObjects...)...).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{
			Trusted: true,
			Instances: []domain.InstanceObservation{{
				Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
			}},
		}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.MissingInstances) != 1 ||
		updated.Status.MissingInstances[0].InstanceName != "db-old" ||
		updated.Status.MissingInstances[0].MissingCount != 1 {
		t.Fatalf("missing instance status should follow missing debounce flow: %#v", updated.Status.MissingInstances)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "old-pod", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatal(err)
	}
	if updatedPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("missing reader label should be preserved before threshold: %#v", updatedPod.Labels)
	}
}

func TestMissingInstancesForFreshRDSMetadataBypassesReaderDebounce(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	for _, tc := range []struct {
		name           string
		metadata       []domain.RDSMetadataObservation
		wantMissingCnt int32
	}{
		{
			name: "reader deleting",
			metadata: []domain.RDSMetadataObservation{
				{InstanceName: "db-1", Status: "available"},
				{InstanceName: "db-old", Status: "deleting"},
			},
			wantMissingCnt: domain.RemoveAfterMissingCount(nil),
		},
		{
			name:           "reader absent from fresh metadata",
			metadata:       []domain.RDSMetadataObservation{{InstanceName: "db-1", Status: "available"}},
			wantMissingCnt: domain.RemoveAfterMissingCount(nil),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resource := sampleResource()
			resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
				{InstanceName: "db-1", Role: v1alpha1.RoleWriter},
				{InstanceName: "db-old", Role: v1alpha1.RoleReader},
			}
			discovery := domain.DiscoveryResult{
				Trusted: true,
				Instances: []domain.InstanceObservation{
					{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
				},
				RDSMetadataFresh: true,
				RDSMetadata:      tc.metadata,
			}

			missing := control.MissingInstancesFor(resource, discovery, true, now)
			if len(missing) != 1 || missing[0].InstanceName != "db-old" || missing[0].MissingCount != tc.wantMissingCnt {
				t.Fatalf("fresh metadata should bypass reader missing debounce: %#v", missing)
			}
		})
	}
}

func TestMissingInstancesForPreservesReaderReplacementToken(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-old", Role: v1alpha1.RoleReader, DbiResourceId: "dbi-old",
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-old", Role: v1alpha1.RoleReader, DbiResourceId: "dbi-old", ReplacementToken: "missing-previous",
	}}

	missing := control.MissingInstancesFor(resource, domain.DiscoveryResult{Trusted: true}, true, now)
	if len(missing) != 1 || missing[0].ReplacementToken != "missing-previous" {
		t.Fatalf("missing reader must retain its rollout token: %#v", missing)
	}
}

func TestMissingInstancesForActiveFreshRDSDeletingReader(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-1", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-old", Role: v1alpha1.RoleReader, Endpoint: "old.previous", Port: 15432},
	}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader, AvailabilityZone: "ap-northeast-2a", DbiResourceId: "dbi-old"},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-1", Status: "available"},
			{InstanceName: "db-old", Status: "deleting"},
		},
	}

	missing := control.MissingInstancesFor(resource, discovery, true, now)
	if len(missing) != 1 ||
		missing[0].InstanceName != "db-old" ||
		missing[0].MissingCount != domain.RemoveAfterMissingCount(nil) ||
		missing[0].Reason != v1alpha1.MissingInstanceReasonRDSDeleting {
		t.Fatalf("active deleting reader should enter traffic-detached lifecycle: %#v", missing)
	}
	if missing[0].Endpoint != "db-old.example" || missing[0].Port != 5432 || missing[0].Role != v1alpha1.RoleReader {
		t.Fatalf("active deleting reader should use current topology metadata: %#v", missing[0])
	}
}

func TestMissingInstancesRetainsActiveRDSDeletingReaderUntilFreshAvailable(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	past := metav1.NewTime(now.Add(-time.Minute))
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleReader,
		MissingCount:     domain.RemoveAfterMissingCount(nil),
		Reason:           v1alpha1.MissingInstanceReasonRDSDeleting,
		FirstMissingTime: &past,
		LastMissingTime:  &past,
	}}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader},
		},
		RDSMetadataFresh: false,
	}

	missing := control.MissingInstancesFor(resource, discovery, true, now)
	if len(missing) != 1 ||
		missing[0].InstanceName != "db-old" ||
		missing[0].Reason != v1alpha1.MissingInstanceReasonRDSDeleting ||
		missing[0].MissingCount < domain.RemoveAfterMissingCount(nil) {
		t.Fatalf("active rds-deleting reader should stay detached without fresh metadata: %#v", missing)
	}

	discovery.RDSMetadataFresh = true
	discovery.RDSMetadata = []domain.RDSMetadataObservation{{InstanceName: "db-old", Status: "available"}}
	missing = control.MissingInstancesFor(resource, discovery, true, now)
	if len(missing) != 0 {
		t.Fatalf("fresh available metadata should clear rds-deleting lifecycle: %#v", missing)
	}
}

func TestReconcileKeepsActiveRDSDeletingReaderOutOfMembershipWithoutFreshMetadata(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-reader"}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName: "db-reader",
		Role:         v1alpha1.RoleReader,
		MissingCount: domain.RemoveAfterMissingCount(nil),
		Reason:       v1alpha1.MissingInstanceReasonRDSDeleting,
	}}
	writerPod := readyManagedPod(resource, "pod-db-writer", "db-writer")
	writerPod.Labels[render.LabelWriter] = "true"
	writerPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	readerPod := readyManagedPod(resource, "pod-db-reader", "db-reader")
	readerPod.Labels[render.LabelReader] = "true"
	readerPod.Labels[render.LabelTraffic] = render.TrafficNoneValue
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, writerPod, readerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-writer", Endpoint: "db-writer.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-reader", Endpoint: "db-reader.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
			"db-reader": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Reader) != 0 {
		t.Fatalf("rds-deleting reader should not be reintroduced into reader membership: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if len(updated.Status.MissingInstances) != 1 ||
		updated.Status.MissingInstances[0].InstanceName != "db-reader" ||
		updated.Status.MissingInstances[0].Reason != v1alpha1.MissingInstanceReasonRDSDeleting {
		t.Fatalf("rds-deleting lifecycle should persist: %#v", updated.Status.MissingInstances)
	}
	updatedReaderPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: readerPod.Name, Namespace: readerPod.Namespace}, updatedReaderPod); err != nil {
		t.Fatalf("get reader pod failed: %v", err)
	}
	if updatedReaderPod.Labels[render.LabelReader] != "" || updatedReaderPod.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("reader pod should stay traffic-detached: %#v", updatedReaderPod.Labels)
	}
}

func TestMissingInstancesForStaleRDSMetadataDoesNotBypassReaderDebounce(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-1", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-old", Role: v1alpha1.RoleReader},
	}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
		},
		RDSMetadataFresh: false,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-1", Status: "available"},
			{InstanceName: "db-old", Status: "deleting"},
		},
	}

	missing := control.MissingInstancesFor(resource, discovery, true, now)
	if len(missing) != 1 || missing[0].InstanceName != "db-old" || missing[0].MissingCount != 1 {
		t.Fatalf("stale metadata must not bypass missing debounce: %#v", missing)
	}
}

func TestMissingInstancesForFreshRDSMetadataDoesNotBypassWriterDebounce(t *testing.T) {
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := sampleResource()
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old-writer", Role: v1alpha1.RoleWriter},
		{InstanceName: "db-1", Role: v1alpha1.RoleReader},
	}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleReader},
		},
		RDSMetadataFresh: true,
		RDSMetadata:      []domain.RDSMetadataObservation{{InstanceName: "db-1", Status: "available"}},
	}

	missing := control.MissingInstancesFor(resource, discovery, true, now)
	if len(missing) != 1 || missing[0].InstanceName != "db-old-writer" || missing[0].MissingCount != 1 {
		t.Fatalf("fresh metadata must not bypass writer missing debounce: %#v", missing)
	}
}

func TestReconcileDeletesRemovedInstanceAfterRetention(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	past := metav1.NewTime(time.Now().Add(-2 * time.Hour))
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		MissingCount:     3,
		FirstMissingTime: &past,
		LastMissingTime:  &past,
	}}
	oldObjects := staleInstanceObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource}, oldObjects...)...).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	assertNotFound[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-old")
	assertNotFound[*appsv1.Deployment](t, ctx, client, "sample-reader-db-old")
	assertNotFound[*corev1.Service](t, ctx, client, "sample-reader-db-old")
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.MissingInstances) != 0 {
		t.Fatalf("deleted missing instance should be dropped from status: %#v", updated.Status.MissingInstances)
	}
}

func TestReconcileExcludesDisabledInstanceOverride(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	disabled := false
	resource.Spec.PgBouncer.Reader.InstanceOverrides = []v1alpha1.InstanceOverrideSpec{{Name: "db-2", Enabled: &disabled}}
	oldObjects := staleInstanceObjects(resource, "db-2")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource}, oldObjects...)...).
		Build()
	monitor := &recordingMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true, ReadyReplicas: 1, PodsReady: true}}}
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-2", Endpoint: "db-2.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: monitor,
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	if len(monitor.instances) != 1 || monitor.instances[0].Name != "db-1" {
		t.Fatalf("monitor should only receive enabled instances: %#v", monitor.instances)
	}
	assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	assertNotFound[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-2")
	assertNotFound[*appsv1.Deployment](t, ctx, client, "sample-reader-db-2")
	assertNotFound[*corev1.Service](t, ctx, client, "sample-reader-db-2")

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Reader) != 0 {
		t.Fatalf("reader membership should stay empty when all discovered readers are disabled: %#v", updated.Status.LastAppliedMembership.Reader)
	}
	if !hasCondition(updated.Status.Conditions, "ReaderFallbackSuppressed", metav1.ConditionTrue) ||
		conditionReason(updated.Status.Conditions, "ReaderFallbackSuppressed") != "AllDiscoveredReadersDisabledByOverride" {
		t.Fatalf("ReaderFallbackSuppressed condition mismatch: %#v", updated.Status.Conditions)
	}
	foundDisabled := false
	for _, instance := range updated.Status.Instances {
		if instance.InstanceName == "db-2" {
			foundDisabled = true
			if !instance.Disabled || instance.Healthy || instance.DesiredReplicas != 0 || instance.Reason != "disabled by spec.pgbouncer.instanceOverrides" {
				t.Fatalf("disabled instance status mismatch: %#v", instance)
			}
		}
	}
	if !foundDisabled {
		t.Fatalf("disabled instance should remain visible in status: %#v", updated.Status.Instances)
	}
}

func TestReconcileDeletesRemovedInstanceAfterRetentionWithCachedDiscovery(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	now := metav1.Now()
	past := metav1.NewTime(time.Now().Add(-2 * time.Hour))
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter,
	}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter, Healthy: true, ReadyReplicas: 2,
	}}
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		MissingCount:     3,
		FirstMissingTime: &past,
		LastMissingTime:  &past,
	}}
	oldObjects := staleInstanceObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource}, oldObjects...)...).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		APIReader:      client,
		Scheme:         scheme,
		Discovery:      fakeDiscovery{},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	assertNotFound[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-old")
	assertNotFound[*appsv1.Deployment](t, ctx, client, "sample-reader-db-old")
	assertNotFound[*corev1.Service](t, ctx, client, "sample-reader-db-old")
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.MissingInstances) != 0 {
		t.Fatalf("deleted missing instance should be dropped from status: %#v", updated.Status.MissingInstances)
	}
}

func TestReconcileFastPathSwitchesWriterOnFailoverBeforeMonitorRecovery(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	now := metav1.Now()
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastAppliedTime = &now
	resource.Status.LastDiscoveryTime = &metav1.Time{Time: now.Add(-time.Hour)}
	resource.Status.LastMonitorTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2a"},
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2c"},
	}
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{
		{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleWriter, Healthy: true, ReadyReplicas: 1},
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: false, ReadyReplicas: 1, Reason: "previous monitor failure"},
	}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	newWriterPod := readyManagedPod(resource, "pod-db-new", "db-new")
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, newWriterPod).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader, AvailabilityZone: "ap-northeast-2a"},
			{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2c"},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-old": {Healthy: true, ReadyReplicas: 1, Reason: "healthy"},
			"db-new": {Healthy: false, ReadyReplicas: 1, Reason: "role mismatch: discovery=writer monitor=reader"},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-new" {
		t.Fatalf("writer fast path should switch membership to new writer: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: newWriterPod.Name, Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelWriter] != "true" {
		t.Fatalf("new writer pod should receive writer label: %#v", updatedPod.Labels)
	}
	if !hasCondition(updated.Status.Conditions, "RoleMismatch", metav1.ConditionTrue) {
		t.Fatalf("role mismatch should still be visible: %#v", updated.Status.Conditions)
	}
}

func TestReconcileUsesAPIReaderFreshStatusForScheduledPlan(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.Now()
	stale := sampleResource()
	stale.Status.ObservedGeneration = stale.Generation
	stale.Status.LastAppliedTime = &now
	stale.Status.LastDiscoveryTime = &now
	stale.Status.LastMonitorTime = &now
	stale.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-0", Endpoint: "db-0.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2a"},
		{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2c"},
		{InstanceName: "db-test", Endpoint: "db-test.example", Port: 5432, Role: v1alpha1.RoleReader, AvailabilityZone: "ap-northeast-2a"},
		{InstanceName: "db-2", Endpoint: "db-2.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2c"},
	}
	stale.Status.TopologyHash = domain.HashObject(stale.Status.LastKnownTopology.Instances)
	stale.Status.LastAppliedMembership.Writer = []string{"db-2"}
	stale.Status.LastAppliedMembership.Reader = []string{"db-test"}
	stale.Status.Instances = []v1alpha1.InstanceStatus{
		{InstanceName: "db-0", Endpoint: "db-0.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: false, ReadyReplicas: 2, Reason: "stale monitor failure"},
		{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: false, ReadyReplicas: 2, Reason: "stale monitor failure"},
		{InstanceName: "db-test", Endpoint: "db-test.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
		{InstanceName: "db-2", Endpoint: "db-2.example", Port: 5432, Role: v1alpha1.RoleWriter, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
	}
	stale.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}

	fresh := stale.DeepCopy()
	fresh.Status.Instances = []v1alpha1.InstanceStatus{
		{InstanceName: "db-0", Endpoint: "db-0.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
		{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
		{InstanceName: "db-test", Endpoint: "db-test.example", Port: 5432, Role: v1alpha1.RoleReader, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
		{InstanceName: "db-2", Endpoint: "db-2.example", Port: 5432, Role: v1alpha1.RoleWriter, Healthy: true, ReadyReplicas: 2, Reason: "healthy"},
	}

	pods := []client.Object{
		readyManagedPod(stale, "pod-db-0", "db-0"),
		readyManagedPod(stale, "pod-db-1", "db-1"),
		readyManagedPod(stale, "pod-db-test", "db-test"),
		readyManagedPod(stale, "pod-db-2", "db-2"),
	}
	pods[2].GetLabels()[render.LabelReader] = "true"
	pods[3].GetLabels()[render.LabelWriter] = "true"
	pgbaGets := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{fresh}, pods...)...).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.PgBouncerAurora); ok && key.Name == stale.Name && key.Namespace == stale.Namespace {
					pgbaGets++
					if pgbaGets == 1 {
						*objectAsPgBouncerAurora(t, obj) = *stale.DeepCopy()
						return nil
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		APIReader:      client,
		Scheme:         scheme,
		Discovery:      fakeDiscovery{},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: stale.Name, Namespace: stale.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	for _, podName := range []string{"pod-db-0", "pod-db-1", "pod-db-test"} {
		pod := &corev1.Pod{}
		if err := client.Get(ctx, types.NamespacedName{Name: podName, Namespace: stale.Namespace}, pod); err != nil {
			t.Fatalf("get %s failed: %v", podName, err)
		}
		if pod.Labels[render.LabelReader] != "true" {
			t.Fatalf("%s should keep/receive reader membership from fresh status: %#v", podName, pod.Labels)
		}
	}
}

func TestReconcileDropsExpiredMissingWriterMembership(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	past := metav1.NewTime(time.Now().Add(-2 * time.Hour))
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		MissingCount:     3,
		FirstMissingTime: &past,
		LastMissingTime:  &past,
	}}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old-pod", Namespace: resource.Namespace, Labels: map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   "sample",
		render.LabelInstance:  "db-old",
		render.LabelWriter:    "true",
	}}}
	oldObjects := staleInstanceObjects(resource, "db-old")
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(append([]client.Object{resource, oldPod}, oldObjects...)...).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-new": {Healthy: false, Reason: "pod not ready"}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-new" {
		t.Fatalf("expired missing writer should be replaced by discovered writer: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "old-pod", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatal(err)
	}
	if updatedPod.Labels[render.LabelWriter] != "" {
		t.Fatalf("expired missing writer label should be removed: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("expired missing writer should be detached from traffic: %#v", updatedPod.Labels)
	}
}

func TestReconcileKeepsObservedUnhealthyWriterMembershipAfterFailureThreshold(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Monitor.FailureThreshold = 1
	resource.Status.LastAppliedMembership.Writer = []string{"db-1"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-1",
		Endpoint:     "db-1.example",
		Port:         5432,
		Role:         v1alpha1.RoleWriter,
		Healthy:      true,
	}}
	oldPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old-pod", Namespace: resource.Namespace, Labels: map[string]string{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   "sample",
		render.LabelInstance:  "db-1",
		render.LabelWriter:    "true",
	}}}
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, oldPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: false, Reason: "pod not ready"}}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.LastAppliedMembership.Writer) != 1 || updated.Status.LastAppliedMembership.Writer[0] != "db-1" {
		t.Fatalf("observed unhealthy writer should stay in writer membership: %#v", updated.Status.LastAppliedMembership.Writer)
	}
	if updated.Status.ServiceSummary.Writer.Members != 1 {
		t.Fatalf("writer service summary members should stay one: %#v", updated.Status.ServiceSummary.Writer)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "old-pod", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatal(err)
	}
	if updatedPod.Labels[render.LabelWriter] != "true" {
		t.Fatalf("observed unhealthy writer label should stay: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("observed unhealthy writer should remain traffic eligible: %#v", updatedPod.Labels)
	}
}

func TestReconcileAppliesRoleTemplateLabelsOnWriterChange(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new"}
	oldDeployment := render.InstanceDeployment(render.InstanceRenderInput{
		Owner:    resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-old", Role: domain.RoleWriter}, Replicas: 1},
	})
	newDeployment := render.InstanceDeployment(render.InstanceRenderInput{
		Owner:    resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-new", Role: domain.RoleReader}, Replicas: 1},
	})
	oldPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldPod.Labels[render.LabelWriter] = "true"
	oldPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	oldPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	newPod := readyManagedPod(resource, "pod-db-new", "db-new")
	newPod.Labels[render.LabelReader] = "true"
	newPod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	newPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	checkedOldDeploymentUpdate := false
	checkedNewDeploymentUpdate := false
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, oldDeployment, newDeployment, oldPod, newPod).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				deployment, ok := obj.(*appsv1.Deployment)
				if ok && deployment.Name == "sample-reader-db-old" {
					current := &corev1.Pod{}
					if err := c.Get(ctx, types.NamespacedName{Name: oldPod.Name, Namespace: oldPod.Namespace}, current); err != nil {
						return err
					}
					if current.Labels[render.LabelWriter] != "" || current.Labels[render.LabelReader] != "true" || current.Labels[render.LabelTraffic] != render.TrafficFalseValue {
						t.Fatalf("old writer pod must switch to reader membership with traffic=false before deployment rollout: %#v", current.Labels)
					}
					checkedOldDeploymentUpdate = true
				}
				if ok && deployment.Name == "sample-reader-db-new" {
					current := &corev1.Pod{}
					if err := c.Get(ctx, types.NamespacedName{Name: newPod.Name, Namespace: newPod.Namespace}, current); err != nil {
						return err
					}
					if current.Labels[render.LabelWriter] != "true" || current.Labels[render.LabelReader] != "" || current.Labels[render.LabelTraffic] != render.TrafficTrueValue {
						t.Fatalf("new writer pod must switch to writer traffic before deployment rollout: %#v", current.Labels)
					}
					checkedNewDeploymentUpdate = true
				}
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true},
			"db-old": {Healthy: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if !checkedOldDeploymentUpdate || !checkedNewDeploymentUpdate {
		t.Fatalf("deployment update order was not observed: old=%v new=%v", checkedOldDeploymentUpdate, checkedNewDeploymentUpdate)
	}

	updatedOldDeployment := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-old")
	if updatedOldDeployment.Spec.Template.Labels[render.LabelReader] != "true" || updatedOldDeployment.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("old writer deployment should roll by reader template labels: %#v", updatedOldDeployment.Spec.Template.Labels)
	}
	if _, ok := updatedOldDeployment.Spec.Template.Labels[render.LabelWriter]; ok {
		t.Fatalf("old writer deployment template must not retain writer label: %#v", updatedOldDeployment.Spec.Template.Labels)
	}
	updatedNewDeployment := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-new")
	if updatedNewDeployment.Spec.Template.Labels[render.LabelWriter] != "true" || updatedNewDeployment.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleWriter) {
		t.Fatalf("new writer deployment should roll by writer template labels: %#v", updatedNewDeployment.Spec.Template.Labels)
	}
	updatedResource := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updatedResource); err != nil {
		t.Fatalf("get resource failed: %v", err)
	}
	window := updatedResource.Status.FailoverWindow
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("failover window should open on writer change: %#v", window)
	}
}

func TestFailoverWindowStatusOpensFromFreshRDSMetadataWriterHint(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	discovery := domain.DiscoveryResult{
		Trusted: false,
		Instances: []domain.InstanceObservation{
			{Name: "db-old"},
			{Name: "db-new"},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-old", IsClusterWriter: false, ClusterWriterKnown: true},
			{InstanceName: "db-new", IsClusterWriter: true, ClusterWriterKnown: true},
		},
	}

	window := control.FailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, discovery, control.Output{}, now)
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("fresh RDS writer hint should open failover window: %#v", window)
	}
}

func TestFailoverWindowStatusIgnoresStaleRDSWriterWhenTrustedSQLMatchesApplied(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-new", Role: domain.RoleWriter},
			{Name: "db-old", Role: domain.RoleReader},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-new", IsClusterWriter: false, ClusterWriterKnown: true},
			{InstanceName: "db-old", IsClusterWriter: true, ClusterWriterKnown: true},
		},
	}

	window := control.FailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, discovery, control.Output{}, now)
	if window.ExpiresAt != nil {
		t.Fatalf("trusted SQL writer should dominate stale RDS metadata writer: %#v", window)
	}
}

func TestFailoverWindowStatusKeepsActiveWindowAgainstStaleReverseWriter(t *testing.T) {
	now := metav1.Now()
	expiresAt := metav1.NewTime(now.Add(control.DefaultFailoverWindow))
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	current := v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &now,
		ExpiresAt: &expiresAt,
	}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-old", Role: domain.RoleWriter},
			{Name: "db-new", Role: domain.RoleReader},
		},
	}

	window := control.FailoverWindowStatus(current, resource, discovery, control.Output{}, now)
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" {
		t.Fatalf("active failover window must not reverse from stale discovery: %#v", window)
	}
}

func TestFailoverWindowStatusOpensFromRepeatedWriterRoleMismatch(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Spec.Monitor.FailureThreshold = 3
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "db-old", Role: domain.RoleWriter},
			{Name: "db-new", Role: domain.RoleReader},
		},
	}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-old", Role: domain.RoleWriter},
		RawHealthy:          false,
		Healthy:             false,
		ConsecutiveFailures: 3,
		Reason:              "role mismatch: discovery=writer monitor=reader",
	}}}

	window := control.FailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, discovery, plan, now)
	if window.OldWriter != "db-old" || window.NewWriter != "" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("repeated writer role mismatch should open suspicion window without changing writer: %#v", window)
	}
}

func TestReconcileClearsWriterReaderFallbackWithoutDeploymentRollout(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter},
			Healthy:             true,
			ReadyReplicas:       2,
			Replicas:            2,
			PodsReady:           true,
		}, {
			InstanceObservation: domain.InstanceObservation{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader},
			Healthy:             true,
			ReadyReplicas:       2,
			Replicas:            2,
			PodsReady:           true,
		}},
		Membership: domain.ServiceMembership{
			Writer: []string{"db-new"},
			Reader: []string{"db-old"},
		},
	}
	newDeployment := render.InstanceDeployment(render.InstanceRenderInput{
		Owner:    resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter}, Healthy: true, ReadyReplicas: 2, Replicas: 2, PodsReady: true},
		Traffic:  render.TrafficTrueValue,
	})
	// A reader's Deployment template is born closed (traffic=false); the monitor
	// opens the live Pod, not the template. See templateTrafficSet.
	oldDeployment := render.InstanceDeployment(render.InstanceRenderInput{
		Owner:    resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleReader}, Healthy: true, ReadyReplicas: 2, Replicas: 2, PodsReady: true},
		Traffic:  render.TrafficFalseValue,
	})

	clientForComparison := fake.NewClientBuilder().WithScheme(scheme).Build()
	reconcilerForComparison := &PgBouncerAuroraReconciler{Client: clientForComparison, Scheme: scheme}
	needsUpdate, _, err := reconcilerForComparison.deploymentTemplateNeedsUpdate(ctx, resource, plan, control.AgentUpgradePlan{}, &appsv1.DeploymentList{Items: []appsv1.Deployment{*newDeployment, *oldDeployment}})
	if err != nil {
		t.Fatalf("deployment template comparison failed: %v", err)
	}
	if needsUpdate {
		t.Fatalf("clearing writer reader fallback must not require deployment template rollout")
	}

	newWriterPod := readyManagedPod(resource, "pod-db-new", "db-new")
	newWriterPod.Labels[render.LabelWriter] = "true"
	newWriterPod.Labels[render.LabelReader] = "true"
	newWriterPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	newWriterPod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelReader] = "true"
	oldReaderPod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	oldReaderPod.Labels[render.LabelTraffic] = render.TrafficTrueValue

	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, newWriterPod, oldReaderPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	if err := reconciler.patchPodMembership(ctx, resource, plan, nil); err != nil {
		t.Fatalf("patch pod membership failed: %v", err)
	}
	updatedWriterPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-new", Namespace: resource.Namespace}, updatedWriterPod); err != nil {
		t.Fatalf("get updated writer pod failed: %v", err)
	}
	if updatedWriterPod.Labels[render.LabelReader] != "" {
		t.Fatalf("writer fallback reader label should be removed by live pod patch: %#v", updatedWriterPod.Labels)
	}
}

func TestReconcilePatchesMissingPreviousWriterTemplateRole(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-old",
		Role:         v1alpha1.RoleWriter,
	}}
	oldDeployment := render.InstanceDeployment(render.InstanceRenderInput{
		Owner:    resource,
		Instance: domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-old", Role: domain.RoleWriter}, Replicas: 1},
	})
	oldPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldPod.Labels[render.LabelWriter] = "true"
	oldPod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, oldDeployment, oldPod).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-new": {Healthy: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	updatedOld := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-old")
	if updatedOld.Spec.Template.Labels[render.LabelReader] != "true" || updatedOld.Spec.Template.Labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("missing previous writer template should be flipped to reader: %#v", updatedOld.Spec.Template.Labels)
	}
	if updatedOld.Spec.Template.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("missing previous writer template should stay out of traffic until recovery: %#v", updatedOld.Spec.Template.Labels)
	}
	if _, ok := updatedOld.Spec.Template.Labels[render.LabelWriter]; ok {
		t.Fatalf("missing previous writer template must not retain writer label: %#v", updatedOld.Spec.Template.Labels)
	}
	updatedResource := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updatedResource); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	reader := append([]string(nil), updatedResource.Status.LastAppliedMembership.Reader...)
	sort.Strings(reader)
	if len(reader) != 1 || reader[0] != "db-old" {
		t.Fatalf("missing previous writer should be protected as reader during transition: %#v", updatedResource.Status.LastAppliedMembership.Reader)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get old writer pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelWriter] != "" || updatedPod.Labels[render.LabelReader] != "true" {
		t.Fatalf("missing previous writer pod should switch traffic membership to reader: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("missing previous writer pod should stay out of traffic until recovery: %#v", updatedPod.Labels)
	}
}

func TestReconcileCreatesNewReaderDeploymentWithTrafficFalseUntilHealthy(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "db-writer",
		Endpoint:      "db-writer.example",
		Port:          5432,
		Role:          v1alpha1.RoleWriter,
		Healthy:       true,
		ReadyReplicas: 1,
	}}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: scheme,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "db-writer", Endpoint: "db-writer.example", Port: 5432, Role: domain.RoleWriter},
			{Name: "db-reader", Endpoint: "db-reader.example", Port: 5432, Role: domain.RoleReader},
		}}},
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{
			"db-writer": {Healthy: true, ReadyReplicas: 1, PodsReady: true},
		}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	readerDeployment := assertExists[*appsv1.Deployment](t, ctx, client, "sample-reader-db-reader")
	labels := readerDeployment.Spec.Template.Labels
	if labels[render.LabelReader] != "true" || labels[render.LabelRole] != string(v1alpha1.RoleReader) {
		t.Fatalf("new reader deployment should declare reader membership: %#v", labels)
	}
	if labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("new reader deployment should stay out of traffic until healthy: %#v", labels)
	}
}

func TestApplyObjectSkipsNoopUpdate(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	existing := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-reader-db-1", Namespace: "default", Labels: map[string]string{"a": "b"}},
		Data:       map[string]string{"pgbouncer.ini": "same"},
	}
	updateCount := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updateCount++
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}

	if err := apply.Object(ctx, reconciler.Client, existing.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if updateCount != 0 {
		t.Fatalf("noop update count = %d", updateCount)
	}

	changed := existing.DeepCopy()
	changed.Data["pgbouncer.ini"] = "changed"
	if err := apply.Object(ctx, reconciler.Client, changed); err != nil {
		t.Fatal(err)
	}
	if updateCount != 1 {
		t.Fatalf("changed update count = %d", updateCount)
	}
}

func TestApplyObjectRetriesConflict(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	existing := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-reader-db-1", Namespace: "default", Labels: map[string]string{"a": "b"}},
		Data:       map[string]string{"pgbouncer.ini": "old"},
	}
	updateCount := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updateCount++
				if updateCount == 1 {
					return apierrors.NewConflict(
						schema.GroupResource{Group: "", Resource: "configmaps"},
						obj.GetName(),
						errors.New("update conflict"),
					)
				}
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	desired := existing.DeepCopy()
	desired.Data["pgbouncer.ini"] = "new"

	if err := apply.Object(ctx, reconciler.Client, desired); err != nil {
		t.Fatalf("applyObject failed: %v", err)
	}
	if updateCount != 2 {
		t.Fatalf("update count = %d", updateCount)
	}
	updated := assertExists[*corev1.ConfigMap](t, ctx, client, "sample-reader-db-1")
	if updated.Data["pgbouncer.ini"] != "new" {
		t.Fatalf("configmap data mismatch: %#v", updated.Data)
	}
}

func TestApplyObjectRetriesCreateAlreadyExists(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	existing := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-reader-db-1", Namespace: "default"},
		Data:       map[string]string{"pgbouncer.ini": "old"},
	}
	firstGet := true
	createCount := 0
	updateCount := 0
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(existing).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == existing.Name && firstGet {
					firstGet = false
					return apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, key.Name)
				}
				return c.Get(ctx, key, obj, opts...)
			},
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok {
					createCount++
					return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, obj.GetName())
				}
				return c.Create(ctx, obj, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				updateCount++
				return c.Update(ctx, obj, opts...)
			},
		}).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	desired := existing.DeepCopy()
	desired.Data["pgbouncer.ini"] = "new"

	if err := apply.Object(ctx, reconciler.Client, desired); err != nil {
		t.Fatalf("applyObject failed: %v", err)
	}
	if createCount != 1 || updateCount != 1 {
		t.Fatalf("create/update count = %d/%d", createCount, updateCount)
	}
	actual := assertExists[*corev1.ConfigMap](t, ctx, client, existing.Name)
	if actual.Data["pgbouncer.ini"] != "new" {
		t.Fatalf("configmap data = %#v", actual.Data)
	}
}

func TestCopyDesiredPreservesServiceAllocatedFields(t *testing.T) {
	policy := corev1.IPFamilyPolicySingleStack
	loadBalancerClass := "service.k8s.aws/nlb"
	existing := &corev1.Service{Spec: corev1.ServiceSpec{
		Type:                  corev1.ServiceTypeLoadBalancer,
		ClusterIP:             "10.0.0.10",
		ClusterIPs:            []string{"10.0.0.10"},
		IPFamilies:            []corev1.IPFamily{corev1.IPv4Protocol},
		IPFamilyPolicy:        &policy,
		LoadBalancerClass:     &loadBalancerClass,
		ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
		HealthCheckNodePort:   32000,
		Ports: []corev1.ServicePort{{
			Name:     "pgbouncer",
			Port:     6432,
			Protocol: corev1.ProtocolTCP,
			NodePort: 31000,
		}},
	}}
	desired := &corev1.Service{Spec: corev1.ServiceSpec{
		Type:                  corev1.ServiceTypeLoadBalancer,
		ExternalTrafficPolicy: corev1.ServiceExternalTrafficPolicyLocal,
		Ports: []corev1.ServicePort{{
			Name:     "pgbouncer",
			Port:     6432,
			Protocol: corev1.ProtocolTCP,
		}},
	}}
	apply.CopyDesired(existing, desired)
	if existing.Spec.ClusterIP != "10.0.0.10" ||
		len(existing.Spec.ClusterIPs) != 1 ||
		len(existing.Spec.IPFamilies) != 1 ||
		existing.Spec.IPFamilyPolicy == nil ||
		existing.Spec.LoadBalancerClass == nil ||
		*existing.Spec.LoadBalancerClass != loadBalancerClass ||
		existing.Spec.HealthCheckNodePort != 32000 ||
		existing.Spec.Ports[0].NodePort != 31000 {
		t.Fatalf("allocated service fields not preserved: %#v", existing.Spec)
	}
}

func TestCopyDesiredDropsNodePortFieldsWhenServiceBecomesClusterIP(t *testing.T) {
	existing := &corev1.Service{Spec: corev1.ServiceSpec{
		Type:                corev1.ServiceTypeLoadBalancer,
		ClusterIP:           "10.0.0.10",
		HealthCheckNodePort: 32000,
		Ports: []corev1.ServicePort{{
			Name:     "pgbouncer",
			Port:     6432,
			Protocol: corev1.ProtocolTCP,
			NodePort: 31000,
		}},
	}}
	desired := &corev1.Service{Spec: corev1.ServiceSpec{
		Type: corev1.ServiceTypeClusterIP,
		Ports: []corev1.ServicePort{{
			Name:     "pgbouncer",
			Port:     6432,
			Protocol: corev1.ProtocolTCP,
		}},
	}}
	apply.CopyDesired(existing, desired)
	if existing.Spec.HealthCheckNodePort != 0 || existing.Spec.Ports[0].NodePort != 0 {
		t.Fatalf("nodeport fields should be dropped for ClusterIP: %#v", existing.Spec)
	}
}

func sampleResource() *v1alpha1.PgBouncerAurora {
	replicas := int32(2)
	return &v1alpha1.PgBouncerAurora{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "PgBouncerAurora"},
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "default"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Discovery: v1alpha1.DiscoverySpec{Port: 5432},
			Monitor:   v1alpha1.MonitorSpec{FailureThreshold: 1, RecoveryThreshold: 1},
			PgBouncer: v1alpha1.PgBouncerSpec{
				Image:                 "db/pgbouncer:1.25.2",
				PgBouncerWorkloadSpec: v1alpha1.PgBouncerWorkloadSpec{Replicas: &replicas},
				Config: v1alpha1.PgBouncerConfigSpec{
					PgBouncer: map[string]string{"listen_port": "6432", "pool_mode": "transaction"},
					Databases: map[string]map[string]string{"*": {"user": "svc"}},
				},
				AuthFileSecretRef: corev1.LocalObjectReference{Name: "pgbouncer-userlist"},
			},
			Services: v1alpha1.ServicesSpec{
				Writer: v1alpha1.ServiceRoleSpec{Name: "writer", Type: corev1.ServiceTypeClusterIP},
				Reader: v1alpha1.ReaderServiceSpec{
					ServiceRoleSpec: v1alpha1.ServiceRoleSpec{Name: "reader", Type: corev1.ServiceTypeClusterIP},
				},
				PerInstances: v1alpha1.PerInstanceServiceSpec{Type: corev1.ServiceTypeClusterIP},
			},
		},
	}
}

func staleInstanceObjects(resource *v1alpha1.PgBouncerAurora, instanceName string) []client.Object {
	name := render.InstanceResourceName(resource.Name, instanceName)
	return []client.Object{
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: resource.Namespace}},
	}
}

func readyManagedPod(resource *v1alpha1.PgBouncerAurora, podName string, instanceName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: resource.Namespace,
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(resource.Name),
				render.LabelInstance:  instanceName,
			},
			Annotations: map[string]string{render.AnnotationClusterName: resource.Name},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}}},
	}
}

func readyReaderRolloutObjects(resource *v1alpha1.PgBouncerAurora, instanceName string) (*appsv1.Deployment, *appsv1.ReplicaSet) {
	desired := domain.DesiredReplicas(resource.Spec.PgBouncer, instanceName)
	deploymentName := render.InstanceResourceName(resource.Name, instanceName)
	deploymentUID := types.UID("deployment-" + instanceName)
	replicaSetUID := types.UID("replicaset-" + instanceName)
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      deploymentName,
			Namespace: resource.Namespace,
			UID:       deploymentUID,
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(resource.Name),
			},
			Annotations: map[string]string{render.AnnotationDeploymentRevision: "1"},
		},
		Spec: appsv1.DeploymentSpec{Replicas: &desired},
		Status: appsv1.DeploymentStatus{
			ObservedGeneration: 1,
			UpdatedReplicas:    desired,
		},
	}
	replicaSet := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      deploymentName + "-rs",
			Namespace: resource.Namespace,
			UID:       replicaSetUID,
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(resource.Name),
			},
			Annotations: map[string]string{render.AnnotationDeploymentRevision: "1"},
			OwnerReferences: []metav1.OwnerReference{{
				Kind: "Deployment",
				Name: deploymentName,
				UID:  deploymentUID,
			}},
		},
		Status: appsv1.ReplicaSetStatus{ObservedGeneration: 1, ReadyReplicas: desired},
	}
	return deployment, replicaSet
}

func testScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	scheme := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func assertExists[T client.Object](t *testing.T, ctx context.Context, c client.Client, name string) T {
	t.Helper()
	var object T
	switch any(object).(type) {
	case *corev1.ConfigMap:
		object = any(&corev1.ConfigMap{}).(T)
	case *corev1.Service:
		object = any(&corev1.Service{}).(T)
	case *appsv1.Deployment:
		object = any(&appsv1.Deployment{}).(T)
	default:
		t.Fatalf("unsupported type")
	}
	if err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, object); err != nil {
		t.Fatalf("expected %s to exist: %v", name, err)
	}
	return object
}

func assertNotFound[T client.Object](t *testing.T, ctx context.Context, c client.Client, name string) {
	t.Helper()
	var object T
	switch any(object).(type) {
	case *corev1.ConfigMap:
		object = any(&corev1.ConfigMap{}).(T)
	case *corev1.Service:
		object = any(&corev1.Service{}).(T)
	case *appsv1.Deployment:
		object = any(&appsv1.Deployment{}).(T)
	default:
		t.Fatalf("unsupported type")
	}
	err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, object)
	if err == nil {
		t.Fatalf("expected %s to be deleted", name)
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected not found for %s, got %v", name, err)
	}
}

func objectAsPgBouncerAurora(t *testing.T, object client.Object) *v1alpha1.PgBouncerAurora {
	t.Helper()
	typed, ok := object.(*v1alpha1.PgBouncerAurora)
	if !ok {
		t.Fatalf("expected PgBouncerAurora, got %T", object)
	}
	return typed
}

func hasCondition(conditions []metav1.Condition, conditionType string, status metav1.ConditionStatus) bool {
	for _, condition := range conditions {
		if condition.Type == conditionType && condition.Status == status {
			return true
		}
	}
	return false
}

func TestConditionsReportReaderFallbackSuppressed(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{
			{
				InstanceObservation: domain.InstanceObservation{Name: "db-1", Role: v1alpha1.RoleWriter},
				Healthy:             true,
				ReadyReplicas:       1,
			},
			{
				InstanceObservation: domain.InstanceObservation{Name: "db-2", Role: v1alpha1.RoleReader},
				Disabled:            true,
			},
		},
		Membership: domain.ServiceMembership{
			Writer: []string{"db-1"},
		},
		ReaderFallbackSuppressed:       true,
		ReaderFallbackSuppressedReason: "AllDiscoveredReadersDisabledByOverride",
	}

	conditions := conditionsFor(sampleResource(), nil, domain.DiscoveryResult{Trusted: true}, plan, "", metav1.Now(), writerReadiness{})
	if conditionReason(conditions, "ReaderFallback") != "SuppressedByDisabledReaders" {
		t.Fatalf("ReaderFallback reason mismatch: %#v", conditions)
	}
	if !hasCondition(conditions, "ReaderFallbackSuppressed", metav1.ConditionTrue) ||
		conditionReason(conditions, "ReaderFallbackSuppressed") != "AllDiscoveredReadersDisabledByOverride" {
		t.Fatalf("ReaderFallbackSuppressed condition mismatch: %#v", conditions)
	}
	if !hasCondition(conditions, "ReaderReady", metav1.ConditionFalse) ||
		conditionReason(conditions, "ReaderReady") != "ReaderMembersDisabledByOverride" {
		t.Fatalf("ReaderReady condition mismatch: %#v", conditions)
	}
}

func TestWriterReadyFromWriterReadiness(t *testing.T) {
	plan := control.Output{}
	ready := conditionsFor(sampleResource(), nil, domain.DiscoveryResult{Trusted: true}, plan, "", metav1.Now(), writerReadiness{Enabled: true, ReadyReplicas: 2})
	if !hasCondition(ready, "WriterReady", metav1.ConditionTrue) || conditionReason(ready, "WriterReady") != "WriterReady" {
		t.Fatalf("a ready writer must make WriterReady=True: %#v", ready)
	}
	notReady := conditionsFor(sampleResource(), nil, domain.DiscoveryResult{Trusted: true}, plan, "", metav1.Now(), writerReadiness{Enabled: true, ReadyReplicas: 0})
	if !hasCondition(notReady, "WriterReady", metav1.ConditionFalse) || conditionReason(notReady, "WriterReady") != "WriterPodsNotReady" {
		t.Fatalf("a writer with 0 ready replicas must make WriterReady=False/WriterPodsNotReady: %#v", notReady)
	}
}

func TestConditionsClearFrozenMessageWhenNotFrozen(t *testing.T) {
	plan := control.Output{
		Reasons: []string{"reader fallback carried: cached health"},
	}

	conditions := conditionsFor(sampleResource(), nil, domain.DiscoveryResult{Trusted: true}, plan, "", metav1.Now(), writerReadiness{})
	if !hasCondition(conditions, "Frozen", metav1.ConditionFalse) ||
		conditionReason(conditions, "Frozen") != "NotFrozen" ||
		conditionMessage(conditions, "Frozen") != "" {
		t.Fatalf("Frozen false condition should not carry plan reasons: %#v", conditions)
	}
}

func conditionReason(conditions []metav1.Condition, conditionType string) string {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Reason
		}
	}
	return ""
}

func conditionMessage(conditions []metav1.Condition, conditionType string) string {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Message
		}
	}
	return ""
}

func TestScheduledReconcileSetsSafetyRequeue(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	resource := detachTestResource(now)
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:         client,
		Scheme:         scheme,
		Discovery:      &countingDiscovery{result: domain.DiscoveryResult{Trusted: true}},
		Monitor:        &countingMonitor{health: map[string]domain.HealthStatus{}},
		ScheduleEvents: make(chan event.GenericEvent),
	}

	result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	want := scheduledModeSafetyRequeue(resource)
	if result.RequeueAfter != want {
		t.Fatalf("scheduled reconcile should set safety requeue %s, got %s", want, result.RequeueAfter)
	}
	if result.RequeueAfter <= 0 {
		t.Fatalf("safety requeue must be positive: %s", result.RequeueAfter)
	}
}

func TestEnsureClaimOwnerMidApplyGatesByElapsedTime(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	other := "db/other"
	now := metav1.Now()
	nowMicro := metav1.NewMicroTime(now.Time)
	duration := int32(60)
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: claimLeaseName(resource.Name), Namespace: resource.Namespace},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &other,
			LeaseDurationSeconds: &duration,
			RenewTime:            &nowMicro,
		},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, lease).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Ownership: &OwnershipManager{Client: client, OperatorID: "db/central", LeaseDuration: time.Minute},
	}

	// Fast apply: less than TTL/4 elapsed, must pass without a lease read.
	if err := reconciler.ensureClaimOwnerMidApply(ctx, resource, time.Now(), logr.Discard()); err != nil {
		t.Fatalf("fast apply should skip mid-apply claim check: %v", err)
	}
	// Slow apply: more than TTL/4 elapsed while the lease is held by
	// another operator, must stop with NotClaimOwner.
	err := reconciler.ensureClaimOwnerMidApply(ctx, resource, time.Now().Add(-time.Minute), logr.Discard())
	if !IsNotClaimOwner(err) {
		t.Fatalf("slow apply with foreign lease should stop with NotClaimOwner, got: %v", err)
	}
}

func TestReconcileDetachesMembershipInThresholdCrossingReconcile(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	past := metav1.NewTime(now.Add(-time.Hour))
	resource := detachTestResource(now)
	// Discovery is due so this reconcile runs discovery itself (non-scheduled
	// path) and recomputes missing counts: status says MissingCount=2 and the
	// instance is still missing, so the threshold (3) is crossed right now.
	resource.Spec.Discovery.Interval = metav1.Duration{Duration: time.Second}
	resource.Status.LastDiscoveryTime = &past
	// FirstMissingTime stays recent so removedInstanceRetention (1h) has not
	// expired and the retained resources are not cleaned up in this reconcile.
	recentMissing := metav1.NewTime(now.Add(-time.Minute))
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleReader,
		MissingCount:     2,
		FirstMissingTime: &recentMissing,
		LastMissingTime:  &recentMissing,
	}}
	retained := retainedInstanceDeployment(resource, "db-old", v1alpha1.RoleReader)
	oldReaderPod := readyManagedPod(resource, "pod-db-old", "db-old")
	oldReaderPod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	oldReaderPod.Labels[render.LabelReader] = "true"
	writerPod := readyManagedPod(resource, "pod-db-1", "db-1")
	writerPod.Labels[render.LabelWriter] = "true"
	discovery := &countingDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}}}
	client := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource, retained, oldReaderPod, writerPod).
		Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client:    client,
		Scheme:    scheme,
		Discovery: discovery,
		Monitor:   &countingMonitor{health: map[string]domain.HealthStatus{}},
	}

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}})
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}
	if discovery.calls == 0 {
		t.Fatalf("test setup error: discovery should run in this reconcile")
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := client.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatalf("get status failed: %v", err)
	}
	if len(updated.Status.MissingInstances) != 1 || updated.Status.MissingInstances[0].MissingCount < 3 {
		t.Fatalf("test setup error: threshold should be crossed in this reconcile: %#v", updated.Status.MissingInstances)
	}
	updatedDeployment := &appsv1.Deployment{}
	if err := client.Get(ctx, types.NamespacedName{Name: retained.Name, Namespace: resource.Namespace}, updatedDeployment); err != nil {
		t.Fatalf("get retained deployment failed: %v", err)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelReader] != "" {
		t.Fatalf("threshold-crossing reconcile must strip template member-reader immediately: %#v", updatedDeployment.Spec.Template.Labels)
	}
	if updatedDeployment.Spec.Template.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("threshold-crossing reconcile must mark template traffic none: %#v", updatedDeployment.Spec.Template.Labels)
	}
	updatedPod := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: "pod-db-old", Namespace: resource.Namespace}, updatedPod); err != nil {
		t.Fatalf("get retained pod failed: %v", err)
	}
	if updatedPod.Labels[render.LabelReader] != "" {
		t.Fatalf("threshold-crossing reconcile must strip pod member-reader immediately: %#v", updatedPod.Labels)
	}
	if updatedPod.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("threshold-crossing reconcile must mark pod traffic none: %#v", updatedPod.Labels)
	}
}

func stringSliceContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
