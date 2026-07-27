// Tests for fact collection: assembly completeness, bounded RDS outcomes,
// and identity-carrying discovery results.
package observe

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/rds"
	rdstypes "github.com/aws/aws-sdk-go-v2/service/rds/types"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func TestKubeManagerSelfUsesActualLatestManagerPod(t *testing.T) {
	controller := true
	deploymentOwner := metav1.OwnerReference{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Name:       "operator",
		Controller: &controller,
	}
	newReplicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace:       "system",
		Name:            "operator-new",
		Annotations:     map[string]string{"deployment.kubernetes.io/revision": "9"},
		OwnerReferences: []metav1.OwnerReference{deploymentOwner},
	}}
	oldReplicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace:       "system",
		Name:            "operator-old",
		Annotations:     map[string]string{"deployment.kubernetes.io/revision": "8"},
		OwnerReferences: []metav1.OwnerReference{deploymentOwner},
	}}
	managerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "system",
			Name:      "operator-new-pod",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       newReplicaSet.Name,
				Controller: &controller,
			}},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "manager", Image: "registry/operator:1.2.3"}}},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	scheme := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("core scheme: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("apps scheme: %v", err)
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(managerPod, oldReplicaSet, newReplicaSet).Build()
	reader := KubeManagerSelf{Client: client, Namespace: "system", PodName: managerPod.Name}

	latest := reader.ObserveSelf(context.Background())
	if !latest.CanAuthorizeUpgrade() || latest.Image != "registry/operator:1.2.3" {
		t.Fatalf("latest ready manager fact = %#v", latest)
	}

	managerPod.OwnerReferences[0].Name = oldReplicaSet.Name
	if err := client.Update(context.Background(), managerPod); err != nil {
		t.Fatalf("replace owner: %v", err)
	}
	old := reader.ObserveSelf(context.Background())
	if old.CanAuthorizeUpgrade() || old.LatestRevision {
		t.Fatalf("old manager revision must not authorize an upgrade: %#v", old)
	}
}

func TestAuroraEndpointComposition(t *testing.T) {
	spec := v1alpha1.DiscoverySpec{
		ClusterName:    "pg-poc",
		EndpointDomain: "cozyhlufqrb3.ap-northeast-2.rds.amazonaws.com",
	}
	if got, want := ClusterEndpoint(spec.ClusterName, "cluster", spec.EndpointDomain),
		"pg-poc.cluster-cozyhlufqrb3.ap-northeast-2.rds.amazonaws.com"; got != want {
		t.Fatalf("cluster endpoint = %q, want %q", got, want)
	}
	if got, want := instanceEndpoint("pg-poc-1", spec.EndpointDomain), "pg-poc-1.cozyhlufqrb3.ap-northeast-2.rds.amazonaws.com"; got != want {
		t.Fatalf("instance endpoint = %q, want %q", got, want)
	}
}

func TestMonitorWorkerCountBoundsOneCRLane(t *testing.T) {
	tests := []struct {
		name       string
		configured int
		targets    int
		want       int
	}{
		{name: "empty", targets: 0, want: 0},
		{name: "default", targets: 16, want: DefaultMonitorWorkersPerCR},
		{name: "configured", configured: 4, targets: 16, want: 4},
		{name: "never exceeds targets", configured: 32, targets: 2, want: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := monitorWorkerCount(tt.configured, tt.targets); got != tt.want {
				t.Fatalf("monitorWorkerCount(%d, %d) = %d, want %d", tt.configured, tt.targets, got, tt.want)
			}
		})
	}
}

func TestHostCheckFromProbeRequiresCompleteMatchingSQLFact(t *testing.T) {
	queryErr := errors.New("query failed")
	if got := hostCheckFromProbe(false, "off", "", "", 0, time.Millisecond, queryErr); got.Reachable || !strings.Contains(got.Err, "probe query") {
		t.Fatalf("query failure must be unreachable: %+v", got)
	}

	raw := hostCheckFromProbe(false, "off", "db-2", "192.0.2.2", 5432, time.Millisecond, nil)
	if !raw.Reachable || raw.Identity != "db-2" {
		t.Fatalf("raw identity mismatch must remain observable: %+v", raw)
	}
	if got := projectHostCheck("db-1", raw); got.Reachable || !strings.Contains(got.Err, "identity") {
		t.Fatalf("identity mismatch must be unreachable: %+v", got)
	}

	got := projectHostCheck("db-1", hostCheckFromProbe(true, "on", "db-1", "192.0.2.1", 5432, 3*time.Millisecond, nil))
	if !got.Reachable || !got.InRecovery || !got.ReadOnly || got.Identity != "db-1" || got.Address != "192.0.2.1" || got.Port != 5432 || got.LatencyMillis != 3 {
		t.Fatalf("complete matching probe was not projected: %+v", got)
	}
}

type oneShotObservationTrigger struct {
	trigger ObservationTrigger
}

func (s *oneShotObservationTrigger) TakeObservationTrigger(types.NamespacedName, time.Time) ObservationTrigger {
	trigger := s.trigger
	s.trigger = ObservationTrigger{}
	return trigger
}

func (s *oneShotObservationTrigger) TakeImmediateTrigger(types.NamespacedName, time.Time) ObservationTrigger {
	trigger := s.trigger
	s.trigger = ObservationTrigger{}
	return trigger
}

type noopMetadataDiscovery struct{}

func (noopMetadataDiscovery) CheckMetadataFunc(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	return nil
}

func (noopMetadataDiscovery) ForgetMetadataFunc(string, string) {}

type blockingDiscoverer struct {
	noopMetadataDiscovery
	started chan struct{}
	release <-chan struct{}
}

func (d blockingDiscoverer) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	close(d.started)
	<-d.release
	return DiscoveryObservation{
		Ran:       true,
		Writer:    "db-new",
		Endpoints: map[string]string{"db-new": "db-new.example"},
	}
}

type blockingMetadataDiscovery struct {
	started chan struct{}
	release <-chan struct{}
}

func (d blockingMetadataDiscovery) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	return DiscoveryObservation{}
}

func (d blockingMetadataDiscovery) CheckMetadataFunc(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	close(d.started)
	<-d.release
	return nil
}

func (blockingMetadataDiscovery) ForgetMetadataFunc(string, string) {}

type recordingMonitor struct {
	NoopProbeMaintenance
	started   chan struct{}
	release   <-chan struct{}
	endpoints map[string]string
}

func (m *recordingMonitor) Check(_ context.Context, _ *v1alpha1.PgBouncerAurora, endpoints map[string]string, _ int32) MonitorObservation {
	m.endpoints = map[string]string{}
	for name, endpoint := range endpoints {
		m.endpoints[name] = endpoint
	}
	if m.started != nil {
		close(m.started)
	}
	if m.release != nil {
		<-m.release
	}
	return MonitorObservation{Ran: true, Hosts: map[string]HostCheck{"db-old": {Reachable: true}}}
}

type countingDiscoverer struct {
	noopMetadataDiscovery
	calls int
}

func (d *countingDiscoverer) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	d.calls++
	return DiscoveryObservation{Ran: true}
}

type targetRecordingDiscoverer struct {
	noopMetadataDiscovery
	target TargetDiscoveryTarget
	calls  int
}

func (d *targetRecordingDiscoverer) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	return DiscoveryObservation{Ran: true, Writer: "blue-writer"}
}

func (d *targetRecordingDiscoverer) DiscoverTarget(_ context.Context, _ *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation {
	d.calls++
	d.target = target
	return DiscoveryObservation{
		Ran:                  true,
		DeploymentIdentifier: target.DeploymentIdentifier,
		Writer:               "green-writer",
		Readers:              []string{"green-reader"},
		Endpoints: map[string]string{
			"green-writer": "green-writer.example",
			"green-reader": "green-reader.example",
		},
		Port: target.Port,
	}
}

type constantObservationTrigger struct {
	trigger ObservationTrigger
}

func (s constantObservationTrigger) TakeObservationTrigger(types.NamespacedName, time.Time) ObservationTrigger {
	return s.trigger
}

type blockingTargetDiscoverer struct {
	noopMetadataDiscovery
	mu      sync.Mutex
	started chan struct{}
	release <-chan struct{}
	calls   int
	active  int
	max     int
}

func (d *blockingTargetDiscoverer) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	return DiscoveryObservation{Ran: true, Writer: "blue-writer"}
}

func (d *blockingTargetDiscoverer) DiscoverTarget(_ context.Context, _ *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation {
	d.mu.Lock()
	d.calls++
	d.active++
	if d.active > d.max {
		d.max = d.active
	}
	if d.calls == 1 {
		close(d.started)
	}
	d.mu.Unlock()
	<-d.release
	d.mu.Lock()
	d.active--
	d.mu.Unlock()
	return DiscoveryObservation{Ran: true, DeploymentIdentifier: target.DeploymentIdentifier, Writer: "green-writer"}
}

func cachedMonitorResource() *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Discovery: v1alpha1.DiscoverySpec{
			EndpointDomain: "example",
			Port:           5432,
		}},
		Status: v1alpha1.PgBouncerAuroraStatus{
			Topology: v1alpha1.TopologyStatus{Writer: "db-old"},
		},
	}
}

func TestCoordinatorDirectResultDoesNotWaitForDiscovery(t *testing.T) {
	uid := types.UID("uid-direct-before-discovery")
	discoveryStarted := make(chan struct{})
	releaseDiscovery := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		SQLWorkers:    1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			return HostCheck{Reachable: true, Identity: "db-old", Address: "192.0.2.10", Port: 5432}
		},
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			close(discoveryStarted)
			<-releaseDiscovery
			return DiscoveryObservation{Ran: true, Writer: "db-new"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := cachedMonitorResource()
	cr.UID = uid
	key := DirectSubscriptionKey{Lane: DirectLaneSource, Member: "db-old", Coordinate: "instance"}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, SourceDiscovery: true, Direct: []DirectSubscription{{
		Key: key, Endpoint: "db-old.example", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-discoveryStarted
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		_, ok := capture.DirectLevels.Sample(DirectLaneSource, "db-old", "instance")
		return ok
	})
	if capture.Discovery != nil || len(capture.DirectEdges) != 1 || capture.DirectEdges[0].Key != key {
		t.Fatalf("blocked discovery joined the direct result: %#v", capture)
	}
	close(releaseDiscovery)
}

// Observe is a capture boundary, not an I/O boundary. Completed coordinator
// facts are assembled into one Snapshot without another PostgreSQL call.
func TestObserveCapturesCoordinatorWithoutPostgreSQLIO(t *testing.T) {
	now := time.Unix(1_752_300_000, 0)
	uid := types.UID("uid-capture-only")
	var mu sync.Mutex
	calls := map[string]int{}
	record := func(lane string) {
		mu.Lock()
		calls[lane]++
		mu.Unlock()
	}
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 2,
		SQLWorkers:    3,
		Clock:         func() time.Time { return now },
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			record("direct")
			return HostCheck{Reachable: true, Identity: "db-old", Address: "192.0.2.10", Port: 5432}
		},
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			record("source")
			return DiscoveryObservation{Ran: true, Writer: "db-old", Endpoints: map[string]string{"db-old": "db-old.example"}, Port: 5432}
		},
		TargetDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, TargetDiscoveryTarget) DiscoveryObservation {
			record("target")
			return DiscoveryObservation{Ran: true, DeploymentIdentifier: "bgd-capture", Writer: "green-writer", Endpoints: map[string]string{"green-writer": "green-writer.example"}, Port: 5432}
		},
		MetadataFuncExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
			record("metadata")
			return &MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_INITIATED"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := cachedMonitorResource()
	cr.UID = uid
	cr.Spec.Discovery.ClusterName = "sample"
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenPrepared
	cr.Status.BlueGreen.DeploymentIdentifier = "bgd-capture"
	cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-capture",
		TargetEndpoint:       "green.cluster.example",
		TargetPort:           5432,
	}
	observer := Observer{Coordinator: coordinator, Now: func() time.Time { return now }}
	coordinator.Sync(cr, observer.buildObservationPlan(cr, now))
	want := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) > 0 && capture.Discovery != nil &&
			capture.TargetDiscovery != nil && capture.MetadataFunc != nil
	})
	mu.Lock()
	before := maps.Clone(calls)
	mu.Unlock()

	snapshot, err := observer.Observe(context.Background(), cr)
	if err != nil {
		t.Fatalf("observe capture: %v", err)
	}
	mu.Lock()
	after := maps.Clone(calls)
	mu.Unlock()
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("Observe started PostgreSQL I/O: before=%v after=%v", before, after)
	}
	if !reflect.DeepEqual(snapshot.DirectEdges, want.DirectEdges) ||
		snapshot.ObservationToken != want.Token || snapshot.Discovery.Source != DiscoverySourceLive ||
		snapshot.BlueGreenTargetDiscovery.Source != DiscoverySourceLive || snapshot.MetadataFunc == nil {
		t.Fatalf("coordinator capture was not assembled intact: snapshot=%#v capture=%#v", snapshot, want)
	}
}

func TestObservationTriggerPreventsOverlappingDiscoveryForOneCR(t *testing.T) {
	releaseDiscovery := make(chan struct{})
	discoveryStarted := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		SQLWorkers: 2,
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			mu.Lock()
			calls++
			if calls == 1 {
				close(discoveryStarted)
			}
			mu.Unlock()
			<-releaseDiscovery
			return DiscoveryObservation{Ran: true, Writer: "db-old"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := cachedMonitorResource()
	cr.UID = "uid-source-inflight"
	plan := ObservationPlan{Revision: 1, SourceDiscovery: true}
	coordinator.Sync(cr, plan)
	<-discoveryStarted
	coordinator.Sync(cr, plan)
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	gotCalls := calls
	mu.Unlock()
	if gotCalls != 1 {
		t.Fatalf("source discovery calls while in flight = %d, want 1", gotCalls)
	}
	close(releaseDiscovery)
	waitCoordinatorCapture(t, coordinator, cr.UID, func(capture ObservationCapture) bool {
		return capture.Discovery != nil
	})
}

func TestObserveRunsIndependentTargetDiscoveryFromDurableRDSEndpoints(t *testing.T) {
	now := time.Unix(1752300000, 0)
	refreshedAt := metav1.NewTime(now.Add(-time.Minute))
	cr := cachedMonitorResource()
	cr.Status.RDS.BluegreenRefreshedAt = &refreshedAt
	cr.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
		DeploymentIdentifier:    "bgd-target-1",
		Exists:                  true,
		Status:                  "AVAILABLE",
		TargetClusterIdentifier: "cluster-green",
		TargetWriterEndpoint:    "cluster-green.cluster-example",
		TargetReaderEndpoint:    "cluster-green.cluster-ro-example",
		TargetPort:              5432,
	}
	cr.UID = "uid-target-rds"
	discovery := &targetRecordingDiscoverer{}
	observer := Observer{Now: func() time.Time { return now }, RDSBlueGreenInterval: 15 * time.Minute}
	plan := observer.buildObservationPlan(cr, now)
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		SQLWorkers: 1,
		TargetDiscoveryExecutor: func(ctx context.Context, resource *v1alpha1.PgBouncerAurora, target TargetDiscoveryTarget) DiscoveryObservation {
			return discovery.DiscoverTarget(ctx, resource, target)
		},
	})
	startCoordinatorTest(t, coordinator)
	coordinator.Sync(cr, plan)
	capture := waitCoordinatorCapture(t, coordinator, cr.UID, func(capture ObservationCapture) bool {
		return capture.TargetDiscovery != nil
	})
	if discovery.calls != 1 || discovery.target.DeploymentIdentifier != "bgd-target-1" {
		t.Fatalf("target discovery request = calls %d target %+v", discovery.calls, discovery.target)
	}
	if discovery.target.WriterEndpoint != "cluster-green.cluster-example" {
		t.Fatalf("target endpoints = %+v", discovery.target)
	}
	got := *capture.TargetDiscovery
	if !got.DiscoveryLive() || got.Writer != "green-writer" {
		t.Fatalf("independent target discovery = %+v", got)
	}
	if plan.TargetDiscovery == nil || plan.TargetDiscovery.DeploymentIdentifier != "bgd-target-1" ||
		plan.TargetDiscovery.WriterEndpoint != "cluster-green.cluster-example" {
		t.Fatalf("fresh RDS cache did not bootstrap coordinator target plan: %+v", plan.TargetDiscovery)
	}
}

func TestObserveDoesNotStartTargetDiscoveryFromStaleRDSCache(t *testing.T) {
	now := time.Unix(1752300000, 0)
	refreshedAt := metav1.NewTime(now.Add(-15 * time.Minute))
	cr := cachedMonitorResource()
	cr.Status.RDS.BluegreenRefreshedAt = &refreshedAt
	cr.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
		DeploymentIdentifier:    "bgd-stale",
		Exists:                  true,
		TargetClusterIdentifier: "cluster-green",
		TargetWriterEndpoint:    "cluster-green.cluster-example",
		TargetReaderEndpoint:    "cluster-green.cluster-ro-example",
		TargetPort:              5432,
	}
	observer := Observer{Now: func() time.Time { return now }, RDSBlueGreenInterval: 15 * time.Minute}
	plan := observer.buildObservationPlan(cr, now)
	if plan.TargetDiscovery != nil {
		t.Fatalf("stale cache started target discovery plan: %+v", plan.TargetDiscovery)
	}
}

func TestObserveCoalescesTargetDiscoveryWhileOneQueryIsInFlight(t *testing.T) {
	now := time.Unix(1752300000, 0)
	refreshedAt := metav1.NewTime(now.Add(-time.Minute))
	cr := cachedMonitorResource()
	cr.Status.RDS.BluegreenRefreshedAt = &refreshedAt
	cr.Status.RDS.BlueGreen = v1alpha1.RDSCacheBlueGreenStatus{
		DeploymentIdentifier:    "bgd-target-1",
		Exists:                  true,
		TargetClusterIdentifier: "cluster-green",
		TargetWriterEndpoint:    "cluster-green.cluster-example",
		TargetReaderEndpoint:    "cluster-green.cluster-ro-example",
		TargetPort:              5432,
	}
	cr.UID = "uid-target-inflight"
	release := make(chan struct{})
	started := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	max := 0
	active := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		SQLWorkers: 2,
		TargetDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, TargetDiscoveryTarget) DiscoveryObservation {
			mu.Lock()
			calls++
			active++
			if active > max {
				max = active
			}
			if calls == 1 {
				close(started)
			}
			mu.Unlock()
			<-release
			mu.Lock()
			active--
			mu.Unlock()
			return DiscoveryObservation{Ran: true, DeploymentIdentifier: "bgd-target-1", Writer: "green-writer"}
		},
	})
	startCoordinatorTest(t, coordinator)
	plan := (Observer{Now: func() time.Time { return now }, RDSBlueGreenInterval: 15 * time.Minute}).buildObservationPlan(cr, now)
	coordinator.Sync(cr, plan)
	<-started
	coordinator.Sync(cr, plan)
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	gotCalls, gotMax := calls, max
	mu.Unlock()
	if gotCalls != 1 || gotMax != 1 {
		t.Fatalf("target discovery concurrency = calls %d max %d", gotCalls, gotMax)
	}
	close(release)
	waitCoordinatorCapture(t, coordinator, cr.UID, func(capture ObservationCapture) bool {
		return capture.TargetDiscovery != nil
	})
}

func TestObserveMonitorTargetsDurableReaderCandidate(t *testing.T) {
	cr := cachedMonitorResource()
	cr.Status.Topology.Readers = []string{"db-candidate"}
	plan := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(cr, time.Unix(1752300000, 0))
	key := DirectSubscriptionKey{Lane: DirectLaneSource, Member: "db-candidate", Coordinate: "instance"}
	var got string
	for _, subscription := range plan.Direct {
		if subscription.Key == key {
			got = subscription.Endpoint
		}
	}
	if want := "db-candidate.example"; got != want {
		t.Fatalf("durable candidate monitor endpoint = %q, want %q", got, want)
	}
}

func TestMergeDiscoveryCacheFreshnessAndLiveFailure(t *testing.T) {
	now := time.Unix(1752300000, 0)
	observedAt := metav1.NewTime(now.Add(-8 * time.Second))
	cr := cachedMonitorResource()
	cr.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer:     "db-old",
		Readers:    []string{"db-reader"},
		Endpoints:  map[string]string{"db-old": "db-old.example"},
		Port:       5432,
		ObservedAt: &observedAt,
	}
	observer := Observer{DiscoveryInterval: 3 * time.Second}

	cached := observer.mergeDiscoveryCache(cr, DiscoveryObservation{}, now)
	if cached.Source != DiscoverySourceCached || cached.Writer != "db-old" {
		t.Fatalf("fresh checkpoint was not restored: %+v", cached)
	}

	expired := observer.mergeDiscoveryCache(cr, DiscoveryObservation{}, now.Add(1*time.Second))
	if expired.Source == DiscoverySourceCached || expired.Writer != "" {
		t.Fatalf("expired checkpoint must be rejected: %+v", expired)
	}

	liveFailure := DiscoveryObservation{Source: DiscoverySourceLive, Ran: true, Err: "connection refused"}
	keptFailure := observer.mergeDiscoveryCache(cr, liveFailure, now)
	if keptFailure.Source != DiscoverySourceLive || keptFailure.Err == "" || keptFailure.Writer != "" {
		t.Fatalf("live failure must not be replaced by cache: %+v", keptFailure)
	}
}

func TestObserveCarriesBlueGreenTimeoutOptions(t *testing.T) {
	observer := Observer{
		BlueGreenSwitchTimeout:       7 * time.Minute,
		BlueGreenSwitchResumeTimeout: 23 * time.Second,
		Now:                          func() time.Time { return time.Unix(1752300000, 0) },
	}
	snapshot, err := observer.Observe(context.Background(), cachedMonitorResource())
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	if snapshot.BlueGreenSwitchTimeout != 7*time.Minute {
		t.Fatalf("blue/green switch timeout = %v", snapshot.BlueGreenSwitchTimeout)
	}
	if snapshot.BlueGreenSwitchResumeTimeout != 23*time.Second {
		t.Fatalf("blue/green switch resume timeout = %v", snapshot.BlueGreenSwitchResumeTimeout)
	}
}

func TestCoordinatorTargetOnlyRequestKeepsDurableMembers(t *testing.T) {
	uid := types.UID("uid-target-only")
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 2,
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			return HostCheck{Reachable: true, Identity: subscription.Key.Member, Address: subscription.Endpoint, Port: subscription.Port}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := cachedMonitorResource()
	cr.UID = uid
	plan := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(cr, time.Now())
	coordinator.Sync(cr, plan)
	coordinator.Arm(uid, ObservationRequest{Monitor: MonitorLaneRequest{
		ObservationLaneRequest: ObservationLaneRequest{NotBefore: time.Now()},
		Scope:                  MonitorScopeTargetsOnly,
		Targets:                map[string]string{"db-new": "db-new.example"},
	}})
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		_, durable := capture.DirectLevels.Sample(DirectLaneSource, "db-old", "instance")
		_, requested := capture.DirectLevels.Sample(DirectLaneSource, "db-new", "requested")
		return durable && requested
	})
	if len(capture.DirectLevels.Samples) < 2 {
		t.Fatalf("target-only request dropped durable subscriptions: %#v", capture.DirectLevels)
	}
}

func TestParseReplicaRowsSplitsWriterAndReaders(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID, LastUpdate: now},
		{ServerID: "db-0", SessionID: "session-a", LastUpdate: now},
		{ServerID: "db-2", SessionID: "session-b", LastUpdate: now},
	}
	got := parseReplicaRows(rows, "db-1", "abc.region.rds.amazonaws.com", 5432, now)
	if got.Writer != "db-1" {
		t.Fatalf("writer = %q", got.Writer)
	}
	if !reflect.DeepEqual(got.Readers, []string{"db-0", "db-2"}) {
		t.Fatalf("readers = %v", got.Readers)
	}
	if got.Endpoints["db-1"] != "db-1.abc.region.rds.amazonaws.com" {
		t.Fatalf("endpoint = %q", got.Endpoints["db-1"])
	}
	if got.Port != 5432 {
		t.Fatalf("port = %d", got.Port)
	}
}

// A failed-over old writer lingers in aurora_replica_status() with a
// stale last_update_timestamp: it must be dropped, not reported.
func TestParseReplicaRowsDropsStaleRows(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID, LastUpdate: now},
		{ServerID: "db-old", SessionID: "session-x", LastUpdate: now.Add(-6 * time.Minute)},
	}
	got := parseReplicaRows(rows, "db-1", "abc.example", 5432, now)
	if len(got.Readers) != 0 {
		t.Fatalf("stale row must be dropped: %v", got.Readers)
	}
	if _, exists := got.Endpoints["db-old"]; exists {
		t.Fatalf("stale row must not expose an endpoint")
	}
}

func TestParseReplicaRowsWithoutFreshTimestampKeepsRow(t *testing.T) {
	got := parseReplicaRows([]replicaRow{
		{ServerID: "db-1", SessionID: masterSessionID},
	}, "db-1", "abc.example", 5432, time.Unix(1752300000, 0))
	if got.Writer != "db-1" {
		t.Fatalf("a row without a timestamp must be kept: %+v", got)
	}
}

type replicaRowScannerFunc func(dest ...any) error

func (f replicaRowScannerFunc) Scan(dest ...any) error {
	return f(dest...)
}

func TestScanReplicaRowAllowsNullTimestamp(t *testing.T) {
	row, err := scanReplicaRow(replicaRowScannerFunc(func(dest ...any) error {
		*(dest[0].(*string)) = "db-reader"
		*(dest[1].(*string)) = "reader-session"
		*(dest[2].(**time.Time)) = nil
		return nil
	}))
	if err != nil {
		t.Fatalf("scan replica row: %v", err)
	}
	if row.ServerID != "db-reader" || row.SessionID != "reader-session" || !row.LastUpdate.IsZero() {
		t.Fatalf("nullable timestamp row = %+v", row)
	}
}

func TestScanReplicaRowKeepsTimestamp(t *testing.T) {
	want := time.Unix(1752300000, 0)
	row, err := scanReplicaRow(replicaRowScannerFunc(func(dest ...any) error {
		*(dest[0].(*string)) = "db-reader"
		*(dest[1].(*string)) = "reader-session"
		*(dest[2].(**time.Time)) = &want
		return nil
	}))
	if err != nil {
		t.Fatalf("scan replica row: %v", err)
	}
	if !row.LastUpdate.Equal(want) {
		t.Fatalf("last update = %v, want %v", row.LastUpdate, want)
	}
}

func TestParseReplicaRowsChoosesNewestDuplicateMasterDeterministically(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-old", SessionID: masterSessionID, LastUpdate: now.Add(-5 * time.Second)},
		{ServerID: "db-reader", SessionID: "reader-session", LastUpdate: now},
		{ServerID: "db-new", SessionID: masterSessionID, LastUpdate: now},
	}
	forward := parseReplicaRows(rows, "", "abc.example", 5432, now)
	reversed := parseReplicaRows([]replicaRow{rows[2], rows[1], rows[0]}, "", "abc.example", 5432, now)

	if forward.Writer != "db-new" || reversed.Writer != "db-new" {
		t.Fatalf("newest MASTER_SESSION_ID row must win: forward=%q reversed=%q", forward.Writer, reversed.Writer)
	}
	if !reflect.DeepEqual(forward.Readers, []string{"db-reader"}) || !reflect.DeepEqual(forward, reversed) {
		t.Fatalf("duplicate master parsing must be order-independent: forward=%+v reversed=%+v", forward, reversed)
	}
}

func TestParseReplicaRowsPrefersAnsweringMasterOverLingeringMaster(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-old", SessionID: masterSessionID, LastUpdate: now.Add(-time.Second)},
		// Aurora reports NULL last_update_timestamp for the local row. During
		// failover, the old writer's MASTER_SESSION_ID row can linger with a
		// non-NULL timestamp and must not outrank the instance that answered.
		{ServerID: "db-new", SessionID: masterSessionID},
		{ServerID: "db-reader", SessionID: "reader-session", LastUpdate: now},
	}
	forward := parseReplicaRows(rows, "db-new", "abc.example", 5432, now)
	reversed := parseReplicaRows([]replicaRow{rows[2], rows[1], rows[0]}, "db-new", "abc.example", 5432, now)

	if forward.Writer != "db-new" || reversed.Writer != "db-new" {
		t.Fatalf("the answering MASTER_SESSION_ID row must win: forward=%q reversed=%q", forward.Writer, reversed.Writer)
	}
	if !reflect.DeepEqual(forward, reversed) {
		t.Fatalf("answering-master selection must be order-independent: forward=%+v reversed=%+v", forward, reversed)
	}
}

func TestParseReplicaRowsDoesNotPreferAnsweringReader(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rows := []replicaRow{
		{ServerID: "db-old", SessionID: masterSessionID, LastUpdate: now.Add(-time.Second)},
		{ServerID: "db-new", SessionID: masterSessionID, LastUpdate: now},
		{ServerID: "db-reader", SessionID: "reader-session"},
	}
	got := parseReplicaRows(rows, "db-reader", "abc.example", 5432, now)
	if got.Writer != "db-new" {
		t.Fatalf("an answering reader must not outrank the newest master row: %+v", got)
	}
}

// fakeRDSAPI answers the three describe calls from canned outputs. It
// counts calls so denial tests can prove the API was never touched.
type fakeRDSAPI struct {
	clusters        map[string]rdstypes.DBCluster
	instances       []rdstypes.DBInstance
	blueGreenBySide map[string][]rdstypes.BlueGreenDeployment
	err             error
	blueGreenErr    error
	block           bool
	calls           int
}

type batchRDSAPI struct {
	clusters       []rdstypes.DBCluster
	instances      []rdstypes.DBInstance
	deployments    []rdstypes.BlueGreenDeployment
	clusterByARN   map[string]string
	calls          []string
	clusterCalls   int
	instanceCalls  int
	blueGreenCalls int
}

func (f *batchRDSAPI) DescribeDBClusters(_ context.Context, params *rds.DescribeDBClustersInput, _ ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error) {
	f.calls = append(f.calls, "clusters")
	f.clusterCalls++
	if len(params.Filters) == 0 {
		return &rds.DescribeDBClustersOutput{DBClusters: append([]rdstypes.DBCluster(nil), f.clusters...)}, nil
	}
	wanted := map[string]bool{}
	for _, value := range params.Filters[0].Values {
		wanted[value] = true
	}
	var result []rdstypes.DBCluster
	for _, cluster := range f.clusters {
		if wanted[aws.ToString(cluster.DBClusterIdentifier)] || wanted[aws.ToString(cluster.DBClusterArn)] {
			result = append(result, cluster)
		}
	}
	return &rds.DescribeDBClustersOutput{DBClusters: result}, nil
}

func (f *batchRDSAPI) DescribeDBInstances(_ context.Context, params *rds.DescribeDBInstancesInput, _ ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error) {
	f.calls = append(f.calls, "instances")
	f.instanceCalls++
	if len(params.Filters) == 0 {
		return &rds.DescribeDBInstancesOutput{DBInstances: append([]rdstypes.DBInstance(nil), f.instances...)}, nil
	}
	wanted := map[string]bool{}
	for _, value := range params.Filters[0].Values {
		wanted[value] = true
	}
	var result []rdstypes.DBInstance
	for _, instance := range f.instances {
		cluster := aws.ToString(instance.DBClusterIdentifier)
		if wanted[cluster] {
			result = append(result, instance)
			continue
		}
		for arn, identifier := range f.clusterByARN {
			if wanted[arn] && identifier == cluster {
				result = append(result, instance)
				break
			}
		}
	}
	return &rds.DescribeDBInstancesOutput{DBInstances: result}, nil
}

func (f *batchRDSAPI) DescribeBlueGreenDeployments(_ context.Context, _ *rds.DescribeBlueGreenDeploymentsInput, _ ...func(*rds.Options)) (*rds.DescribeBlueGreenDeploymentsOutput, error) {
	f.calls = append(f.calls, "bluegreen")
	f.blueGreenCalls++
	return &rds.DescribeBlueGreenDeploymentsOutput{BlueGreenDeployments: append([]rdstypes.BlueGreenDeployment(nil), f.deployments...)}, nil
}

func (f *fakeRDSAPI) DescribeDBClusters(ctx context.Context, params *rds.DescribeDBClustersInput, _ ...func(*rds.Options)) (*rds.DescribeDBClustersOutput, error) {
	f.calls++
	if f.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.err != nil {
		return nil, f.err
	}
	cluster, ok := f.clusters[aws.ToString(params.DBClusterIdentifier)]
	if !ok {
		return &rds.DescribeDBClustersOutput{}, nil
	}
	return &rds.DescribeDBClustersOutput{DBClusters: []rdstypes.DBCluster{cluster}}, nil
}

func (f *fakeRDSAPI) DescribeDBInstances(context.Context, *rds.DescribeDBInstancesInput, ...func(*rds.Options)) (*rds.DescribeDBInstancesOutput, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return &rds.DescribeDBInstancesOutput{DBInstances: f.instances}, nil
}

func (f *fakeRDSAPI) DescribeBlueGreenDeployments(_ context.Context, params *rds.DescribeBlueGreenDeploymentsInput, _ ...func(*rds.Options)) (*rds.DescribeBlueGreenDeploymentsOutput, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	if f.blueGreenErr != nil {
		return nil, f.blueGreenErr
	}
	side := aws.ToString(params.Filters[0].Name)
	return &rds.DescribeBlueGreenDeploymentsOutput{BlueGreenDeployments: f.blueGreenBySide[side]}, nil
}

func rdsTestResource() *v1alpha1.PgBouncerAurora {
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Spec.Discovery.ClusterName = "pg-poc"
	return cr
}

func rdsTestDiscovery(api RDSAPI, now func() time.Time) *RDSDiscovery {
	return &RDSDiscovery{
		Tickets: &RDSTickets{Now: now},
		Now:     now,
		Timeout: time.Second,
		NewAPI:  func(context.Context, string) (RDSAPI, error) { return api, nil },
	}
}

func TestRDSPeriodicDueUsesCoreAndBlueGreenCadences(t *testing.T) {
	now := time.Unix(1752300000, 0)
	fresh := metav1.NewTime(now)
	cr := rdsTestResource()
	cr.Status.RDS.RefreshedAt = &fresh
	cr.Status.RDS.BluegreenRefreshedAt = &fresh
	discovery := &RDSDiscovery{
		Now:               func() time.Time { return now },
		RefreshInterval:   5 * time.Minute,
		BlueGreenInterval: 15 * time.Minute,
	}
	if discovery.PeriodicDue(cr) {
		t.Fatal("fresh core and Blue/Green timestamps must not be due")
	}
	coreOld := metav1.NewTime(now.Add(-5 * time.Minute))
	cr.Status.RDS.RefreshedAt = &coreOld
	if !discovery.PeriodicDue(cr) {
		t.Fatal("elapsed core cadence must be due")
	}
	cr.Status.RDS.RefreshedAt = &fresh
	blueGreenOld := metav1.NewTime(now.Add(-15 * time.Minute))
	cr.Status.RDS.BluegreenRefreshedAt = &blueGreenOld
	if !discovery.PeriodicDue(cr) {
		t.Fatal("elapsed Blue/Green cadence must be due")
	}
}

func TestObservePeriodicBatchCoalescesSourceDescribes(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-DefaultRDSBlueGreenInterval - time.Second))
	bgFresh := metav1.NewTime(now)
	api := &batchRDSAPI{
		clusters: []rdstypes.DBCluster{{
			DBClusterIdentifier: aws.String("pg-poc"),
			DBClusterArn:        aws.String("arn:aws:rds:region:acct:cluster:pg-poc"),
			DBClusterMembers:    []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)}},
		}},
		instances: []rdstypes.DBInstance{{DBInstanceIdentifier: aws.String("db-1"), DBClusterIdentifier: aws.String("pg-poc"), DBInstanceStatus: aws.String("available")}},
	}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	first := *rdsTestResource()
	first.Namespace, first.Name = "ns", "first"
	first.Status.RDS.RefreshedAt = &old
	first.Status.RDS.BluegreenRefreshedAt = &bgFresh
	second := first
	second.Name = "second"

	got := discovery.ObservePeriodicBatch(context.Background(), []v1alpha1.PgBouncerAurora{first, second})
	if len(got) != 2 || got[types.NamespacedName{Namespace: "ns", Name: "first"}].Outcome != RDSOutcomeSuccess {
		t.Fatalf("batch observations = %#v", got)
	}
	if api.clusterCalls != 1 || api.instanceCalls != 1 {
		t.Fatalf("source describes were not coalesced: clusters=%d instances=%d", api.clusterCalls, api.instanceCalls)
	}
	if api.blueGreenCalls != 0 {
		t.Fatalf("fresh B/G cache must not trigger a deployment list: calls=%d", api.blueGreenCalls)
	}
}

func TestObservePeriodicBatchPreservesTargetOnlyWriter(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-DefaultRDSBlueGreenInterval - time.Second))
	blueARN := "arn:aws:rds:region:acct:cluster:pg-poc"
	greenARN := "arn:aws:rds:region:acct:cluster:pg-poc-green"
	api := &batchRDSAPI{
		clusterByARN: map[string]string{blueARN: "pg-poc", greenARN: "pg-poc-green"},
		clusters: []rdstypes.DBCluster{
			{DBClusterIdentifier: aws.String("pg-poc"), DBClusterArn: aws.String(blueARN), DBClusterMembers: []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)}}},
			{DBClusterIdentifier: aws.String("pg-poc-green"), DBClusterArn: aws.String(greenARN), Endpoint: aws.String("pg-poc-green.cluster-example"), ReaderEndpoint: aws.String("pg-poc-green.cluster-ro-example"), Port: aws.Int32(5432), DBClusterMembers: []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1-green")}, {DBInstanceIdentifier: aws.String("db-extra-green"), IsClusterWriter: aws.Bool(true)}}},
		},
		instances: []rdstypes.DBInstance{
			{DBInstanceIdentifier: aws.String("db-1"), DBClusterIdentifier: aws.String("pg-poc"), Endpoint: &rdstypes.Endpoint{Address: aws.String("db-1.example"), Port: aws.Int32(5432)}},
			{DBInstanceIdentifier: aws.String("db-1-green"), DBClusterIdentifier: aws.String("pg-poc-green"), Endpoint: &rdstypes.Endpoint{Address: aws.String("db-1-green.example"), Port: aws.Int32(5432)}},
			{DBInstanceIdentifier: aws.String("db-extra-green"), DBClusterIdentifier: aws.String("pg-poc-green"), Endpoint: &rdstypes.Endpoint{Address: aws.String("db-extra-green.example"), Port: aws.Int32(5432)}},
		},
	}
	api.deployments = []rdstypes.BlueGreenDeployment{{
		Source: aws.String(blueARN), Target: aws.String(greenARN), Status: aws.String("AVAILABLE"),
		SwitchoverDetails: []rdstypes.SwitchoverDetail{
			{
				SourceMember: aws.String("arn:aws:rds:region:acct:db:db-1"),
				TargetMember: aws.String("arn:aws:rds:region:acct:db:db-1-green"),
				Status:       aws.String("AVAILABLE"),
			},
			{
				TargetMember: aws.String("arn:aws:rds:region:acct:db:db-extra-green"),
				Status:       aws.String("MISSING_SOURCE"),
			},
		},
	}}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	cr := *rdsTestResource()
	cr.Namespace, cr.Name = "ns", "pg-poc"
	cr.Status.RDS.RefreshedAt = &old
	cr.Status.RDS.BluegreenRefreshedAt = &old
	got := discovery.ObservePeriodicBatch(context.Background(), []v1alpha1.PgBouncerAurora{cr})[types.NamespacedName{Namespace: "ns", Name: "pg-poc"}]
	if got.Outcome != RDSOutcomeSuccess || !got.BlueGreen.Checked || !got.BlueGreen.Exists {
		t.Fatalf("batch B/G observation = %+v", got)
	}
	if got.BlueGreen.TargetWriter != "db-extra-green" || len(got.BlueGreen.TargetMembers) != 2 {
		t.Fatalf("target role facts = %+v", got.BlueGreen)
	}
	if got.BlueGreen.TargetClusterIdentifier != "pg-poc-green" || got.BlueGreen.TargetWriterEndpoint != "pg-poc-green.cluster-example" || got.BlueGreen.TargetReaderEndpoint != "pg-poc-green.cluster-ro-example" || got.BlueGreen.TargetPort != 5432 {
		t.Fatalf("target discovery coordinates = %+v", got.BlueGreen)
	}
	if len(got.BlueGreen.Relations) != 2 || got.BlueGreen.Relations[1].SourceName != "" ||
		got.BlueGreen.Relations[1].TargetName != "db-extra-green" ||
		got.BlueGreen.Relations[1].Status != "MISSING_SOURCE" {
		t.Fatalf("target-only relation was lost: %+v", got.BlueGreen.Relations)
	}
	if api.clusterCalls != 2 || api.instanceCalls != 2 || api.blueGreenCalls != 1 {
		t.Fatalf("A->B->C call counts = clusters=%d instances=%d bluegreen=%d", api.clusterCalls, api.instanceCalls, api.blueGreenCalls)
	}
	if got, want := strings.Join(api.calls, ","), "clusters,instances,bluegreen,clusters,instances"; got != want {
		t.Fatalf("A->B->C call order = %s, want %s", got, want)
	}
}

func TestObservePeriodicBatchMissingSourceClusterFailsWithoutCacheWipe(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-DefaultRDSRefreshInterval - time.Second))
	api := &batchRDSAPI{clusters: []rdstypes.DBCluster{{
		DBClusterIdentifier: aws.String("pg-poc"),
		DBClusterMembers:    []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)}},
	}}}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	first := *rdsTestResource()
	first.Namespace, first.Name = "ns", "present"
	first.Status.RDS.RefreshedAt = &old
	first.Status.RDS.BluegreenRefreshedAt = &metav1.Time{Time: now}
	second := first
	second.Name = "missing"
	second.Spec.Discovery.ClusterName = "not-found"
	got := discovery.ObservePeriodicBatch(context.Background(), []v1alpha1.PgBouncerAurora{first, second})
	missing := got[types.NamespacedName{Namespace: "ns", Name: "missing"}]
	if missing.Outcome != RDSOutcomeFailed || missing.Err != "cluster not found: not-found" {
		t.Fatalf("missing source cluster = %+v", missing)
	}
	priorAt := metav1.NewTime(now.Add(-time.Minute))
	prior := v1alpha1.RDSCacheStatus{ClusterWriter: "db-old", RefreshedAt: &priorAt}
	if cached := CacheFromObservation(prior, missing, now); cached.ClusterWriter != "db-old" || !cached.RefreshedAt.Time.Equal(priorAt.Time) {
		t.Fatalf("failed source observation must preserve cache: %+v", cached)
	}
}

func TestObservePeriodicBatchPreservesPartialGreenPair(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := metav1.NewTime(now.Add(-DefaultRDSBlueGreenInterval - time.Second))
	blueARN := "arn:aws:rds:region:acct:cluster:pg-poc"
	greenARN := "arn:aws:rds:region:acct:cluster:pg-poc-green"
	api := &batchRDSAPI{
		clusterByARN: map[string]string{blueARN: "pg-poc", greenARN: "pg-poc-green"},
		clusters: []rdstypes.DBCluster{
			{DBClusterIdentifier: aws.String("pg-poc"), DBClusterArn: aws.String(blueARN), DBClusterMembers: []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)}}},
			{DBClusterIdentifier: aws.String("pg-poc-green"), DBClusterArn: aws.String(greenARN), DBClusterMembers: []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1-green"), IsClusterWriter: aws.Bool(true)}}},
		},
		instances: []rdstypes.DBInstance{{DBInstanceIdentifier: aws.String("db-1"), DBClusterIdentifier: aws.String("pg-poc")}},
		deployments: []rdstypes.BlueGreenDeployment{{
			Source: aws.String(blueARN), Target: aws.String(greenARN), Status: aws.String("SWITCHOVER_IN_PROGRESS"),
			SwitchoverDetails: []rdstypes.SwitchoverDetail{{
				SourceMember: aws.String("arn:aws:rds:region:acct:db:db-1"), TargetMember: aws.String("arn:aws:rds:region:acct:db:db-1-green"),
			}},
		}},
	}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	cr := *rdsTestResource()
	cr.Namespace, cr.Name = "ns", "pg-poc"
	cr.Status.RDS.RefreshedAt = &old
	cr.Status.RDS.BluegreenRefreshedAt = &old
	got := discovery.ObservePeriodicBatch(context.Background(), []v1alpha1.PgBouncerAurora{cr})[types.NamespacedName{Namespace: "ns", Name: "pg-poc"}]
	if !got.BlueGreen.Partial || len(got.BlueGreen.Relations) != 1 || len(got.BlueGreen.TargetMembers) != 0 || got.BlueGreen.TargetWriter != "db-1-green" {
		t.Fatalf("partial target must preserve relation and role without an incomplete coordinate: %+v", got.BlueGreen)
	}
}

// The ticket authority in one walk: grant, Busy while in flight, Skipped
// inside the per-cluster interval, Skipped inside the global gap across
// clusters, and grants again once both have elapsed.
func TestRDSTicketsGrantBusySkip(t *testing.T) {
	now := time.Unix(1752300000, 0)
	tickets := &RDSTickets{Now: func() time.Time { return now }}

	release, outcome := tickets.TryAcquire("c1", time.Minute)
	if outcome != "" || release == nil {
		t.Fatalf("first ask must be granted, got %q", outcome)
	}
	if _, outcome = tickets.TryAcquire("c1", time.Minute); outcome != RDSOutcomeBusy {
		t.Fatalf("in-flight ask must be Busy, got %q", outcome)
	}
	release()
	if _, outcome = tickets.TryAcquire("c1", time.Minute); outcome != RDSOutcomeSkipped {
		t.Fatalf("ask inside the minimum interval must be Skipped, got %q", outcome)
	}

	now = now.Add(50 * time.Millisecond)
	if _, outcome = tickets.TryAcquire("c2", time.Minute); outcome != RDSOutcomeSkipped {
		t.Fatalf("another cluster inside the global gap must be Skipped, got %q", outcome)
	}
	now = now.Add(time.Second / DefaultRDSRatePerSecond)
	release, outcome = tickets.TryAcquire("c2", time.Minute)
	if outcome != "" {
		t.Fatalf("another cluster past the global gap must be granted, got %q", outcome)
	}
	release()

	now = now.Add(time.Minute)
	if release, outcome = tickets.TryAcquire("c1", time.Minute); outcome != "" {
		t.Fatalf("ask past the minimum interval must be granted, got %q", outcome)
	} else {
		release()
	}
}

func TestRDSTicketsBatchIsolatesBusyClusters(t *testing.T) {
	now := time.Unix(1752300000, 0)
	tickets := &RDSTickets{Now: func() time.Time { return now }}
	busyRelease, outcome := tickets.TryAcquire("busy", time.Minute)
	if outcome != "" {
		t.Fatalf("busy seed grant = %q", outcome)
	}
	now = now.Add(time.Second / DefaultRDSRatePerSecond)
	release, granted, denied := tickets.TryAcquireBatch([]string{"busy", "free"}, 1)
	if len(granted) != 1 || granted[0] != "free" || denied["busy"] != RDSOutcomeBusy || release == nil {
		t.Fatalf("batch grant isolation = granted=%v denied=%v", granted, denied)
	}
	release()
	busyRelease()
}

func TestRDSTicketsBatchChargesMaximumCallCost(t *testing.T) {
	now := time.Unix(1752300000, 0)
	tickets := &RDSTickets{Now: func() time.Time { return now }}
	release, granted, denied := tickets.TryAcquireBatch([]string{"c1"}, 5)
	if len(granted) != 1 || len(denied) != 0 {
		t.Fatalf("cost seed grant = granted=%v denied=%v", granted, denied)
	}
	release()
	now = now.Add(4 * time.Second / DefaultRDSRatePerSecond)
	if release, granted, denied = tickets.TryAcquireBatch([]string{"c2"}, 1); release == nil || len(granted) != 0 || denied["c2"] != RDSOutcomeSkipped {
		t.Fatalf("cost budget must cover five API calls: granted=%v denied=%v", granted, denied)
	}
	now = now.Add(time.Second / DefaultRDSRatePerSecond)
	if release, granted, denied = tickets.TryAcquireBatch([]string{"c2"}, 1); release == nil || len(granted) != 1 || len(denied) != 0 {
		t.Fatalf("cost budget should expire after five call gaps: granted=%v denied=%v", granted, denied)
	}
	release()
}

func TestRDSObserveMapsControlPlaneFacts(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{
		clusters: map[string]rdstypes.DBCluster{
			"pg-poc": {
				DBClusterArn: aws.String("arn:aws:rds:r:1:cluster:pg-poc"),
				DBClusterMembers: []rdstypes.DBClusterMember{
					{DBInstanceIdentifier: aws.String("db-0"), IsClusterWriter: aws.Bool(false)},
					{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)},
				},
			},
			"pg-poc-green": {
				DBClusterMembers: []rdstypes.DBClusterMember{
					{DBInstanceIdentifier: aws.String("db-1-green"), IsClusterWriter: aws.Bool(true)},
				},
			},
		},
		instances: []rdstypes.DBInstance{
			{
				DBInstanceIdentifier: aws.String("db-1"),
				DBInstanceStatus:     aws.String("available"),
				AvailabilityZone:     aws.String("ap-northeast-2a"),
				DbiResourceId:        aws.String("db-RES1"),
				Endpoint:             &rdstypes.Endpoint{Address: aws.String("db-1.x.rds"), Port: aws.Int32(5432)},
			},
			{
				DBInstanceIdentifier: aws.String("db-0"),
				DBInstanceStatus:     aws.String("deleting"),
				DbiResourceId:        aws.String("db-RES0"),
			},
		},
		blueGreenBySide: map[string][]rdstypes.BlueGreenDeployment{
			"source": {{
				Status: aws.String("SWITCHOVER_IN_PROGRESS"),
				Target: aws.String("arn:aws:rds:r:1:cluster:pg-poc-green"),
				SwitchoverDetails: []rdstypes.SwitchoverDetail{
					{SourceMember: aws.String("arn:aws:rds:r:1:cluster:pg-poc"), TargetMember: aws.String("arn:aws:rds:r:1:cluster:pg-poc-green")},
					{SourceMember: aws.String("arn:aws:rds:r:1:db:db-1"), TargetMember: aws.String("arn:aws:rds:r:1:db:db-1-green")},
				},
			}},
		},
	}
	observation := rdsTestDiscovery(api, func() time.Time { return now }).ObservePeriodic(context.Background(), rdsTestResource())

	if observation.Outcome != RDSOutcomeSuccess || observation.Err != "" {
		t.Fatalf("outcome = %q err = %q", observation.Outcome, observation.Err)
	}
	if observation.Writer != "db-1" {
		t.Fatalf("writer = %q", observation.Writer)
	}
	if got := observation.Instances["db-1"]; got.DBI != "db-RES1" || got.Endpoint != "db-1.x.rds" || got.Port != 5432 || got.AZ != "ap-northeast-2a" || got.Status != "available" {
		t.Fatalf("db-1 facts = %+v", got)
	}
	if got := observation.Instances["db-0"]; got.Status != "deleting" || got.DBI != "db-RES0" {
		t.Fatalf("db-0 facts = %+v", got)
	}
	bg := observation.BlueGreen
	if !bg.Exists || bg.Status != "SWITCHOVER_IN_PROGRESS" {
		t.Fatalf("blue/green view = %+v", bg)
	}
	if bg.TargetWriter != "db-1-green" {
		t.Fatalf("target writer = %q", bg.TargetWriter)
	}
	if observation.ObservedAt.IsZero() {
		t.Fatalf("a granted observation must stamp its time")
	}
}

// A denied ticket is a fact, never an API call: Skipped inside the
// minimum interval, Busy while another call for the cluster is in flight.
func TestRDSObserveDeniedTicketIsAFact(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })

	release, _ := discovery.Tickets.TryAcquire("pg-poc", time.Minute)
	if got := discovery.ObservePeriodic(context.Background(), rdsTestResource()); got.Outcome != RDSOutcomeBusy {
		t.Fatalf("in-flight cluster must observe Busy, got %q", got.Outcome)
	}
	release()
	if got := discovery.ObservePeriodic(context.Background(), rdsTestResource()); got.Outcome != RDSOutcomeSkipped {
		t.Fatalf("inside the minimum interval must observe Skipped, got %q", got.Outcome)
	}
	if api.calls != 0 {
		t.Fatalf("a denied ticket must never reach the API, saw %d calls", api.calls)
	}
}

func TestRDSObserveAPIErrorIsAFact(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{err: errors.New("throttled")}
	got := rdsTestDiscovery(api, func() time.Time { return now }).ObservePeriodic(context.Background(), rdsTestResource())
	if got.Outcome != RDSOutcomeFailed || got.Err == "" {
		t.Fatalf("an API error must land as Failed with its text, got %+v", got)
	}
	if got.Writer != "" || len(got.Instances) != 0 {
		t.Fatalf("a failed observation must carry no facts: %+v", got)
	}
}

func TestRDSObserveTimeoutIsAFact(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{block: true}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	discovery.Timeout = 30 * time.Millisecond
	got := discovery.ObservePeriodic(context.Background(), rdsTestResource())
	if got.Outcome != RDSOutcomeTimeout {
		t.Fatalf("a deadline hit must land as Timeout, got %+v", got)
	}
}

func TestRDSObserveImmediateUsesItsOwnTimeout(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{block: true}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	discovery.Timeout = time.Second
	discovery.ImmediateTimeout = 30 * time.Millisecond

	started := time.Now()
	got := discovery.ObserveImmediate(context.Background(), rdsTestResource(), RDSImmediateCore)
	if got.Outcome != RDSOutcomeTimeout {
		t.Fatalf("an immediate deadline hit must land as Timeout, got %+v", got)
	}
	if elapsed := time.Since(started); elapsed >= discovery.Timeout {
		t.Fatalf("immediate observation used periodic timeout: elapsed=%v periodic=%v", elapsed, discovery.Timeout)
	}
}

func TestRDSObserveUsesOperatorRegion(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{clusters: map[string]rdstypes.DBCluster{"pg-poc": {}}}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	discovery.Region = "ap-northeast-2"
	var gotRegion string
	discovery.NewAPI = func(_ context.Context, region string) (RDSAPI, error) {
		gotRegion = region
		return api, nil
	}

	if got := discovery.ObservePeriodic(context.Background(), rdsTestResource()); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("operator-configured observation = %+v", got)
	}
	if gotRegion != "ap-northeast-2" {
		t.Fatalf("RDS client region = %q, want operator region", gotRegion)
	}
}

// The two per-cluster floors: the steady refresh interval gates normal
// passes, and an open blue/green window (a durable coordinate fact on
// status) switches the ask to the shorter immediate floor on the same ticket
// authority.
func TestRDSObserveImmediateFloorWhileWindowOpen(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{
		clusters: map[string]rdstypes.DBCluster{"pg-poc": {
			DBClusterMembers: []rdstypes.DBClusterMember{
				{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)},
			},
		}},
	}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	cr := rdsTestResource()

	if got := discovery.ObservePeriodic(context.Background(), cr); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("first observation must be granted: %+v", got)
	}

	now = now.Add(5 * time.Second)
	if got := discovery.ObservePeriodic(context.Background(), cr); got.Outcome != RDSOutcomeSkipped {
		t.Fatalf("five seconds is inside the steady refresh interval: %q", got.Outcome)
	}

	cr.Status.BlueGreen.Source = "db-1.example"
	if got := discovery.ObserveImmediate(context.Background(), cr, RDSImmediateBlueGreen); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("an open window must apply the immediate floor: %+v", got)
	}
}

func TestRDSObserveImmediateUsesRequestedScope(t *testing.T) {
	now := time.Unix(1752300000, 0)
	newAPI := func() *batchRDSAPI {
		return &batchRDSAPI{clusters: []rdstypes.DBCluster{{
			DBClusterIdentifier: aws.String("pg-poc"),
			DBClusterArn:        aws.String("arn:aws:rds:ap-northeast-2:123456789012:cluster:pg-poc"),
			DBClusterMembers: []rdstypes.DBClusterMember{{
				DBInstanceIdentifier: aws.String("db-1"),
				IsClusterWriter:      aws.Bool(true),
			}},
		}}, instances: []rdstypes.DBInstance{{DBInstanceIdentifier: aws.String("db-1")}}}
	}

	coreAPI := newAPI()
	if got := rdsTestDiscovery(coreAPI, func() time.Time { return now }).ObserveImmediate(
		context.Background(), rdsTestResource(), RDSImmediateCore,
	); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("core immediate observation = %+v", got)
	}
	if coreAPI.blueGreenCalls != 0 || coreAPI.clusterCalls != 1 || coreAPI.instanceCalls != 1 {
		t.Fatalf("core immediate API calls = cluster:%d instance:%d bluegreen:%d", coreAPI.clusterCalls, coreAPI.instanceCalls, coreAPI.blueGreenCalls)
	}

	blueGreenAPI := newAPI()
	if got := rdsTestDiscovery(blueGreenAPI, func() time.Time { return now }).ObserveImmediate(
		context.Background(), rdsTestResource(), RDSImmediateBlueGreen,
	); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("blue/green immediate observation = %+v", got)
	}
	if blueGreenAPI.blueGreenCalls != 2 || blueGreenAPI.clusterCalls != 1 || blueGreenAPI.instanceCalls != 1 {
		t.Fatalf("blue/green immediate API calls = cluster:%d instance:%d bluegreen:%d", blueGreenAPI.clusterCalls, blueGreenAPI.instanceCalls, blueGreenAPI.blueGreenCalls)
	}
}

func TestRDSObserveCoreImmediateUsesImmediateRate(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{clusters: map[string]rdstypes.DBCluster{"pg-poc": {
		DBClusterMembers: []rdstypes.DBClusterMember{{
			DBInstanceIdentifier: aws.String("db-1"),
			IsClusterWriter:      aws.Bool(true),
		}},
	}}}
	discovery := rdsTestDiscovery(api, func() time.Time { return now })
	discovery.ImmediatePerSecond = 2
	cr := rdsTestResource()

	if got := discovery.ObservePeriodic(context.Background(), cr); got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("first observation must be granted: %+v", got)
	}
	now = now.Add(499 * time.Millisecond)
	if got := discovery.ObserveImmediate(context.Background(), cr, RDSImmediateCore); got.Outcome != RDSOutcomeSkipped {
		t.Fatalf("a second immediate inside the 500ms rate gap must be skipped: %+v", got)
	}
	now = now.Add(time.Millisecond)
	got := discovery.ObserveImmediate(context.Background(), cr, RDSImmediateCore)
	if got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("core immediate must use the immediate floor: %+v", got)
	}
	if got.BlueGreen.Checked {
		t.Fatalf("core immediate must not run a Blue/Green describe: %+v", got.BlueGreen)
	}
}

// scriptedMonitor answers Check from a canned table and records what it
// was asked to dial — the two-step green probe harness.
type scriptedMonitor struct {
	NoopProbeMaintenance
	mu      sync.Mutex
	answers map[string]HostCheck // keyed by dialed endpoint
	dialed  [][]string
}

// holdingGreenMonitor blocks every round except the committed Green writer
// active IP, making tail-probe latency observable without sleeping in code.
type holdingGreenMonitor struct {
	NoopProbeMaintenance
	writerIP string
	release  <-chan struct{}
	mu       sync.Mutex
	calls    []map[string]string
}

func (m *holdingGreenMonitor) Check(_ context.Context, _ *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation {
	copyEndpoints := copyStringMap(endpoints)
	m.mu.Lock()
	m.calls = append(m.calls, copyEndpoints)
	m.mu.Unlock()
	if len(endpoints) == 1 && endpoints["green-writer"] == m.writerIP {
		return MonitorObservation{Ran: true, Hosts: map[string]HostCheck{
			"green-writer": {
				Reachable: true, Identity: "green-writer", Address: m.writerIP,
				Port: port, AddressVerified: true,
			},
		}}
	}
	<-m.release
	return MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
}

// Holding needs only the committed writer's active IP to release RESUME. Slow
// reader, candidate, DNS, and discovered-IP rounds move to the next fast pass.
func TestObserveHoldingReturnsAfterWritableCommittedWriter(t *testing.T) {
	release := make(chan struct{})
	monitor := &holdingGreenMonitor{writerIP: "10.0.0.42", release: release}
	cr := rdsTestResource()
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenHolding
	cr.Status.BlueGreen.Source = "db-1.example"
	cr.Status.BlueGreen.CommittedCoordinate = "10.0.0.42"
	setTargetDiscoveryCheckpoint(cr, "green-writer", []string{"green-reader"}, map[string]string{
		"green-writer": "green-writer.example",
		"green-reader": "green-reader.example",
	})
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "green-writer", Endpoint: "green-writer.example", Port: 5432,
		Address: "10.0.0.42", ActiveCoordinate: "10.0.0.42",
		CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
	})
	cr.Status.BlueGreen.Coordinates.Members = append(cr.Status.BlueGreen.Coordinates.Members,
		v1alpha1.BlueGreenMemberCoordinateStatus{
			DeploymentIdentifier: cr.Status.BlueGreen.DeploymentIdentifier,
			Lane:                 v1alpha1.BlueGreenLaneTarget, ObservedLabel: "green-reader",
			Endpoint: "green-reader.example", Port: 5432, Address: "10.0.0.43",
			ActiveCoordinate: "10.0.0.43", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
		})

	done := make(chan greenProbeResult, 1)
	go func() {
		plan := planGreenProbes(cr, MonitorScopeFull)
		plan.first = "green-writer"
		done <- (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, plan)
	}()
	select {
	case result := <-done:
		if !result.Monitor.Hosts["green-writer"].Reachable || result.Coordinates.Ran {
			t.Fatalf("active-only result must carry writer reachability without coordinate observations: %+v", result)
		}
		monitor.mu.Lock()
		defer monitor.mu.Unlock()
		if len(monitor.calls) != 1 || !reflect.DeepEqual(monitor.calls[0], map[string]string{"green-writer": "10.0.0.42"}) {
			t.Fatalf("writable committed writer must skip the Green tail: %v", monitor.calls)
		}
	case <-time.After(100 * time.Millisecond):
		close(release)
		<-done
		t.Fatal("a writable committed writer was blocked by the remaining Green probe rounds")
	}
}

// A non-writable committed writer cannot use the fast exit. The existing
// candidate and DNS rounds must still run so a real Green failover can resolve.
func TestObserveHoldingContinuesAfterNonWritableCommittedWriter(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"10.0.0.42": {
			Reachable: true, ReadOnly: true, InRecovery: true, Identity: "green-writer",
			Address: "10.0.0.42", Port: 5432,
		},
		"10.0.0.99": {
			Reachable: true, Identity: "green-writer", Address: "10.0.0.99", Port: 5432,
		},
		"green-writer.example": {
			Reachable: true, Identity: "green-writer", Address: "10.0.0.99", Port: 5432,
		},
	}}
	cr := rdsTestResource()
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenHolding
	cr.Status.BlueGreen.Source = "db-1.example"
	cr.Status.BlueGreen.CommittedCoordinate = "10.0.0.42"
	setTargetDiscoveryCheckpoint(cr, "green-writer", nil, map[string]string{
		"green-writer": "green-writer.example",
	})
	firstSeen := metav1.NewTime(time.Unix(1752300000, 0))
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "green-writer", Endpoint: "green-writer.example", Port: 5432,
		Address: "10.0.0.42", ActiveCoordinate: "10.0.0.42",
		CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
		Candidate: &v1alpha1.BlueGreenCoordinateCandidateStatus{
			ObservedLabel: "green-writer", Endpoint: "green-writer.example",
			Address: "10.0.0.99", Port: 5432, FirstObservedAt: firstSeen,
		},
	})

	result := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	member := result.Coordinates.Hosts["green-writer"]
	if !result.Coordinates.Ran || !member.Active.Checked || !member.Candidate.Checked || !member.Candidate.Check.Reachable {
		t.Fatalf("a non-writable active writer must continue through the existing candidate rounds: %+v", result)
	}
	if len(monitor.dialed) < 2 {
		t.Fatalf("a non-writable active writer skipped the Green tail: %v", monitor.dialed)
	}
}

func setTargetDiscoveryCheckpoint(cr *v1alpha1.PgBouncerAurora, writer string, readers []string, endpoints map[string]string) {
	observedAt := metav1.NewTime(time.Unix(1752300000, 0))
	cr.Status.BlueGreen.DeploymentIdentifier = "bgd-probe-1"
	cr.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: "bgd-probe-1",
		Writer:               writer,
		Readers:              append([]string(nil), readers...),
		Endpoints:            copyStringMap(endpoints),
		Port:                 5432,
		ObservedAt:           &observedAt,
	}
}

func (m *scriptedMonitor) Check(_ context.Context, _ *v1alpha1.PgBouncerAurora, endpoints map[string]string, _ int32) MonitorObservation {
	var asked []string
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	for name, endpoint := range endpoints {
		asked = append(asked, endpoint)
		if check, ok := m.answers[endpoint]; ok {
			out.Hosts[name] = check
		} else {
			out.Hosts[name] = HostCheck{Err: "no route"}
		}
	}
	m.mu.Lock()
	m.dialed = append(m.dialed, asked)
	m.mu.Unlock()
	return out
}

func TestObserveGreenProbeUsesDurableDirectIPOnly(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"10.0.0.42": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.42", Port: 5432},
	}}
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "g-1", Endpoint: "g-1.example", Port: 5432, Address: "10.0.0.42",
		ActiveCoordinate: "10.0.0.42", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
	})

	got := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	if check := got.Monitor.Hosts["g-1"]; !check.Reachable || !check.AddressVerified {
		t.Fatalf("the durable direct IP must remain the verified active coordinate: %+v", check)
	}
	if len(monitor.dialed) != 1 || !reflect.DeepEqual(monitor.dialed[0], []string{"10.0.0.42"}) {
		t.Fatalf("steady direct-IP probing must not redial DNS: %v", monitor.dialed)
	}
}

// setDurableTargetCoordinate seeds one target-lane coordinate on the current
// reducer state so a probe reuses its verified IP the same way production does.
func setDurableTargetCoordinate(cr *v1alpha1.PgBouncerAurora, member v1alpha1.BlueGreenMemberCoordinateStatus) {
	member.DeploymentIdentifier = cr.Status.BlueGreen.DeploymentIdentifier
	member.Lane = v1alpha1.BlueGreenLaneTarget
	cr.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{
		Members: []v1alpha1.BlueGreenMemberCoordinateStatus{member},
	}
}

func TestObserveGreenProbeUsesDurableDNSFallbackOnly(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"g-1.example": {Reachable: true, ReadOnly: true, InRecovery: true, Address: "10.0.0.99"},
	}}
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "g-1", Endpoint: "g-1.example", Port: 5432, Address: "10.0.0.42",
		ActiveCoordinate: "g-1.example", CoordinatePhase: v1alpha1.BlueGreenCoordinateDNSFallback,
	})

	got := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	// The DNS name answers but the revealed IP (10.0.0.99) does not respond to a
	// direct dial, so the member stays reachable on DNS fallback and does not
	// promote to a verified IP. It probes DNS, then attempts the revealed IP as
	// a recovery check — a member on DNS fallback keeps trying to regain direct
	// IP each pass.
	if check := got.Monitor.Hosts["g-1"]; !check.Reachable || check.AddressVerified {
		t.Fatalf("DNS fallback must stay reachable without promoting the observed IP: %+v", check)
	}
	if len(monitor.dialed) != 2 || !reflect.DeepEqual(monitor.dialed[0], []string{"g-1.example"}) ||
		!reflect.DeepEqual(monitor.dialed[1], []string{"10.0.0.99"}) {
		t.Fatalf("DNS fallback probes DNS then verifies the revealed IP for recovery: %v", monitor.dialed)
	}
}

func TestObserveGreenProbeKeepsVerifiedCoordinateAcrossRDSDBIChange(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"10.0.0.42": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.42", Port: 5432},
	}}
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	cr.Status.RDS.BlueGreen.DeploymentIdentifier = "bgd-probe-1"
	cr.Status.RDS.BlueGreen.TargetInventory = map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{"g-1": {DBI: "db-NEW"}}
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "g-1", Endpoint: "g-1.example", Port: 5432, Address: "10.0.0.42",
		ActiveCoordinate: "10.0.0.42", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
	})
	got := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	if check := got.Monitor.Hosts["g-1"]; !check.AddressVerified || check.Address != "10.0.0.42" {
		t.Fatalf("RDS DBI metadata must not reset the SQL coordinate: %+v", check)
	}
	if len(monitor.dialed) != 1 || !reflect.DeepEqual(monitor.dialed[0], []string{"10.0.0.42"}) {
		t.Fatalf("RDS DBI change must keep one direct-IP probe: %v", monitor.dialed)
	}
}

func TestObserveGreenProbeKeepsActiveAndCandidateFactsSeparate(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"10.0.0.42":   {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.42", Port: 5432},
		"10.0.0.99":   {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.99", Port: 5432},
		"g-1.example": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.42", Port: 5432},
	}}
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	firstSeen := metav1.NewTime(time.Unix(1752300000, 0))
	cr.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
		DeploymentIdentifier: "bgd-probe-1",
		Lane:                 v1alpha1.BlueGreenLaneTarget,
		ObservedLabel:        "g-1",
		Endpoint:             "g-1.example",
		Address:              "10.0.0.42",
		Port:                 5432,
		ActiveCoordinate:     "10.0.0.42",
		CoordinatePhase:      v1alpha1.BlueGreenCoordinateIPVerified,
		Candidate: &v1alpha1.BlueGreenCoordinateCandidateStatus{
			ObservedLabel:   "g-1",
			Endpoint:        "g-1.example",
			Address:         "10.0.0.99",
			Port:            5432,
			FirstObservedAt: firstSeen,
		},
	}}}

	got := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	member := got.Coordinates.Hosts["g-1"]
	if !member.Active.Checked || !member.Active.Check.Reachable || member.Active.Dialed != "10.0.0.42" {
		t.Fatalf("active probe fact missing: %+v", member.Active)
	}
	if !member.Candidate.Checked || !member.Candidate.Check.Reachable || member.Candidate.Dialed != "10.0.0.99" {
		t.Fatalf("candidate probe fact missing: %+v", member.Candidate)
	}
	if !member.DNS.Checked || !member.Discovered.Checked || member.Discovered.Dialed != "10.0.0.42" {
		t.Fatalf("candidate overlap must retain the DNS-selected coordinate fact: %+v", member)
	}
	if check := got.Monitor.Hosts["g-1"]; check.Address != "10.0.0.42" {
		t.Fatalf("compatibility monitor must continue to prefer the committed active coordinate: %+v", check)
	}
	if len(monitor.dialed) != 3 {
		t.Fatalf("active, candidate, and DNS proposal must each be checked once: %v", monitor.dialed)
	}
}

func TestObserveGreenProbeRejectsMismatchedDirectCoordinate(t *testing.T) {
	monitor := &scriptedMonitor{answers: map[string]HostCheck{
		"10.0.0.42":   {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "another-member", Address: "10.0.0.42", Port: 5432},
		"g-1.example": {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.43", Port: 5432},
		"10.0.0.43":   {Reachable: true, ReadOnly: true, InRecovery: true, Identity: "g-1", Address: "10.0.0.43", Port: 5432},
	}}
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	cr.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{{
		DeploymentIdentifier: "bgd-probe-1",
		Lane:                 v1alpha1.BlueGreenLaneTarget,
		ObservedLabel:        "g-1",
		Endpoint:             "g-1.example",
		Address:              "10.0.0.42",
		Port:                 5432,
		ActiveCoordinate:     "10.0.0.42",
		CoordinatePhase:      v1alpha1.BlueGreenCoordinateIPVerified,
	}}}

	got := (Observer{Hosts: monitor}).probeGreen(context.Background(), cr, planGreenProbes(cr, MonitorScopeFull))
	member := got.Coordinates.Hosts["g-1"]
	if member.Active.Check.AddressVerified {
		t.Fatalf("a direct dial that reports another address must not verify the active coordinate: %+v", member.Active)
	}
	if !member.Discovered.Check.AddressVerified || member.Discovered.Check.Address != "10.0.0.43" {
		t.Fatalf("DNS-discovered replacement must be independently verified: %+v", member.Discovered)
	}
	if check := got.Monitor.Hosts["g-1"]; !check.AddressVerified || check.Address != "10.0.0.43" {
		t.Fatalf("the merged compatibility check must expose the verified replacement: %+v", check)
	}
}

func TestPlanGreenProbesPreservesVerifiedCoordinateForSameSQLIdentity(t *testing.T) {
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-writer", nil, map[string]string{"g-writer": "g-writer.example"})
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "g-writer", Endpoint: "g-writer.example", Port: 5432, Address: "10.0.0.42",
		ActiveCoordinate: "10.0.0.42", CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
	})
	plan := planGreenProbes(cr, MonitorScopeFull)
	if plan.probes["g-writer"].ip != "10.0.0.42" || plan.probes["g-writer"].dns != "g-writer.example" {
		t.Fatalf("a verified coordinate must keep its cached IP alongside the DNS endpoint: %+v", plan)
	}
}

func TestPlanGreenProbesIncludesAllTargetMembersInFastPass(t *testing.T) {
	cr := rdsTestResource()
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenConfirmed
	setTargetDiscoveryCheckpoint(cr, "g-writer", []string{"g-reader"}, map[string]string{
		"g-writer": "g-writer.example",
		"g-reader": "g-reader.example",
	})

	fast := planGreenProbes(cr, MonitorScopeTargetsOnly)
	if len(fast.probes) != 2 || fast.probes["g-writer"].dns != "g-writer.example" || fast.probes["g-reader"].dns != "g-reader.example" {
		t.Fatalf("fast pass must probe target writer and readers: %+v", fast.probes)
	}
	normal := planGreenProbes(cr, MonitorScopeFull)
	if len(normal.probes) != 2 || normal.probes["g-reader"].dns != "g-reader.example" {
		t.Fatalf("normal pass must retain target reader health cadence: %+v", normal.probes)
	}
}

func TestPlanGreenProbesKeepsOmittedMemberObserved(t *testing.T) {
	cr := rdsTestResource()
	setTargetDiscoveryCheckpoint(cr, "g-writer", nil, map[string]string{"g-writer": "g-writer.example"})
	cr.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
		{
			DeploymentIdentifier: "bgd-probe-1",
			Lane:                 v1alpha1.BlueGreenLaneTarget,
			ObservedLabel:        "g-reader",
			Endpoint:             "g-reader.example",
			Address:              "10.0.0.42",
			Port:                 5432,
			ActiveCoordinate:     "10.0.0.42",
			CoordinatePhase:      v1alpha1.BlueGreenCoordinateIPVerified,
		},
	}}

	// A live SQL omission never drops the probe target: health, not the
	// discovery listing, decides the member's fate.
	plan := planGreenProbes(cr, MonitorScopeFull)
	reader, found := plan.probes["g-reader"]
	if !found || reader.ip != "10.0.0.42" || reader.dns != "g-reader.example" {
		t.Fatalf("omitted member must retain direct and DNS probes: %+v", plan.probes)
	}
}

func TestPlanGreenProbesUsesTargetSQLMembersInsteadOfRDSInventory(t *testing.T) {
	observedAt := metav1.NewTime(time.Unix(1752300000, 0))
	cr := rdsTestResource()
	cr.Status.BlueGreen.DeploymentIdentifier = "bgd-sql-1"
	cr.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: "bgd-sql-1",
		Writer:               "g-sql-writer",
		Readers:              []string{"g-sql-reader"},
		Endpoints: map[string]string{
			"g-sql-writer": "g-sql-writer.example",
			"g-sql-reader": "g-sql-reader.example",
		},
		Port:       5432,
		ObservedAt: &observedAt,
	}
	cr.Status.RDS.BlueGreen.DeploymentIdentifier = "bgd-sql-1"
	cr.Status.RDS.BlueGreen.TargetInventory = map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{"g-rds-only": {Status: "available"}}

	plan := planGreenProbes(cr, MonitorScopeFull)
	if len(plan.probes) != 2 || plan.probes["g-sql-writer"].dns != "g-sql-writer.example" || plan.probes["g-sql-reader"].dns != "g-sql-reader.example" {
		t.Fatalf("target SQL members must own the probe set: %+v", plan.probes)
	}
	if _, found := plan.probes["g-rds-only"]; found {
		t.Fatalf("RDS-only member entered the probe set: %+v", plan.probes)
	}
}

func TestPlanGreenProbesUsesAllTargetSQLMembersForFastScope(t *testing.T) {
	observedAt := metav1.NewTime(time.Unix(1752300000, 0))
	cr := rdsTestResource()
	cr.Status.BlueGreen.DeploymentIdentifier = "bgd-sql-1"
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenConfirmed
	cr.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
		DeploymentIdentifier: "bgd-sql-1",
		Writer:               "g-sql-writer",
		Readers:              []string{"g-rds-writer"},
		Endpoints: map[string]string{
			"g-sql-writer": "g-sql-writer.example",
			"g-rds-writer": "g-rds-writer.example",
		},
		Port:       5432,
		ObservedAt: &observedAt,
	}
	cr.Status.RDS.BlueGreen.DeploymentIdentifier = "bgd-sql-1"
	cr.Status.RDS.BlueGreen.TargetInventory = map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{"g-rds-writer": {Status: "available"}}

	plan := planGreenProbes(cr, MonitorScopeTargetsOnly)
	if len(plan.probes) != 2 || plan.probes["g-sql-writer"].dns != "g-sql-writer.example" || plan.probes["g-rds-writer"].dns != "g-rds-writer.example" {
		t.Fatalf("fast probe must follow every target SQL member: %+v", plan.probes)
	}
}

// rdsGreenView wraps a static green view as a window RDS observer.
type staticRDS struct{ observation RDSObservation }

func (s staticRDS) ObserveImmediate(context.Context, *v1alpha1.PgBouncerAurora, RDSImmediateScope) RDSObservation {
	return s.observation
}

type countingWindowRDS struct {
	observation RDSObservation
	calls       int
}

func (r *countingWindowRDS) ObserveImmediate(context.Context, *v1alpha1.PgBouncerAurora, RDSImmediateScope) RDSObservation {
	r.calls++
	return r.observation
}

type blockingWindowRDS struct {
	started chan struct{}
	release <-chan struct{}
}

func (r blockingWindowRDS) ObserveImmediate(context.Context, *v1alpha1.PgBouncerAurora, RDSImmediateScope) RDSObservation {
	close(r.started)
	<-r.release
	return RDSObservation{Outcome: RDSOutcomeTimeout, Immediate: true}
}

type signalingGreenMonitor struct {
	NoopProbeMaintenance
	started chan struct{}
	once    sync.Once
}

func (m *signalingGreenMonitor) Check(_ context.Context, _ *v1alpha1.PgBouncerAurora, endpoints map[string]string, _ int32) MonitorObservation {
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	for name, endpoint := range endpoints {
		check := HostCheck{Reachable: true}
		if name == "g-1" {
			m.once.Do(func() { close(m.started) })
			check.Address = "10.0.0.42"
			if endpoint == "10.0.0.42" {
				check.AddressVerified = true
			}
		}
		out.Hosts[name] = check
	}
	return out
}

func TestObserveStartsGreenProbeBeforeImmediateReturns(t *testing.T) {
	release := make(chan struct{})
	rds := blockingWindowRDS{started: make(chan struct{}), release: release}
	cr := cachedMonitorResource()
	cr.UID = "uid-immediate-independent"
	cr.Status.BlueGreen.Source = "db-blue.example"
	setTargetDiscoveryCheckpoint(cr, "g-1", nil, map[string]string{"g-1": "g-1.example"})
	setDurableTargetCoordinate(cr, v1alpha1.BlueGreenMemberCoordinateStatus{
		ObservedLabel: "g-1", Endpoint: "g-1.example", Port: 5432,
		Address: "10.0.0.42", ActiveCoordinate: "10.0.0.42",
		CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
	})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			return HostCheck{Reachable: true, Identity: "g-1", Address: "10.0.0.42", Port: 5432}
		},
	})
	startCoordinatorTest(t, coordinator)
	observer := Observer{
		Coordinator: coordinator,
		RDS:         rds,
		Now:         func() time.Time { return time.Unix(1752300000, 0) },
	}
	snapshot, err := observer.Observe(context.Background(), cr)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	done := make(chan Snapshot, 1)
	go func() {
		updated, _ := observer.ObserveImmediate(context.Background(), cr, snapshot, RDSImmediateLaneRequest{
			ObservationLaneRequest: ObservationLaneRequest{NotBefore: snapshot.Now},
			Scope:                  RDSImmediateBlueGreen,
		})
		done <- updated
	}()

	select {
	case <-rds.started:
	case <-time.After(time.Second):
		t.Fatal("immediate RDS call did not start")
	}
	capture := waitCoordinatorCapture(t, coordinator, cr.UID, func(capture ObservationCapture) bool {
		check, _, ok := capture.DirectLevels.Projected(DirectLaneTarget, "g-1", "active")
		return ok && check.Reachable
	})
	if len(capture.DirectEdges) == 0 {
		t.Fatalf("Green sample was not captured while immediate RDS waited: %#v", capture)
	}
	close(release)
	updated := <-done
	if !updated.RDS.Immediate || updated.RDS.Outcome != RDSOutcomeTimeout {
		t.Fatalf("immediate result was not returned after release: %+v", updated.RDS)
	}
}

func TestObserveRDSWindowBoundary(t *testing.T) {
	now := time.Unix(1752300000, 0)
	fresh := metav1.NewTime(now.Add(-time.Minute))
	base := func() *v1alpha1.PgBouncerAurora {
		cr := rdsTestResource()
		cr.Status.RDS = v1alpha1.RDSCacheStatus{
			ClusterWriter: "db-cache",
			RefreshedAt:   &fresh,
			Instances: map[string]v1alpha1.RDSInstanceStatus{
				"db-cache": {Endpoint: "db-cache.periodic", Port: 5432},
			},
			BlueGreen: v1alpha1.RDSCacheBlueGreenStatus{Exists: true, Status: "SWITCHOVER_IN_PROGRESS"},
		}
		return cr
	}

	t.Run("ordinary pass reads cache without window call", func(t *testing.T) {
		rds := &countingWindowRDS{observation: RDSObservation{Outcome: RDSOutcomeSuccess, Writer: "db-live", Immediate: true}}
		observer := Observer{RDS: rds, Now: func() time.Time { return now }}
		snapshot, err := observer.Observe(context.Background(), base())
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		if rds.calls != 0 || !snapshot.RDS.FromCache || snapshot.RDS.Writer != "db-cache" {
			t.Fatalf("ordinary pass must use only status.rds: calls=%d rds=%+v", rds.calls, snapshot.RDS)
		}
	})

	t.Run("open window without one-shot trigger does not call rds", func(t *testing.T) {
		cr := base()
		cr.Status.BlueGreen.Source = "db-blue.example"
		rds := &countingWindowRDS{observation: RDSObservation{Outcome: RDSOutcomeSuccess, Immediate: true}}
		observer := Observer{
			RDS:                 rds,
			ObservationTriggers: &oneShotObservationTrigger{},
			Now:                 func() time.Time { return now },
		}
		if _, err := observer.Observe(context.Background(), cr); err != nil {
			t.Fatalf("observe: %v", err)
		}
		if rds.calls != 0 {
			t.Fatalf("an open window alone must not call immediate RDS: calls=%d", rds.calls)
		}
	})

	t.Run("one-shot trigger uses live immediate observation", func(t *testing.T) {
		cr := base()
		cr.Status.BlueGreen.Source = "db-blue.example"
		rds := &countingWindowRDS{observation: RDSObservation{
			Outcome:   RDSOutcomeSuccess,
			Immediate: true,
			Writer:    "db-live",
			BlueGreen: BlueGreenObservation{
				Checked: true, Exists: true, Status: "SWITCHOVER_IN_PROGRESS",
			},
		}}
		observer := Observer{
			RDS:               rds,
			ImmediateTriggers: &oneShotObservationTrigger{trigger: ObservationTrigger{RDSImmediate: RDSImmediateBlueGreen}},
			Now:               func() time.Time { return now },
		}
		snapshot, err := observer.Observe(context.Background(), cr)
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		snapshot, observed := observer.ObserveImmediate(context.Background(), cr, snapshot, RDSImmediateLaneRequest{})
		if !observed {
			t.Fatal("the one-shot trigger did not execute its immediate observation")
		}
		if rds.calls != 1 || snapshot.RDS.FromCache || !snapshot.RDS.Immediate || snapshot.RDS.Writer != "db-live" {
			t.Fatalf("the one-shot trigger must use the live immediate fact: calls=%d rds=%+v", rds.calls, snapshot.RDS)
		}
	})

	t.Run("open failover window does not request immediate rds", func(t *testing.T) {
		cr := base()
		cr.Status.Failover.OldWriter = "db-old"
		rds := &countingWindowRDS{observation: RDSObservation{Outcome: RDSOutcomeSkipped, Immediate: true}}
		observer := Observer{RDS: rds, Now: func() time.Time { return now }}
		snapshot, err := observer.Observe(context.Background(), cr)
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		if rds.calls != 0 || !snapshot.RDS.FromCache || snapshot.RDS.Writer != "db-cache" {
			t.Fatalf("failover must use SQL/monitor plus the ordinary RDS cache without an immediate call: calls=%d rds=%+v", rds.calls, snapshot.RDS)
		}
	})
}

func rdsGreenView(*fakeRDSAPI) ImmediateRDSObserver {
	return staticRDS{observation: RDSObservation{
		Outcome: RDSOutcomeSuccess,
		BlueGreen: BlueGreenObservation{
			Checked: true, Exists: true, Status: "SWITCHOVER_IN_PROGRESS",
			TargetWriter: "g-1",
			TargetMembers: map[string]RDSInstance{
				"g-1": {Endpoint: "g-1.example", Port: 5432},
				"g-2": {Endpoint: "g-2.example", Port: 5432},
			},
		},
	}}
}

type readerAdmissionRDS struct {
	admission      RDSObservation
	admissionCalls int
}

func (r *readerAdmissionRDS) ObserveImmediate(context.Context, *v1alpha1.PgBouncerAurora, RDSImmediateScope) RDSObservation {
	r.admissionCalls++
	return r.admission
}

type readerAdmissionSQL struct{ noopMetadataDiscovery }

func (readerAdmissionSQL) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	return DiscoveryObservation{
		Ran:       true,
		Writer:    "db-1",
		Readers:   []string{"db-0", "db-2"},
		Endpoints: map[string]string{"db-0": "db-0.example", "db-2": "db-2.example"},
		Port:      5432,
	}
}

type readerAdmissionMonitor struct{ NoopProbeMaintenance }

func (readerAdmissionMonitor) Check(context.Context, *v1alpha1.PgBouncerAurora, map[string]string, int32) MonitorObservation {
	return MonitorObservation{Ran: true, Hosts: map[string]HostCheck{
		"db-0": {Reachable: true, ReadOnly: true},
		"db-2": {Reachable: true, ReadOnly: true},
	}}
}

func newReaderAdmissionObserver(t *testing.T, rds ImmediateRDSObserver, now time.Time) (Observer, *v1alpha1.PgBouncerAurora) {
	t.Helper()
	cr := rdsTestResource()
	cr.Name = "sample"
	cr.Namespace = "default"
	cr.UID = "uid-reader-admission"
	cr.Spec.Discovery.EndpointDomain = "example"
	cr.Spec.Discovery.Port = 5432
	observedAt := metav1.NewTime(now.Add(-time.Second))
	cr.Status.Topology.Writer = "db-1"
	cr.Status.Topology.Readers = []string{"db-0"}
	cr.Status.Topology.PendingReaders = map[string]metav1.Time{"db-2": observedAt}
	cr.Status.Topology.LastDiscovery = v1alpha1.DiscoveryStatus{
		Writer: "db-1", Readers: []string{"db-0", "db-2"},
		Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"},
		Port:      5432, ObservedAt: &observedAt,
	}
	desired, err := contract.EncodeDesired(contract.Desired{
		DesiredGeneration: 1,
		Role:              contract.RoleReader,
		BackendHosts:      []string{"db-0.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
	})
	if err != nil {
		t.Fatalf("encode published reader: %v", err)
	}
	scheme := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: cr.Namespace, Name: cr.Name + "-reader"},
		Data:       map[string]string{contract.DesiredKey: string(desired)},
	}).Build()
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 3,
		SQLWorkers:    1,
		Clock:         func() time.Time { return now },
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			return HostCheck{
				Reachable: true, ReadOnly: subscription.Key.Member != "db-1",
				Identity: subscription.Key.Member, Address: subscription.Endpoint, Port: subscription.Port,
			}
		},
		SourceDiscoveryExecutor: func(ctx context.Context, resource *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			return (readerAdmissionSQL{}).Discover(ctx, resource)
		},
	})
	startCoordinatorTest(t, coordinator)
	observer := Observer{
		Client: client, Coordinator: coordinator, RDS: rds,
		Now: func() time.Time { return now },
	}
	plan := observer.buildObservationPlan(cr, now)
	if !plan.SourceDiscovery || len(plan.Direct) == 0 {
		t.Fatalf("reader admission coordinator plan is incomplete: %#v", plan)
	}
	if _, err := observer.Observe(context.Background(), cr); err != nil {
		t.Fatalf("prime reader admission coordinator: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	var capture ObservationCapture
	for time.Now().Before(deadline) {
		capture = coordinator.Capture(cr.UID, now)
		_, ok := capture.DirectLevels.Sample(DirectLaneSource, "db-2", "instance")
		if capture.Discovery != nil && ok {
			return observer, cr
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("reader admission capture timed out: plan=%#v capture=%#v", plan, capture)
	return observer, cr
}

func TestObserveReaderAdmissionDefersOneSharedImmediate(t *testing.T) {
	now := time.Unix(1752300000, 0)
	rds := &readerAdmissionRDS{
		admission: RDSObservation{Outcome: RDSOutcomeSuccess, Instances: map[string]RDSInstance{
			"db-2": {Status: "deleting"},
		}},
	}
	observer, cr := newReaderAdmissionObserver(t, rds, now)
	s, err := observer.Observe(context.Background(), cr)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	if rds.admissionCalls != 0 || !s.ReaderAdmissionDue {
		t.Fatalf("healthy new reader must defer one shared immediate request: calls=%d due=%t rds=%+v",
			rds.admissionCalls, s.ReaderAdmissionDue, s.RDS)
	}
	s, observed := observer.ObserveImmediate(context.Background(), cr, s, RDSImmediateLaneRequest{})
	if !observed || s.RDS.ImmediateReason != RDSImmediateReaderAdmission {
		t.Fatalf("reader admission reason was not carried to the shared call: observed=%t rds=%+v", observed, s.RDS)
	}
}

func TestObserveReaderAdmissionSkipsImmediateWhenFreshOrFailed(t *testing.T) {
	now := time.Unix(1752300000, 0)
	t.Run("fresh cache", func(t *testing.T) {
		rds := &readerAdmissionRDS{}
		observer, cr := newReaderAdmissionObserver(t, rds, now)
		fresh := metav1.NewTime(now.Add(-time.Minute))
		cr.Status.RDS = v1alpha1.RDSCacheStatus{
			RefreshedAt: &fresh,
			Instances:   map[string]v1alpha1.RDSInstanceStatus{"db-2": {Status: "available"}},
		}
		s, err := observer.Observe(context.Background(), cr)
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		if rds.admissionCalls != 0 || s.ReaderAdmissionDue || !s.RDS.FromCache {
			t.Fatalf("fresh cache must avoid reader-admission immediate request: calls=%d due=%t rds=%+v",
				rds.admissionCalls, s.ReaderAdmissionDue, s.RDS)
		}
	})

	t.Run("initial failure", func(t *testing.T) {
		rds := &readerAdmissionRDS{
			admission: RDSObservation{Outcome: RDSOutcomeTimeout, Err: "deadline"},
		}
		observer, cr := newReaderAdmissionObserver(t, rds, now)
		observer.ImmediateTriggers = &oneShotObservationTrigger{trigger: ObservationTrigger{
			RDSImmediate: RDSImmediateCore,
		}}
		s, err := observer.Observe(context.Background(), cr)
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		s, observed := observer.ObserveImmediate(context.Background(), cr, s, RDSImmediateLaneRequest{})
		if !observed || rds.admissionCalls != 1 || s.RDS.Outcome != RDSOutcomeTimeout {
			t.Fatalf("a failed immediate call must not request admission again: calls=%d due=%t rds=%+v",
				rds.admissionCalls, s.ReaderAdmissionDue, s.RDS)
		}
	})

	t.Run("scheduled denial is still the only attempt", func(t *testing.T) {
		rds := &readerAdmissionRDS{admission: RDSObservation{Outcome: RDSOutcomeSkipped}}
		observer, cr := newReaderAdmissionObserver(t, rds, now)
		observer.ImmediateTriggers = &oneShotObservationTrigger{trigger: ObservationTrigger{
			RDSImmediate: RDSImmediateCore,
		}}
		s, err := observer.Observe(context.Background(), cr)
		if err != nil {
			t.Fatalf("observe: %v", err)
		}
		s, observed := observer.ObserveImmediate(context.Background(), cr, s, RDSImmediateLaneRequest{})
		if !observed || rds.admissionCalls != 1 || !s.RDS.Immediate || !s.RDS.ReaderAdmission {
			t.Fatalf("scheduled denial must remain the one shared attempt: calls=%d rds=%+v",
				rds.admissionCalls, s.RDS)
		}
		next, observed := observer.ObserveImmediate(context.Background(), cr, s, RDSImmediateLaneRequest{
			ObservationLaneRequest: ObservationLaneRequest{NotBefore: now},
			Scope:                  RDSImmediateBlueGreen,
		})
		if observed || rds.admissionCalls != 1 || next.RDS.Outcome != RDSOutcomeSkipped {
			t.Fatalf("the same pass retried after a scheduled denial: observed=%t calls=%d rds=%+v",
				observed, rds.admissionCalls, next.RDS)
		}
	})
}

// A DescribeBlueGreenDeployments failure while the core topology
// succeeds is NOT "no deployment". The observation stays Success (core
// facts are real) but the blue/green view is inconclusive: Checked=false,
// Err set, so control abstains from reading absence as a vanished switch.
func TestRDSObserveBlueGreenDescribeErrorIsInconclusive(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{
		clusters: map[string]rdstypes.DBCluster{"pg-poc": {
			DBClusterArn: aws.String("arn:aws:rds:r:1:cluster:pg-poc"),
			DBClusterMembers: []rdstypes.DBClusterMember{
				{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)},
			},
		}},
		blueGreenErr: errors.New("throttled"),
	}
	got := rdsTestDiscovery(api, func() time.Time { return now }).ObservePeriodic(context.Background(), rdsTestResource())
	if got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("core topology success must stand: %+v", got)
	}
	if got.BlueGreen.Checked {
		t.Fatalf("a describe error must leave the blue/green view inconclusive: %+v", got.BlueGreen)
	}
	if got.BlueGreen.Err == "" {
		t.Fatalf("the describe error must be carried as a fact: %+v", got.BlueGreen)
	}
	if got.BlueGreen.Exists {
		t.Fatalf("an inconclusive view must not claim a deployment exists: %+v", got.BlueGreen)
	}
}

// The conclusive-absent case: both describe sides answered and none
// matched — Checked=true, Exists=false, no error.
func TestRDSObserveBlueGreenConclusivelyAbsent(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{
		clusters: map[string]rdstypes.DBCluster{"pg-poc": {
			DBClusterArn: aws.String("arn:aws:rds:r:1:cluster:pg-poc"),
			DBClusterMembers: []rdstypes.DBClusterMember{
				{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)},
			},
		}},
		// no blueGreenBySide entries: both sides answer empty.
	}
	got := rdsTestDiscovery(api, func() time.Time { return now }).ObservePeriodic(context.Background(), rdsTestResource())
	if !got.BlueGreen.Checked || got.BlueGreen.Exists {
		t.Fatalf("both sides empty must be conclusively absent: %+v", got.BlueGreen)
	}
}

// monitorEndpoints reads only the durable topology member cache. RDS may
// override a known member's endpoint but cannot introduce a new monitor
// target before discovery has projected it into status.topology.
func TestMonitorEndpointsUseTopologyCacheAndRDSOverride(t *testing.T) {
	cr := &v1alpha1.PgBouncerAurora{
		Spec: v1alpha1.PgBouncerAuroraSpec{Discovery: v1alpha1.DiscoverySpec{
			EndpointDomain: "example",
			Port:           5432,
		}},
		Status: v1alpha1.PgBouncerAuroraStatus{
			Topology: v1alpha1.TopologyStatus{Writer: "db-1", Readers: []string{"db-2"}},
			RDS: v1alpha1.RDSCacheStatus{Instances: map[string]v1alpha1.RDSInstanceStatus{
				"db-1": {Endpoint: "db-1.rds", Port: 5432},
				"db-3": {Endpoint: "db-3.rds", Port: 5432},
			}},
		},
	}
	endpoints, _ := monitorEndpoints(cr)
	if endpoints["db-1"] != "db-1.rds" || endpoints["db-2"] != "db-2.example" {
		t.Fatalf("cache/RDS endpoints = %v", endpoints)
	}
	if _, found := endpoints["db-3"]; found {
		t.Fatalf("RDS-only member must not enter monitor cache: %v", endpoints)
	}
}

func TestObserveMonitorUsesComposedEndpointWhenRDSCacheStale(t *testing.T) {
	now := time.Unix(1752300000, 0)
	stale := metav1.NewTime(now.Add(-DefaultRDSRefreshInterval - time.Second))
	cr := cachedMonitorResource()
	cr.Status.RDS = v1alpha1.RDSCacheStatus{
		RefreshedAt: &stale,
		Instances: map[string]v1alpha1.RDSInstanceStatus{
			"db-old": {Endpoint: "db-old.stale.rds", Port: 5432},
		},
	}
	monitor := &recordingMonitor{}
	observer := Observer{Hosts: monitor, Now: func() time.Time { return now }}
	observer.monitor(context.Background(), cr, MonitorScopeFull, nil)
	if got := monitor.endpoints["db-old"]; got != "db-old.example" {
		t.Fatalf("stale RDS endpoint must fall back to composed DNS, got %q", got)
	}
}

// Medium: a cluster with no ARN cannot conclude the blue/green lookup —
// the view is inconclusive, never a conclusive absence.
func TestRDSObserveEmptyClusterARNIsInconclusive(t *testing.T) {
	now := time.Unix(1752300000, 0)
	api := &fakeRDSAPI{clusters: map[string]rdstypes.DBCluster{"pg-poc": {
		// no DBClusterArn set.
		DBClusterMembers: []rdstypes.DBClusterMember{{DBInstanceIdentifier: aws.String("db-1"), IsClusterWriter: aws.Bool(true)}},
	}}}
	got := rdsTestDiscovery(api, func() time.Time { return now }).ObservePeriodic(context.Background(), rdsTestResource())
	if got.Outcome != RDSOutcomeSuccess {
		t.Fatalf("core topology must still succeed: %+v", got)
	}
	if got.BlueGreen.Checked {
		t.Fatalf("an empty cluster ARN must leave the blue/green view inconclusive: %+v", got.BlueGreen)
	}
}

// A pass whose live RDS call was denied by cadence (Skipped/Busy) reads
// the Fresh status.rds cache as a Success (FromCache); a stale cache
// abstains, and a real failure (Timeout) is never papered over.
func TestMergeRDSCacheFreshServesStaleAbstains(t *testing.T) {
	now := time.Unix(1752300000, 0)
	o := Observer{} // default windows: 5m refresh, 15m blue/green
	cr := &v1alpha1.PgBouncerAurora{}
	freshAt := metav1.NewTime(now.Add(-time.Minute))
	bgAt := metav1.NewTime(now.Add(-10 * time.Minute))
	cr.Status.RDS = v1alpha1.RDSCacheStatus{
		ClusterWriter:        "db-1",
		RefreshedAt:          &freshAt,
		BluegreenRefreshedAt: &bgAt,
		Instances: map[string]v1alpha1.RDSInstanceStatus{
			"db-1": {Status: "available", Endpoint: "db-1.x.rds", Port: 5432, DBI: "db-RES1"},
		},
		BlueGreen: v1alpha1.RDSCacheBlueGreenStatus{Exists: true, Status: "AVAILABLE"},
	}

	got := o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSkipped}, now)
	if got.Outcome != RDSOutcomeSuccess || !got.FromCache {
		t.Fatalf("a fresh cache must answer a cadence denial: %+v", got)
	}
	if got.Writer != "db-1" || got.Instances["db-1"].DBI != "db-RES1" {
		t.Fatalf("cache facts must carry over: %+v", got)
	}
	if !got.BlueGreen.Checked || !got.BlueGreen.Exists || !got.BlueGreen.FromCache {
		t.Fatalf("a fresh B/G cache must answer exists/status: %+v", got.BlueGreen)
	}

	// Core cache may be stale while the independent Blue/Green cache remains
	// fresh; preserve only the latter as a Prepared observation.
	staleAt := metav1.NewTime(now.Add(-10 * time.Minute))
	cr.Status.RDS.RefreshedAt = &staleAt
	if got := o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSkipped}, now); got.Outcome != RDSOutcomeSuccess || !got.FromCache || !got.BlueGreen.Exists || got.Writer != "" {
		t.Fatalf("a fresh B/G cache must survive a stale core cache without promoting core facts: %+v", got)
	}

	// A real failure keeps its fact even with a fresh cache.
	cr.Status.RDS.RefreshedAt = &freshAt
	if got := o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeTimeout, Err: "deadline"}, now); got.Outcome != RDSOutcomeTimeout {
		t.Fatalf("a live failure must not be papered over by the cache: %+v", got)
	}
}

func TestMergeRDSCacheBlueGreenIntervalBoundaryIsUnchecked(t *testing.T) {
	now := time.Unix(1752300000, 0)
	o := Observer{RDSBlueGreenInterval: 15 * time.Minute}
	refreshedAt := metav1.NewTime(now.Add(-15 * time.Minute))
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Status.RDS = v1alpha1.RDSCacheStatus{
		BluegreenRefreshedAt: &refreshedAt,
		BlueGreen: v1alpha1.RDSCacheBlueGreenStatus{
			DeploymentIdentifier: "bgd-test-1",
			Exists:               true,
			Status:               "AVAILABLE",
		},
	}

	got := o.mergeRDSCache(cr, RDSObservation{Outcome: RDSOutcomeSuccess}, now)
	if got.BlueGreen.Checked || got.BlueGreen.Exists || got.BlueGreen.DeploymentIdentifier != "" {
		t.Fatalf("an exactly expired B/G cache must abstain, not claim absence: %+v", got.BlueGreen)
	}
}

// A live Success whose pass skipped the B/G lookup (its longer cadence)
// is backfilled from the Fresh B/G cache; a B/G describe error is not.
func TestMergeRDSCacheBackfillsBlueGreen(t *testing.T) {
	now := time.Unix(1752300000, 0)
	o := Observer{}
	cr := &v1alpha1.PgBouncerAurora{}
	bgAt := metav1.NewTime(now.Add(-5 * time.Minute))
	cr.Status.RDS = v1alpha1.RDSCacheStatus{
		BluegreenRefreshedAt: &bgAt,
		BlueGreen:            v1alpha1.RDSCacheBlueGreenStatus{Exists: true, Status: "AVAILABLE"},
	}

	live := RDSObservation{Outcome: RDSOutcomeSuccess, Writer: "db-1"}
	got := o.mergeRDSCache(cr, live, now)
	if !got.BlueGreen.Checked || !got.BlueGreen.Exists || !got.BlueGreen.FromCache {
		t.Fatalf("a not-looked B/G must backfill from the fresh cache: %+v", got.BlueGreen)
	}

	withErr := RDSObservation{Outcome: RDSOutcomeSuccess, BlueGreen: BlueGreenObservation{Err: "throttled"}}
	if got := o.mergeRDSCache(cr, withErr, now); got.BlueGreen.Checked {
		t.Fatalf("a B/G describe error must stay inconclusive, not cache-covered: %+v", got.BlueGreen)
	}
}

// CacheFromObservation: only a LIVE Success advances the freshness clock
// (FromCache never re-stamps), and the B/G stamp advances only when the
// B/G lookup actually ran live.
func TestCacheFromObservationStampsLiveOnly(t *testing.T) {
	now := time.Unix(1752300000, 0)
	priorAt := metav1.NewTime(now.Add(-4 * time.Minute))
	prior := v1alpha1.RDSCacheStatus{
		ClusterWriter:        "db-old",
		RefreshedAt:          &priorAt,
		BluegreenRefreshedAt: &priorAt,
		BlueGreen:            v1alpha1.RDSCacheBlueGreenStatus{Exists: true, Status: "AVAILABLE"},
	}

	// A cache-synthesized Success must carry the prior forward untouched.
	synth := RDSObservation{Outcome: RDSOutcomeSuccess, FromCache: true, Writer: "db-new"}
	if got := CacheFromObservation(prior, synth, now); got.ClusterWriter != "db-old" || !got.RefreshedAt.Time.Equal(priorAt.Time) {
		t.Fatalf("a synthesized Success must never re-stamp the cache: %+v", got)
	}

	// A live Success without the B/G lookup stamps the core, keeps the B/G stamp.
	live := RDSObservation{Outcome: RDSOutcomeSuccess, ObservedAt: now, Writer: "db-new",
		Instances: map[string]RDSInstance{"db-new": {DBI: "db-NEW"}}}
	got := CacheFromObservation(prior, live, now)
	if got.ClusterWriter != "db-new" || !got.RefreshedAt.Time.Equal(now) {
		t.Fatalf("a live Success must re-stamp the core cache: %+v", got)
	}
	if !got.BluegreenRefreshedAt.Time.Equal(priorAt.Time) || !got.BlueGreen.Exists {
		t.Fatalf("a pass without the B/G lookup must keep the prior B/G stamp: %+v", got)
	}

	// A live Success WITH the B/G lookup stamps both.
	live.BlueGreen = BlueGreenObservation{Checked: true, Exists: false}
	got = CacheFromObservation(prior, live, now)
	if !got.BluegreenRefreshedAt.Time.Equal(now) || got.BlueGreen.Exists {
		t.Fatalf("a live B/G lookup must re-stamp the B/G cache: %+v", got)
	}
}

func TestBlueGreenTargetFactsSurviveRDSCacheRoundTrip(t *testing.T) {
	now := time.Unix(1752300000, 0)
	obs := RDSObservation{
		Outcome:    RDSOutcomeSuccess,
		ObservedAt: now,
		Writer:     "db-0",
		Instances:  map[string]RDSInstance{"db-0": {Endpoint: "db-0.example", Port: 5432, DBI: "db-0-id"}},
		BlueGreen: BlueGreenObservation{
			Checked: true, DeploymentIdentifier: "bgd-test-1", Exists: true, Status: "AVAILABLE",
			TargetClusterIdentifier: "pg-poc-green", TargetWriterEndpoint: "pg-poc-green.cluster-example",
			TargetReaderEndpoint: "pg-poc-green.cluster-ro-example", TargetPort: 5432,
			Relations: []BlueGreenRelation{
				{SourceName: "db-0", TargetName: "db-0-green", Status: "AVAILABLE"},
				{TargetName: "db-extra-green", Status: "MISSING_SOURCE"},
			},
			TargetWriter: "db-extra-green",
			TargetMembers: map[string]RDSInstance{
				"db-0-green":     {Endpoint: "db-0-green.example", Port: 5432, DBI: "green-id"},
				"db-extra-green": {Endpoint: "db-extra-green.example", Port: 5432, DBI: "extra-id"},
			},
		},
		Immediate: true,
	}
	cache := CacheFromObservation(v1alpha1.RDSCacheStatus{}, obs, now)
	if len(cache.BlueGreen.Relations) != 2 || len(cache.BlueGreen.TargetInventory) != 2 {
		t.Fatalf("live B/G refresh must persist relations and the target inventory: %+v", cache.BlueGreen)
	}
	if cache.BlueGreen.TargetClusterIdentifier != "pg-poc-green" || cache.BlueGreen.TargetWriterEndpoint != "pg-poc-green.cluster-example" || cache.BlueGreen.TargetReaderEndpoint != "pg-poc-green.cluster-ro-example" || cache.BlueGreen.TargetPort != 5432 {
		t.Fatalf("live B/G refresh lost target discovery coordinates: %+v", cache.BlueGreen)
	}
	observer := Observer{RDSBlueGreenInterval: time.Minute}
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Status.RDS = cache
	view, ok := observer.cachedBlueGreen(cr, now.Add(time.Second))
	if !ok || len(view.Relations) != 2 || len(view.TargetMembers) != 2 {
		t.Fatalf("cached B/G view lost relation or target metadata: ok=%v view=%+v", ok, view)
	}
	if view.DeploymentIdentifier != "bgd-test-1" || !view.FromImmediateCache ||
		cache.BlueGreen.DeploymentIdentifier != "bgd-test-1" || !cache.BlueGreen.Immediate {
		t.Fatalf("cached B/G view lost deployment identity or immediate provenance: cache=%+v view=%+v", cache.BlueGreen, view)
	}
	if view.TargetClusterIdentifier != "pg-poc-green" || view.TargetWriterEndpoint != "pg-poc-green.cluster-example" || view.TargetReaderEndpoint != "pg-poc-green.cluster-ro-example" || view.TargetPort != 5432 {
		t.Fatalf("cached B/G view lost target discovery coordinates: %+v", view)
	}
	if got := view.TargetMembers["db-extra-green"]; got.DBI != "extra-id" {
		t.Fatalf("cached target metadata lost: %+v", got)
	}
}

func TestTargetDiscoveryBootstrapDoesNotRequirePerMemberRDSCoordinates(t *testing.T) {
	cache := v1alpha1.RDSCacheBlueGreenStatus{
		DeploymentIdentifier: "bgd-1",
		TargetWriterEndpoint: "green.cluster.example",
		TargetReaderEndpoint: "green.cluster-ro.example",
		TargetPort:           5432,
		TargetInventory: map[string]v1alpha1.RDSBlueGreenTargetMetadataStatus{
			"db-1-green": {Status: "available", AZ: "ap-northeast-2a", DBI: "db-ABC"},
		},
	}

	target, ok := targetDiscoveryTargetFromCache(cache)
	if !ok {
		t.Fatalf("cluster endpoints must bootstrap target SQL without per-member RDS coordinates")
	}
	if target.DeploymentIdentifier != "bgd-1" || target.WriterEndpoint != "green.cluster.example" || target.Port != 5432 {
		t.Fatalf("unexpected target discovery bootstrap: %#v", target)
	}
}

// The switchover metadata function's TARGET endpoint is the primary
// bootstrap for target SQL discovery; the RDS facts are the fallback for
// Aurora versions without the function, and the durable cache comes last.
func TestTargetDiscoveryTargetPrefersMetadataFuncOverRDS(t *testing.T) {
	cr := &v1alpha1.PgBouncerAurora{}
	cr.Status.BlueGreen.DeploymentIdentifier = "bgd-1"
	cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-1",
		State:                v1alpha1.BlueGreenMetadataFuncOther,
		TargetEndpoint:       "green.cluster.example",
		TargetPort:           32133,
	}
	rds := RDSObservation{BlueGreen: BlueGreenObservation{
		DeploymentIdentifier: "bgd-1",
		TargetWriterEndpoint: "rds-answer.cluster.example",
		TargetPort:           5432,
	}}

	target, ok := Observer{}.targetDiscoveryTarget(cr, rds)
	if !ok || target.WriterEndpoint != "green.cluster.example" || target.Port != 32133 ||
		target.DeploymentIdentifier != "bgd-1" {
		t.Fatalf("the metadata function endpoint must be the primary bootstrap: %#v", target)
	}

	// Without the function's endpoint the RDS answer stands (fallback).
	cr.Status.BlueGreen.MetadataFunc.TargetEndpoint = ""
	target, ok = Observer{}.targetDiscoveryTarget(cr, rds)
	if !ok || target.WriterEndpoint != "rds-answer.cluster.example" {
		t.Fatalf("without a function endpoint the RDS facts are the fallback: %#v", target)
	}

	// A stale endpoint bound to another deployment epoch must not leak in.
	cr.Status.BlueGreen.MetadataFunc.TargetEndpoint = "old-green.cluster.example"
	cr.Status.BlueGreen.MetadataFunc.DeploymentIdentifier = "bgd-0"
	target, ok = Observer{}.targetDiscoveryTarget(cr, rds)
	if !ok || target.WriterEndpoint != "rds-answer.cluster.example" {
		t.Fatalf("another epoch's endpoint must fall through to RDS: %#v", target)
	}
}

// Source and target topology discovery each query only their writer endpoint.
func TestSourceAndTargetDiscoveryUseWriterEndpointOnly(t *testing.T) {
	discovery, cr := metadataDiscoveryTestWorld(t, NewProbePool(0, 0), false)
	var dials []string
	discovery.topologyDial = func(_ context.Context, dsn string) (postgresConn, error) {
		dials = append(dials, dsn)
		return nil, errors.New("stop after endpoint capture")
	}
	source := discovery.ObserveSourceTopology(context.Background(), cr)
	target := discovery.ObserveTargetTopology(context.Background(), cr, TargetDiscoveryTarget{
		DeploymentIdentifier: "bgd-1",
		WriterEndpoint:       "green.cluster-example",
		Port:                 5432,
	})
	if source.Err == "" || target.Err == "" || len(dials) != 2 {
		t.Fatalf("writer attempts = source=%+v target=%+v dials=%v", source, target, dials)
	}
	if !strings.Contains(dials[0], "host=pg.cluster-cozy.example ") ||
		!strings.Contains(dials[1], "host=green.cluster-example ") {
		t.Fatalf("topology writer DSNs = %v", dials)
	}
	for _, dsn := range dials {
		if strings.Contains(dsn, "cluster-ro") {
			t.Fatalf("reader endpoint was queried: %s", dsn)
		}
	}
}

type immediateMetadataDiscovery struct {
	noopMetadataDiscovery
}

// Discover is unused by this monitor-only pass.
func (immediateMetadataDiscovery) Discover(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
	return DiscoveryObservation{}
}

// CheckMetadataFunc returns before the deliberately blocked direct-monitor lane.
func (immediateMetadataDiscovery) CheckMetadataFunc(context.Context, *v1alpha1.PgBouncerAurora) *MetadataFuncCheck {
	return &MetadataFuncCheck{Checked: true, Capable: true, Status: "SWITCHOVER_IN_PROGRESS"}
}

// Metadata completion must become reconcilable without joining direct monitoring.
func TestMetadataResultIsIndependentFromMonitorLane(t *testing.T) {
	uid := types.UID("uid-metadata-independent")
	directStarted := make(chan struct{})
	releaseDirect := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		SQLWorkers:    1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			close(directStarted)
			<-releaseDirect
			return HostCheck{Err: "timeout"}
		},
		MetadataFuncExecutor: immediateMetadataDiscovery{}.CheckMetadataFunc,
	})
	startCoordinatorTest(t, coordinator)
	cr := cachedMonitorResource()
	cr.UID = uid
	coordinator.Sync(cr, ObservationPlan{
		Revision: 1, MetadataFunc: true, MetadataCadence: time.Hour,
		Direct: []DirectSubscription{{
			Key:      DirectSubscriptionKey{Lane: DirectLaneSource, Member: "db-old", Coordinate: "instance"},
			Endpoint: "db-old.example", Port: 5432, Cadence: time.Hour, Revision: 1,
		}},
	})
	<-directStarted
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return capture.MetadataFunc != nil
	})
	if capture.MetadataFunc.Status != "SWITCHOVER_IN_PROGRESS" || len(capture.DirectEdges) != 0 {
		t.Fatalf("blocked direct lane joined metadata: %#v", capture)
	}
	close(releaseDirect)
}

func TestBlueGreenOfPreservesDeploymentIdentifier(t *testing.T) {
	view := blueGreenOf(rdstypes.BlueGreenDeployment{
		BlueGreenDeploymentIdentifier: aws.String("bgd-identity-1"),
		Status:                        aws.String("AVAILABLE"),
	})
	if view.DeploymentIdentifier != "bgd-identity-1" {
		t.Fatalf("deployment identifier was dropped: %+v", view)
	}
}

// One RDS call produces exactly one log line. Immediate calls include ticket
// denials and their event reason; periodic cache confirmations stay debug-only.
func TestRDSCallEventsOneLinePerLiveCall(t *testing.T) {
	started := time.Unix(1752300000, 0)
	prior := v1alpha1.RDSCacheStatus{ClusterWriter: "db-1"}
	emptyRequest := RDSImmediateLaneRequest{}

	immediate := RDSObservation{
		Outcome: RDSOutcomeSuccess, Immediate: true,
		ImmediateScope: RDSImmediateCore, ImmediateReason: RDSImmediateFailoverWriter,
		ImmediateTarget: "db-1", ObservedAt: started, Duration: 120 * time.Millisecond,
		Instances: map[string]RDSInstance{"db-1": {Status: "deleting"}},
	}
	events := RDSCallEvents(prior, immediate, prior, emptyRequest)
	if len(events) != 1 || events[0].Summary != "observation completed" || events[0].Debug {
		t.Fatalf("immediate call = %#v", events)
	}
	attrs := map[string]any{}
	for index := 0; index+1 < len(events[0].Attrs); index += 2 {
		attrs[events[0].Attrs[index].(string)] = events[0].Attrs[index+1]
	}
	if attrs["scope"] != "Core" || attrs["reason"] != string(RDSImmediateFailoverWriter) ||
		attrs["apiCalled"] != true || attrs["oldWriterStatus"] != "deleting" ||
		attrs["oldWriterDeleting"] != true {
		t.Fatalf("immediate call attributes = %#v", attrs)
	}

	for _, outcome := range []string{RDSOutcomeBusy, RDSOutcomeSkipped} {
		denied := RDSObservation{
			Outcome: outcome, Immediate: true,
			ImmediateScope: RDSImmediateBlueGreen, ImmediateReason: RDSImmediateBlueGreenHealth,
			ObservedAt: started,
		}
		events = RDSCallEvents(prior, denied, prior, emptyRequest)
		if len(events) != 1 || events[0].Err != nil {
			t.Fatalf("%s immediate result = %#v", outcome, events)
		}
	}

	nextDue := started.Add(30 * time.Second)
	terminal := RDSObservation{
		Outcome: RDSOutcomeSuccess, Immediate: true,
		ImmediateScope: RDSImmediateBlueGreen, ImmediateReason: RDSImmediateBlueGreenTerminal,
		ObservedAt: started,
		BlueGreen:  BlueGreenObservation{Checked: true, Exists: true, Status: "AVAILABLE"},
	}
	events = RDSCallEvents(prior, terminal, prior, RDSImmediateLaneRequest{
		ObservationLaneRequest: ObservationLaneRequest{NotBefore: nextDue},
		Scope:                  RDSImmediateBlueGreen, Reason: RDSImmediateBlueGreenTerminal,
	})
	attrs = map[string]any{}
	for index := 0; index+1 < len(events[0].Attrs); index += 2 {
		attrs[events[0].Attrs[index].(string)] = events[0].Attrs[index+1]
	}
	if attrs["deploymentStatus"] != "AVAILABLE" || attrs["nextDue"] != nextDue.Format(time.RFC3339) {
		t.Fatalf("terminal immediate attributes = %#v", attrs)
	}

	refreshSame := RDSObservation{Outcome: RDSOutcomeSuccess, ObservedAt: started}
	events = RDSCallEvents(prior, refreshSame, prior, emptyRequest)
	if len(events) != 1 || !events[0].Debug || events[0].Summary != "refresh confirmed cache" {
		t.Fatalf("no-change refresh must be a debug confirmation: %#v", events)
	}

	next := v1alpha1.RDSCacheStatus{ClusterWriter: "db-2"}
	events = RDSCallEvents(prior, refreshSame, next, emptyRequest)
	if len(events) != 1 || events[0].Debug || events[0].Summary != "refresh found changes" {
		t.Fatalf("a refresh with new facts must log INFO: %#v", events)
	}

	for _, outcome := range []string{RDSOutcomeTimeout, RDSOutcomeFailed} {
		failed := RDSObservation{Outcome: outcome, Immediate: true, Err: "deadline", ObservedAt: started}
		events = RDSCallEvents(prior, failed, prior, emptyRequest)
		if len(events) != 1 || events[0].Err == nil || events[0].Summary != "observation failed" {
			t.Fatalf("a %s immediate call must log its error: %#v", outcome, events)
		}
	}

	for _, quiet := range []RDSObservation{
		{Outcome: RDSOutcomeSuccess, FromCache: true},
	} {
		if events := RDSCallEvents(prior, quiet, prior, emptyRequest); len(events) != 0 {
			t.Fatalf("cache synthesis must be silent here (%+v): %#v", quiet, events)
		}
	}
}

// CacheChanges names exactly the facts a refresh newly established.
func TestCacheChangesNamesNewFacts(t *testing.T) {
	prior := v1alpha1.RDSCacheStatus{
		ClusterWriter: "db-1",
		Instances: map[string]v1alpha1.RDSInstanceStatus{
			"db-1": {Status: "available", DBI: "db-A"},
			"db-2": {Status: "available", DBI: "db-B"},
			"db-3": {Status: "available", DBI: "db-C"},
		},
	}
	next := v1alpha1.RDSCacheStatus{
		ClusterWriter: "db-2",
		Instances: map[string]v1alpha1.RDSInstanceStatus{
			"db-1": {Status: "available", DBI: "db-A2"}, // replaced (same name, new DBI)
			"db-2": {Status: "deleting", DBI: "db-B"},   // status moved
			"db-4": {Status: "creating", DBI: "db-D"},   // appeared
		},
		BlueGreen: v1alpha1.RDSCacheBlueGreenStatus{Exists: true, Status: "AVAILABLE"},
	}
	changes := CacheChanges(prior, next)
	joined := strings.Join(changes, "\n")
	for _, want := range []string{
		"cluster writer db-1 -> db-2",
		"instance db-1 replaced (dbi db-A -> db-A2)",
		"instance db-2 status available -> deleting",
		"instance db-4 appeared (creating)",
		"instance db-3 gone",
		"blue/green exists=true status=AVAILABLE",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("changes missing %q:\n%s", want, joined)
		}
	}
	if got := CacheChanges(prior, prior); len(got) != 0 {
		t.Fatalf("an identical cache must report no changes: %v", got)
	}
}
func TestPeriodicFailureHoldsConfiguredCadence(t *testing.T) {
	now := time.Now()
	d := &RDSDiscovery{Now: func() time.Time { return now }}
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"}}
	key := types.NamespacedName{Namespace: "ns", Name: "cr"}

	if !d.PeriodicDue(cr) {
		t.Fatal("a CR without a cache must be due")
	}
	d.recordPeriodicOutcome(key, RDSObservation{Outcome: RDSOutcomeFailed}, now)
	if d.PeriodicDue(cr) {
		t.Fatal("a failed attempt must hold the steady cadence, not re-arm on the next tick")
	}
	now = now.Add(DefaultRDSRefreshInterval)
	if !d.PeriodicDue(cr) {
		t.Fatal("the configured interval must re-arm the next attempt")
	}
	d.recordPeriodicOutcome(key, RDSObservation{Outcome: RDSOutcomeSuccess}, now)
	if !d.PeriodicDue(cr) {
		t.Fatal("success clears the hold; due stays cache-driven")
	}
}

func TestPeriodicDenialDoesNotHoldCadence(t *testing.T) {
	now := time.Now()
	d := &RDSDiscovery{Now: func() time.Time { return now }}
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"}}
	key := types.NamespacedName{Namespace: "ns", Name: "cr"}

	d.recordPeriodicOutcome(key, RDSObservation{Outcome: RDSOutcomeBusy}, now)
	d.recordPeriodicOutcome(key, RDSObservation{Outcome: RDSOutcomeSkipped}, now)
	if !d.PeriodicDue(cr) {
		t.Fatal("a ticket denial is not an attempt and must not delay the next one")
	}
}

func TestPeriodicTimeoutHoldsCadence(t *testing.T) {
	now := time.Now()
	d := &RDSDiscovery{Now: func() time.Time { return now }}
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"}}
	key := types.NamespacedName{Namespace: "ns", Name: "cr"}

	d.recordPeriodicOutcome(key, RDSObservation{Outcome: RDSOutcomeTimeout}, now)
	if d.PeriodicDue(cr) {
		t.Fatal("a timed-out attempt must hold the steady cadence")
	}
}

func TestPeriodicHoldSweepForgetsDeletedCRs(t *testing.T) {
	now := time.Now()
	d := &RDSDiscovery{Now: func() time.Time { return now }}
	deleted := types.NamespacedName{Namespace: "ns", Name: "deleted"}
	alive := types.NamespacedName{Namespace: "ns", Name: "alive"}

	d.recordPeriodicOutcome(deleted, RDSObservation{Outcome: RDSOutcomeFailed}, now)
	now = now.Add(2 * DefaultRDSRefreshInterval)
	d.recordPeriodicOutcome(alive, RDSObservation{Outcome: RDSOutcomeFailed}, now)

	d.periodicFailMu.Lock()
	_, deletedKept := d.periodicFailAt[deleted]
	_, aliveKept := d.periodicFailAt[alive]
	d.periodicFailMu.Unlock()
	if deletedKept || !aliveKept {
		t.Fatalf("deletedKept=%v aliveKept=%v, want expired holds swept and live holds kept", deletedKept, aliveKept)
	}
}

// startCoordinatorTest runs one dormant coordinator and stops it with the test.
func startCoordinatorTest(t *testing.T, coordinator *ObservationCoordinator) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- coordinator.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("coordinator stopped with error: %v", err)
		}
	})
}

// waitCoordinatorCapture waits for a completed result without treating absence as failure.
func waitCoordinatorCapture(t *testing.T, coordinator *ObservationCoordinator, uid types.UID, accept func(ObservationCapture) bool) ObservationCapture {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		capture := coordinator.Capture(uid, time.Now())
		if accept(capture) {
			return capture
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for coordinator capture")
	return ObservationCapture{}
}

// Ordered raw edges replay until checkpoint ack and disappear exactly once afterward.
func TestCoordinatorPreservesOrderedMonitorEdges(t *testing.T) {
	uid := types.UID("uid-ordered")
	key := DirectSubscriptionKey{Lane: "source", Member: "db-1", Coordinate: "active"}
	checks := make(chan HostCheck, 2)
	checks <- HostCheck{Reachable: false, Err: "connection refused"}
	checks <- HostCheck{Reachable: true, Identity: "db-1"}
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			return <-checks
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	plan := ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key: key, Endpoint: "10.0.0.1", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}}
	coordinator.Sync(cr, plan)
	wake := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 1
	})
	replay := coordinator.Capture(uid, time.Now())
	if !reflect.DeepEqual(replay.DirectEdges, wake.DirectEdges) || replay.Token != wake.Token {
		t.Fatalf("capture before ack did not replay token: first=%#v replay=%#v", wake, replay)
	}
	coordinator.Arm(uid, ObservationRequest{Monitor: MonitorLaneRequest{
		ObservationLaneRequest: ObservationLaneRequest{NotBefore: time.Now()},
	}})
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 2
	})
	if capture.DirectEdges[0].Sequence >= capture.DirectEdges[1].Sequence ||
		capture.DirectEdges[0].Check.Reachable || !capture.DirectEdges[1].Check.Reachable {
		t.Fatalf("ordered edges = %#v", capture.DirectEdges)
	}
	coordinator.Ack(uid, wake.Token)
	after := coordinator.Capture(uid, time.Now())
	if len(after.DirectEdges) != 1 || after.DirectEdges[0].Sequence != capture.DirectEdges[1].Sequence {
		t.Fatalf("post-capture edge was removed by an older token: %#v", after.DirectEdges)
	}
	if level, ok := after.DirectLevels.Samples[key]; !ok || !level.Check.Reachable {
		t.Fatalf("latest level lost after edge ack: %#v", after.DirectLevels)
	}
	if wake.Token.DirectHighWatermark >= capture.Token.DirectHighWatermark {
		t.Fatalf("second edge did not advance high-watermark: first=%#v second=%#v", wake.Token, capture.Token)
	}
	coordinator.Ack(uid, after.Token)
	if final := coordinator.Capture(uid, time.Now()); len(final.DirectEdges) != 0 {
		t.Fatalf("second edge replayed after its own ack: %#v", final.DirectEdges)
	}
}

func TestCoordinatorArmForcesSourceDiscoveryAfterAck(t *testing.T) {
	uid := types.UID("uid-source-rearm")
	now := time.Unix(1_752_300_000, 0)
	var mu sync.Mutex
	calls := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		SQLWorkers:        1,
		DiscoveryInterval: time.Hour,
		Clock:             func() time.Time { return now },
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			mu.Lock()
			defer mu.Unlock()
			calls++
			writer := "db-2"
			if calls == 1 {
				writer = "db-1"
			}
			return DiscoveryObservation{Ran: true, Writer: writer}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, SourceDiscovery: true})
	first := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return capture.Discovery != nil && capture.Discovery.Writer == "db-1"
	})
	coordinator.Ack(uid, first.Token)
	coordinator.Arm(uid, ObservationRequest{Discovery: ObservationLaneRequest{NotBefore: now}})
	second := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return capture.Discovery != nil && capture.Discovery.Writer == "db-2"
	})
	if second.Token.DiscoveryAttempt == first.Token.DiscoveryAttempt {
		t.Fatalf("forced source discovery reused attempt %d", second.Token.DiscoveryAttempt)
	}
}

// A temporary claim read failure stops new I/O without erasing facts that a
// later successful claim must still checkpoint.
func TestCoordinatorSuspendPreservesCaptureAndResumeRestartsWork(t *testing.T) {
	uid := types.UID("uid-suspend")
	key := DirectSubscriptionKey{Lane: DirectLaneSource, Member: "db-1", Coordinate: "instance"}
	checks := make(chan HostCheck, 2)
	checks <- HostCheck{Reachable: true, Identity: "db-1"}
	checks <- HostCheck{Reachable: false, Err: "connection refused"}
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			return <-checks
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	plan := ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key: key, Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}}
	coordinator.Sync(cr, plan)
	first := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 1
	})

	coordinator.Suspend(uid)
	coordinator.Arm(uid, ObservationRequest{Monitor: MonitorLaneRequest{
		ObservationLaneRequest: ObservationLaneRequest{NotBefore: time.Now()},
	}})
	time.Sleep(20 * time.Millisecond)
	suspended := coordinator.Capture(uid, time.Now())
	if !reflect.DeepEqual(suspended.DirectEdges, first.DirectEdges) || suspended.Token != first.Token {
		t.Fatalf("suspend changed pending capture: first=%#v suspended=%#v", first, suspended)
	}

	coordinator.Resume(uid)
	resumed := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 2
	})
	if resumed.DirectEdges[1].Check.Err != "connection refused" {
		t.Fatalf("resume did not restart the preserved plan: %#v", resumed.DirectEdges)
	}
}

// Forget is the destructive UID boundary: queued/in-flight work and every
// captured fact disappear, and a late executor result cannot recreate them.
func TestCoordinatorForgetDropsCaptureAndRejectsLateResult(t *testing.T) {
	uid := types.UID("uid-forget")
	started := make(chan struct{})
	release := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			close(started)
			<-release
			return HostCheck{Reachable: true, Identity: "db-1"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key:      DirectSubscriptionKey{Lane: DirectLaneSource, Member: "db-1", Coordinate: "instance"},
		Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-started
	coordinator.Forget(uid)
	close(release)
	time.Sleep(20 * time.Millisecond)
	if capture := coordinator.Capture(uid, time.Now()); len(capture.DirectEdges) != 0 ||
		len(capture.DirectLevels.Samples) != 0 || capture.Discovery != nil ||
		capture.TargetDiscovery != nil || capture.MetadataFunc != nil {
		t.Fatalf("forgotten UID accepted a late result: %#v", capture)
	}
}

// Missing and in-flight tasks stay unobserved until a concrete result completes.
func TestCoordinatorTreatsMissingAndInFlightAsUnchecked(t *testing.T) {
	uid := types.UID("uid-inflight")
	started := make(chan struct{})
	release := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			close(started)
			<-release
			return HostCheck{Reachable: false, Err: "timeout"}
		},
	})
	startCoordinatorTest(t, coordinator)
	if capture := coordinator.Capture(types.UID("missing"), time.Now()); len(capture.DirectEdges) != 0 || len(capture.DirectLevels.Samples) != 0 {
		t.Fatalf("missing task synthesized an observation: %#v", capture)
	}
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key:      DirectSubscriptionKey{Lane: "source", Member: "db-1", Coordinate: "active"},
		Endpoint: "10.0.0.1", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-started
	if capture := coordinator.Capture(uid, time.Now()); len(capture.DirectEdges) != 0 || len(capture.DirectLevels.Samples) != 0 {
		t.Fatalf("in-flight task synthesized an observation: %#v", capture)
	}
	close(release)
	want := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 1
	})
	if want.DirectEdges[0].Check.Err != "timeout" {
		t.Fatalf("completed failure was not preserved: %#v", want.DirectEdges[0])
	}
}

// A result from a canceled plan revision cannot enter the current capture.
func TestCoordinatorRejectsStaleRevisionResult(t *testing.T) {
	uid := types.UID("uid-revision")
	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 2,
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			if subscription.Endpoint == "10.0.0.1" {
				close(oldStarted)
				<-releaseOld
				return HostCheck{Reachable: true, Identity: "old"}
			}
			return HostCheck{Reachable: true, Identity: "new"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	key := DirectSubscriptionKey{Lane: "target", Member: "db-1", Coordinate: "active"}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key: key, Endpoint: "10.0.0.1", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-oldStarted
	coordinator.Sync(cr, ObservationPlan{Revision: 2, Direct: []DirectSubscription{{
		Key: key, Endpoint: "10.0.0.2", Port: 5432, Cadence: time.Hour, Revision: 2,
	}}})
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		level, ok := capture.DirectLevels.Samples[key]
		return ok && level.Check.Identity == "new"
	})
	close(releaseOld)
	time.Sleep(20 * time.Millisecond)
	after := coordinator.Capture(uid, time.Now())
	if len(after.DirectEdges) != 1 || after.DirectEdges[0].Revision != 2 || after.DirectEdges[0].Check.Identity != "new" {
		t.Fatalf("stale revision entered capture: before=%#v after=%#v", capture, after)
	}
}

// A rejected critical wake remains pending until the sink accepts it.
func TestCoordinatorRetriesCriticalEventUntilAccepted(t *testing.T) {
	uid := types.UID("uid-event")
	accepted := make(chan struct{})
	var mu sync.Mutex
	attempts := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			return HostCheck{Reachable: true, Identity: "db-1"}
		},
		EventSink: func(types.NamespacedName) bool {
			mu.Lock()
			defer mu.Unlock()
			attempts++
			if attempts == 2 {
				close(accepted)
			}
			return attempts > 1
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key:      DirectSubscriptionKey{Lane: "target", Member: "db-1", Coordinate: "active"},
		Endpoint: "10.0.0.1", Port: 5432, Cadence: time.Hour, Priority: 1, Revision: 1,
	}}})
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("critical event was not retried after the sink rejected it")
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 {
		t.Fatalf("event attempts = %d, want exactly one retry", attempts)
	}
}

// Semantic subscriptions sharing one physical endpoint execute one query and fan out one raw result.
func TestCoordinatorDeduplicatesPhysicalDirectTarget(t *testing.T) {
	uid := types.UID("uid-physical")
	var mu sync.Mutex
	calls := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 2,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			mu.Lock()
			calls++
			mu.Unlock()
			return HostCheck{Reachable: true, Identity: "db-1", Address: "192.0.2.10", Port: 5432}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{
		{Key: DirectSubscriptionKey{Lane: "source", Member: "db-1", Coordinate: "instance"}, Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1},
		{Key: DirectSubscriptionKey{Lane: "handoff", Member: "db-1", Coordinate: "cluster"}, Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1},
	}})
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return len(capture.DirectEdges) == 2
	})
	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("physical endpoint calls = %d, want one query for two semantic edges: %#v", calls, capture.DirectEdges)
	}
}

// A blocked source endpoint cannot delay a completed critical Green sample.
func TestCoordinatorPublishesGreenWriterBeforeBlockedSource(t *testing.T) {
	uid := types.UID("uid-independent-wire")
	sourceStarted := make(chan struct{})
	releaseSource := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 2,
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			if subscription.Endpoint == "source.example" {
				close(sourceStarted)
				<-releaseSource
				return HostCheck{Err: "timeout"}
			}
			return HostCheck{Reachable: true, Identity: "green-writer", Address: "10.0.0.2", Port: 5432}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	greenKey := DirectSubscriptionKey{Lane: "target", Member: "green-writer", Coordinate: "active"}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, Direct: []DirectSubscription{
		{Key: DirectSubscriptionKey{Lane: "source", Member: "blue-writer", Coordinate: "endpoint"}, Endpoint: "source.example", Port: 5432, Cadence: time.Hour, Revision: 1},
		{Key: greenKey, Endpoint: "10.0.0.2", Port: 5432, Cadence: time.Hour, Priority: 1, Revision: 1},
	}})
	<-sourceStarted
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		level, ok := capture.DirectLevels.Samples[greenKey]
		return ok && level.Check.Reachable
	})
	if len(capture.DirectEdges) != 1 || capture.DirectEdges[0].Key != greenKey {
		t.Fatalf("blocked source joined the Green result: %#v", capture.DirectEdges)
	}
	close(releaseSource)
}

// Fresh SQL uses its own worker and replays the typed result until checkpoint ack.
func TestCoordinatorSQLResultDoesNotWaitForDirectWorker(t *testing.T) {
	uid := types.UID("uid-sql-independent")
	observedAt := time.Unix(1_752_300_123, 0)
	directStarted := make(chan struct{})
	releaseDirect := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		SQLWorkers:    1,
		Clock:         func() time.Time { return observedAt },
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, DirectSubscription) HostCheck {
			close(directStarted)
			<-releaseDirect
			return HostCheck{Err: "timeout"}
		},
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			return DiscoveryObservation{Ran: true, Writer: "db-2"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	coordinator.Sync(cr, ObservationPlan{Revision: 1, SourceDiscovery: true, Direct: []DirectSubscription{{
		Key:      DirectSubscriptionKey{Lane: "source", Member: "db-1", Coordinate: "instance"},
		Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-directStarted
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return capture.Discovery != nil
	})
	replay := coordinator.Capture(uid, time.Now())
	if capture.Discovery.Writer != "db-2" || capture.Discovery.Source != DiscoverySourceLive ||
		!capture.Discovery.ObservedAt.Equal(observedAt) ||
		!reflect.DeepEqual(replay.Discovery, capture.Discovery) || replay.Token != capture.Token {
		t.Fatalf("typed result did not replay independently: first=%#v replay=%#v", capture, replay)
	}
	coordinator.Ack(uid, capture.Token)
	if after := coordinator.Capture(uid, time.Now()); after.Discovery != nil {
		t.Fatalf("checkpointed discovery replayed: %#v", after.Discovery)
	}
	close(releaseDirect)
}

// A fresh SQL result from an old plan revision cannot replace the current pending result.
func TestCoordinatorRejectsStaleSQLRevisionResult(t *testing.T) {
	uid := types.UID("uid-sql-revision")
	oldStarted := make(chan struct{})
	releaseOld := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		SQLWorkers: 2,
		SourceDiscoveryExecutor: func(_ context.Context, cr *v1alpha1.PgBouncerAurora) DiscoveryObservation {
			mu.Lock()
			calls++
			mu.Unlock()
			if cr.Annotations["revision"] == "old" {
				close(oldStarted)
				<-releaseOld
				return DiscoveryObservation{Ran: true, Writer: "old"}
			}
			return DiscoveryObservation{Ran: true, Writer: "new"}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ns", Name: "sample", UID: uid, Annotations: map[string]string{"revision": "old"},
	}}
	oldPlan := ObservationPlan{Revision: 1, SourceDiscovery: true}
	coordinator.Sync(cr, oldPlan)
	<-oldStarted
	coordinator.Sync(cr, oldPlan)
	coordinator.Sync(cr, oldPlan)
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	if calls != 1 {
		mu.Unlock()
		t.Fatalf("source discovery calls while in flight = %d, want 1", calls)
	}
	mu.Unlock()
	next := cr.DeepCopy()
	next.Annotations["revision"] = "new"
	coordinator.Sync(next, ObservationPlan{Revision: 2, SourceDiscovery: true})
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		return capture.Discovery != nil && capture.Discovery.Writer == "new"
	})
	close(releaseOld)
	time.Sleep(20 * time.Millisecond)
	if after := coordinator.Capture(uid, time.Now()); after.Discovery == nil || after.Discovery.Writer != "new" || after.Token != capture.Token {
		t.Fatalf("stale SQL result entered capture: first=%#v after=%#v", capture, after)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Fatalf("source discovery calls across revisions = %d, want 2", calls)
	}
}

// The dormant plan builder derives every direct wire from durable topology and coordinates.
func TestBuildObservationPlanUsesDurableCoordinates(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := cachedMonitorResource()
	cr.UID = "uid-plan"
	cr.Spec.Discovery.ClusterName = "sample"
	cr.Spec.Discovery.EndpointDomain = "example"
	cr.Status.BlueGreen.Phase = v1alpha1.BlueGreenSettling
	setTargetDiscoveryCheckpoint(cr, "green-writer", []string{"green-reader"}, map[string]string{
		"green-writer": "green-writer.example",
		"green-reader": "green-reader.example",
	})
	cr.Status.BlueGreen.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: []v1alpha1.BlueGreenMemberCoordinateStatus{
		{
			DeploymentIdentifier: "bgd-probe-1", Lane: v1alpha1.BlueGreenLaneTarget, ObservedLabel: "green-writer",
			Endpoint: "green-writer.example", Address: "10.0.0.2", ActiveCoordinate: "10.0.0.2", Port: 5432,
			CoordinatePhase: v1alpha1.BlueGreenCoordinateIPVerified,
			Candidate:       &v1alpha1.BlueGreenCoordinateCandidateStatus{Address: "10.0.0.3", Port: 5432},
		},
	}}
	plan := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(cr, now)
	got := map[DirectSubscriptionKey]DirectSubscription{}
	for _, subscription := range plan.Direct {
		got[subscription.Key] = subscription
	}
	want := map[DirectSubscriptionKey]string{
		{Lane: "source", Member: cr.Status.Topology.Writer, Coordinate: "instance"}: instanceEndpoint(cr.Status.Topology.Writer, cr.Spec.Discovery.EndpointDomain),
		{Lane: "target", Member: "green-writer", Coordinate: "active"}:              "10.0.0.2",
		{Lane: "target", Member: "green-writer", Coordinate: "candidate"}:           "10.0.0.3",
		{Lane: "target", Member: "green-writer", Coordinate: "dns"}:                 "green-writer.example",
		{Lane: "target", Member: "green-reader", Coordinate: "dns"}:                 "green-reader.example",
		{Lane: "handoff", Member: "cluster:writer", Coordinate: "cluster"}:          "sample.cluster-example",
		{Lane: "handoff", Member: "cluster:reader", Coordinate: "cluster-ro"}:       "sample.cluster-ro-example",
	}
	for key, endpoint := range want {
		subscription, ok := got[key]
		if !ok || subscription.Endpoint != endpoint || subscription.Cadence != 100*time.Millisecond {
			t.Fatalf("subscription %v = %+v, want endpoint=%s cadence=100ms", key, subscription, endpoint)
		}
	}
	if got[DirectSubscriptionKey{Lane: "target", Member: "green-writer", Coordinate: "active"}].Priority != 1 ||
		got[DirectSubscriptionKey{Lane: "target", Member: "green-writer", Coordinate: "dns"}].Priority != 1 ||
		got[DirectSubscriptionKey{Lane: "handoff", Member: "cluster:writer", Coordinate: "cluster"}].Priority != 1 {
		t.Fatalf("critical writer subscriptions were not prioritized: %#v", got)
	}
	if plan.Revision == 0 {
		t.Fatal("durable plan revision must never be zero")
	}
	replay := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(cr.DeepCopy(), now.Add(time.Hour))
	if replay.Revision != plan.Revision || !reflect.DeepEqual(replay.Direct, plan.Direct) {
		t.Fatalf("wall clock changed a durable plan: first=%#v replay=%#v", plan, replay)
	}
	changedSource := cr.DeepCopy()
	changedSource.Spec.Discovery.ClusterName = "replacement"
	if next := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(changedSource, now); next.Revision == plan.Revision {
		t.Fatal("source discovery endpoint change did not fence the old SQL attempt")
	}
	refreshedTarget := cr.DeepCopy()
	refreshedAt := metav1.NewTime(cr.Status.BlueGreen.TargetDiscovery.ObservedAt.Add(time.Second))
	refreshedTarget.Status.BlueGreen.TargetDiscovery.ObservedAt = &refreshedAt
	if next := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(refreshedTarget, now); next.Revision != plan.Revision {
		t.Fatal("timestamp-only target discovery refresh reset direct monitor revision")
	}
	changed := cr.DeepCopy()
	changed.Status.BlueGreen.CompletionSource = "metadataFunc"
	completedAt := metav1.NewTime(now)
	changed.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		State: v1alpha1.BlueGreenMetadataFuncCompleted, ObservedAt: &completedAt,
	}
	terminal := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(changed, now)
	if terminal.Revision == plan.Revision {
		t.Fatal("terminal latch did not fence pre-completion direct samples")
	}
	discoveredAt := metav1.NewTime(now.Add(time.Second))
	changed.Status.Topology.LastDiscovery.ObservedAt = &discoveredAt
	jumpTwo := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(changed, now)
	if jumpTwo.Revision == terminal.Revision {
		t.Fatal("post-completion source discovery did not open a new Jump 2 revision")
	}
	restampedAt := metav1.NewTime(now.Add(2 * time.Second))
	changed.Status.Topology.LastDiscovery.ObservedAt = &restampedAt
	if next := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(changed, now); next.Revision != jumpTwo.Revision {
		t.Fatal("later source discovery timestamp reset the established Jump 2 revision")
	}
}

// Legacy Stable failover facts still restore the fast old/new writer plan.
func TestBuildObservationPlanRestoresLegacyFailoverWindow(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := cachedMonitorResource()
	cr.Status.BlueGreen = v1alpha1.BlueGreenStatus{}
	switchedAt := metav1.NewTime(now.Add(-time.Second))
	cr.Status.Failover = v1alpha1.FailoverStatus{
		Phase: v1alpha1.FailoverStable, OldWriter: cr.Status.Topology.Writer, NewWriter: "db-new", SwitchedAt: &switchedAt,
	}
	plan := (Observer{MonitorInterval: 10 * time.Second}).buildObservationPlan(cr, now)
	found := 0
	for _, subscription := range plan.Direct {
		if subscription.Key.Member == cr.Status.Failover.OldWriter || subscription.Key.Member == cr.Status.Failover.NewWriter {
			found++
			if subscription.Cadence != 100*time.Millisecond || subscription.Priority != 1 {
				t.Fatalf("legacy failover subscription = %+v, want fast critical", subscription)
			}
		}
	}
	if found != 2 {
		t.Fatalf("legacy failover writer subscriptions = %d, want 2", found)
	}
}

// A DNS answer creates one direct verification task that survives a same-revision Sync.
func TestCoordinatorVerifiesDiscoveredIPAcrossSync(t *testing.T) {
	uid := types.UID("uid-discovered")
	ipStarted := make(chan struct{})
	releaseIP := make(chan struct{})
	coordinator := NewObservationCoordinator(CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription DirectSubscription) HostCheck {
			if subscription.Endpoint == "green.example" {
				return HostCheck{Reachable: true, Identity: "green", Address: "10.0.0.9", Port: 5432}
			}
			close(ipStarted)
			<-releaseIP
			return HostCheck{Reachable: true, Identity: "green", Address: "10.0.0.9", Port: 5432}
		},
	})
	startCoordinatorTest(t, coordinator)
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "sample", UID: uid}}
	plan := ObservationPlan{Revision: 7, Direct: []DirectSubscription{{
		Key:      DirectSubscriptionKey{Lane: "target", Member: "green", Coordinate: "dns"},
		Endpoint: "green.example", Port: 5432, ExpectedIdentity: "green", Cadence: time.Hour, Revision: 7,
	}}}
	coordinator.Sync(cr, plan)
	<-ipStarted
	coordinator.Sync(cr, plan)
	close(releaseIP)
	discoveredKey := DirectSubscriptionKey{Lane: "target", Member: "green", Coordinate: "discovered"}
	capture := waitCoordinatorCapture(t, coordinator, uid, func(capture ObservationCapture) bool {
		level, ok := capture.DirectLevels.Samples[discoveredKey]
		return ok && level.Endpoint == "10.0.0.9"
	})
	if len(capture.DirectEdges) != 2 || capture.DirectEdges[1].Key != discoveredKey {
		t.Fatalf("DNS and direct verification edges = %#v", capture.DirectEdges)
	}
}
