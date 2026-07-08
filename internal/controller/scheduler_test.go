package controller

import (
	"context"
	"github.com/go-logr/logr"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

func TestSchedulerEnqueuesDueResources(t *testing.T) {
	scheme := testScheme(t)
	due := sampleResource()
	due.Name = "due"
	due.Status.ObservedGeneration = due.Generation
	old := metav1.NewTime(time.Now().Add(-time.Minute))
	due.Status.LastDiscoveryTime = &old
	due.Status.LastMonitorTime = &old

	notDue := sampleResource()
	notDue.Name = "not-due"
	notDue.Status.ObservedGeneration = notDue.Generation
	now := metav1.Now()
	notDue.Status.LastDiscoveryTime = &now
	notDue.Status.LastMonitorTime = &now
	notDue.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	notDue.Status.Instances = []v1alpha1.InstanceStatus{{InstanceName: "db-1", Healthy: true}}

	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(due, notDue).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client: c,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Events:    events,
		Namespace: due.Namespace,
		WatchName: "*",
	}
	scheduler.enqueueDue(context.Background())

	requireEvent(t, events, "due")
}

func TestDiscoveryDueRespectsIntervalAfterInitialFailure(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastKnownTopology.Instances = nil

	if observe.DiscoveryDue(resource, now) {
		t.Fatalf("discovery should wait for interval after failed initial discovery")
	}

	stale := metav1.Time{Time: now.Add(-observe.DiscoveryInterval(resource))}
	resource.Status.LastDiscoveryTime = &stale
	if !observe.DiscoveryDue(resource, now) {
		t.Fatalf("discovery should be due after interval")
	}
}

func TestFailoverWindowUsesHardRefreshInterval(t *testing.T) {
	now := metav1.Now()
	last := metav1.NewTime(now.Add(-2 * observe.FailoverRefreshInterval))
	expires := metav1.NewTime(now.Add(10 * time.Second))
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastDiscoveryTime = &last
	resource.Status.LastMonitorTime = &last
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{InstanceName: "db-1", Healthy: true}}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{OldWriter: "db-old", NewWriter: "db-1", StartedAt: &last, ExpiresAt: &expires}

	if !observe.DiscoveryDue(resource, now) {
		t.Fatalf("discovery should use failover hard refresh interval")
	}
	if !observe.MonitorDue(resource, now) {
		t.Fatalf("monitor should use failover hard refresh interval")
	}

	expired := metav1.NewTime(now.Add(-time.Second))
	resource.Status.FailoverWindow.ExpiresAt = &expired
	if observe.DiscoveryDue(resource, now) {
		t.Fatalf("expired failover window should restore discovery interval")
	}
	if observe.MonitorDue(resource, now) {
		t.Fatalf("expired failover window should restore monitor interval")
	}
}

func TestSchedulerFailoverFastLaneIsolatesActiveWindow(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	old := metav1.NewTime(time.Now().Add(-2 * observe.FailoverRefreshInterval))
	expires := metav1.NewTime(time.Now().Add(topology.DefaultFailoverWindow))
	resource.Status.LastDiscoveryTime = &old
	resource.Status.LastMonitorTime = &old
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleWriter,
	}}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		OldWriter: "db-old",
		NewWriter: "db-new",
		StartedAt: &old,
		ExpiresAt: &expires,
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client: c,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Events:    events,
		Namespace: resource.Namespace,
		WatchName: "*",
	}

	scheduler.enqueueDue(ctx)
	if len(events) != 0 {
		t.Fatalf("normal lane should not schedule active failover CR, got %d events", len(events))
	}
	if len(scheduler.failoverWindowSnapshot()) != 1 {
		t.Fatalf("active failover CR should be registered in fast lane")
	}

	scheduler.enqueueFailoverWindow(ctx)
	requireEvent(t, events, resource.Name)
}

func TestSchedulerMonitorStatusSkipsStaleTopologySnapshot(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	current := sampleResource()
	oldTopology := []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	newTopology := []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	current.Status.LastKnownTopology.Instances = newTopology
	current.Status.TopologyHash = domain.HashObject(newTopology)
	current.Status.Instances = []v1alpha1.InstanceStatus{{InstanceName: "db-new", Healthy: true}}
	oldSnapshot := current.DeepCopy()
	oldSnapshot.Status.LastKnownTopology.Instances = oldTopology
	oldSnapshot.Status.TopologyHash = domain.HashObject(oldTopology)
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(current).Build()
	scheduler := Scheduler{Client: c}
	oldDiscovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleWriter}}}
	oldPlan := topology.Output{Instances: []domain.InstancePlan{{InstanceObservation: oldDiscovery.Instances[0], Healthy: true}}}

	if err := scheduler.updateMonitorStatus(ctx, logr.Discard(), oldSnapshot, oldDiscovery, oldPlan, "", metav1.Now()); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: current.Name, Namespace: current.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Status.Instances) != 1 || updated.Status.Instances[0].InstanceName != "db-new" {
		t.Fatalf("stale monitor update overwrote current status: %#v", updated.Status.Instances)
	}
	if updated.Status.LastMonitorTime != nil {
		t.Fatalf("stale monitor update should not refresh LastMonitorTime: %#v", updated.Status.LastMonitorTime)
	}
}

func TestSchedulerDiscoveryStatusOpensFailoverWindow(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	scheduler := Scheduler{Client: c}
	now := metav1.Now()
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
		Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter,
	}}}

	if err := scheduler.updateDiscoveryStatus(ctx, resource, discovery, nil, false, now); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	window := updated.Status.FailoverWindow
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("failover window was not opened: %#v", window)
	}
	if got := window.ExpiresAt.Sub(window.StartedAt.Time); got != topology.DefaultFailoverWindow {
		t.Fatalf("failover window duration = %s, want %s", got, topology.DefaultFailoverWindow)
	}
}

func TestSchedulerDiscoveryStatusOpensFailoverWindowFromFreshRDSWriterHint(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	scheduler := Scheduler{Client: c}
	now := metav1.Now()
	discovery := domain.DiscoveryResult{
		Trusted: false,
		Instances: []domain.InstanceObservation{
			{Name: "db-old", Endpoint: "db-old.example", Port: 5432},
			{Name: "db-new", Endpoint: "db-new.example", Port: 5432},
		},
		RDSMetadataFresh: true,
		RDSMetadata: []domain.RDSMetadataObservation{
			{InstanceName: "db-old", IsClusterWriter: false, ClusterWriterKnown: true},
			{InstanceName: "db-new", IsClusterWriter: true, ClusterWriterKnown: true},
		},
	}

	if err := scheduler.updateDiscoveryStatus(ctx, resource, discovery, nil, false, now); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	window := updated.Status.FailoverWindow
	if window.OldWriter != "db-old" || window.NewWriter != "db-new" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("fresh RDS writer hint should open failover window: %#v", window)
	}
}

func TestSchedulerMonitorStatusSkipsOlderJobSnapshot(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	current := sampleResource()
	current.Status.LastMonitorTime = &metav1.Time{Time: time.Now()}
	current.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	current.Status.TopologyHash = domain.HashObject(current.Status.LastKnownTopology.Instances)
	current.Status.Instances = []v1alpha1.InstanceStatus{{InstanceName: "db-1", Healthy: true, Reason: "new"}}
	oldSnapshot := current.DeepCopy()
	oldDiscovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter}}}
	oldPlan := topology.Output{Instances: []domain.InstancePlan{{InstanceObservation: oldDiscovery.Instances[0], Healthy: false, Reason: "old"}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(current).Build()
	scheduler := Scheduler{Client: c}

	if err := scheduler.updateMonitorStatus(ctx, logr.Discard(), oldSnapshot, oldDiscovery, oldPlan, "", metav1.Time{Time: current.Status.LastMonitorTime.Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: current.Name, Namespace: current.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Status.Instances) != 1 || !updated.Status.Instances[0].Healthy || updated.Status.Instances[0].Reason != "new" {
		t.Fatalf("older monitor job overwrote newer health: %#v", updated.Status.Instances)
	}
}

func TestSchedulerMonitorStatusOpensFailoverWindowOnWriterRoleMismatch(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Monitor.FailureThreshold = 3
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-old", Endpoint: "db-old.example", Port: 5432, Role: v1alpha1.RoleWriter},
		{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleReader},
	}
	resource.Status.TopologyHash = domain.HashObject(resource.Status.LastKnownTopology.Instances)
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
		{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleWriter},
		{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleReader},
	}}
	plan := topology.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleWriter},
		RawHealthy:          false,
		Healthy:             false,
		ConsecutiveFailures: 3,
		Reason:              "role mismatch: discovery=writer monitor=reader",
	}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	scheduler := Scheduler{Client: c}
	now := metav1.Now()

	if err := scheduler.updateMonitorStatus(ctx, logr.Discard(), resource, discovery, plan, "", now); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	window := updated.Status.FailoverWindow
	if window.OldWriter != "db-old" || window.NewWriter != "" || window.StartedAt == nil || window.ExpiresAt == nil {
		t.Fatalf("monitor role mismatch should open failover suspicion window: %#v", window)
	}
}

func TestSchedulerDiscoveryStatusSkipsOlderJobSnapshot(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	current := sampleResource()
	current.Status.LastDiscoveryTime = &metav1.Time{Time: time.Now()}
	current.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	current.Status.TopologyHash = domain.HashObject(current.Status.LastKnownTopology.Instances)
	oldDiscovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "db-old", Endpoint: "db-old.example", Port: 5432, Role: domain.RoleWriter}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(current).Build()
	scheduler := Scheduler{Client: c}

	if err := scheduler.updateDiscoveryStatus(ctx, current.DeepCopy(), oldDiscovery, nil, false, metav1.Time{Time: current.Status.LastDiscoveryTime.Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: current.Name, Namespace: current.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Status.LastKnownTopology.Instances) != 1 || updated.Status.LastKnownTopology.Instances[0].InstanceName != "db-new" {
		t.Fatalf("older discovery job overwrote newer topology: %#v", updated.Status.LastKnownTopology.Instances)
	}
}

func TestSchedulerHonorsWatchName(t *testing.T) {
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Name = "target"
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client: c,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter,
		}}}},
		Events:    events,
		Namespace: resource.Namespace,
		WatchName: "other",
	}
	scheduler.enqueueDue(context.Background())
	if len(scheduler.inFlight) != 0 {
		t.Fatalf("watch-names mismatch should not schedule discovery")
	}
	scheduler.WatchName = "other,target"
	scheduler.enqueueDue(context.Background())
	requireEvent(t, events, "target")
}

func TestSchedulerDiscoveryJobUpdatesTopologyAndEnqueuesReconcile(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client: c,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{
			Name: "db-1", Endpoint: "db-1.example", Port: 5432, Role: domain.RoleWriter, AvailabilityZone: "ap-northeast-2a",
		}}}},
		Events: events,
	}

	scheduler.runDiscoveryJob(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace})

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.LastDiscoveryTime == nil || len(updated.Status.LastKnownTopology.Instances) != 1 {
		t.Fatalf("discovery status not updated: %#v", updated.Status)
	}
	if updated.Status.LastKnownTopology.Instances[0].InstanceName != "db-1" {
		t.Fatalf("topology = %#v", updated.Status.LastKnownTopology.Instances)
	}
	if len(events) != 1 {
		t.Fatalf("expected reconcile event, got %d", len(events))
	}
}

func TestSchedulerDiscoveryJobCountsCachedDiscoveryFailure(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Spec.Discovery.FailureThreshold = 3
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.ConsecutiveDiscoveryFailures = 1
	resource.Status.LastDiscoveryTime = &metav1.Time{Time: time.Now().Add(-observe.DiscoveryInterval(resource))}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName:     "old-db",
		Endpoint:         "old-db.example",
		Port:             5432,
		Role:             v1alpha1.RoleWriter,
		AvailabilityZone: "ap-northeast-2a",
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client:    c,
		Discovery: fakeDiscovery{result: domain.DiscoveryResult{Trusted: false, Reason: "secret not found"}},
		Events:    events,
	}

	scheduler.runDiscoveryJob(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace})

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.ConsecutiveDiscoveryFailures != 2 {
		t.Fatalf("discovery failures = %d", updated.Status.ConsecutiveDiscoveryFailures)
	}
	if !hasCondition(updated.Status.Conditions, "DiscoveryTrusted", metav1.ConditionTrue) {
		t.Fatalf("cached discovery should remain trusted before threshold: %#v", updated.Status.Conditions)
	}
	if len(updated.Status.LastKnownTopology.Instances) != 1 || updated.Status.LastKnownTopology.Instances[0].InstanceName != "old-db" {
		t.Fatalf("cached topology not preserved: %#v", updated.Status.LastKnownTopology.Instances)
	}
	if len(events) != 1 {
		t.Fatalf("expected reconcile event, got %d", len(events))
	}
}

func TestSchedulerMonitorJobUpdatesHealthAndEnqueuesReconcile(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	now := metav1.Now()
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{
		InstanceName: "db-1", Endpoint: "db-1.example", Port: 5432, Role: v1alpha1.RoleWriter, AvailabilityZone: "ap-northeast-2a",
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue, Reason: "DiscoveryTrusted"}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-1", Namespace: resource.Namespace, Labels: map[string]string{
			render.LabelManagedBy: render.ManagedByValue,
			render.LabelCluster:   render.ClusterLabelValue(resource.Name),
			render.LabelInstance:  "db-1",
		}},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource, pod).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client:  c,
		Monitor: fakeMonitor{health: map[string]domain.HealthStatus{"db-1": {Healthy: true, Reason: "healthy", ReadyReplicas: 2, PodsReady: true}}},
		Events:  events,
	}

	scheduler.runMonitorJob(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace})

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.LastMonitorTime == nil || len(updated.Status.Instances) != 1 {
		t.Fatalf("monitor status not updated: %#v", updated.Status)
	}
	if !updated.Status.Instances[0].Healthy || updated.Status.Instances[0].ReadyReplicas != 2 {
		t.Fatalf("instance health = %#v", updated.Status.Instances[0])
	}
	if len(events) != 1 {
		t.Fatalf("expected reconcile event, got %d", len(events))
	}
}

func TestSchedulerMonitorJobSkipsTrafficNoneInstances(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Status.ObservedGeneration = resource.Generation
	old := metav1.NewTime(time.Now().Add(-time.Minute))
	resource.Status.LastDiscoveryTime = &old
	resource.Status.LastMonitorTime = &old
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "db-writer", Endpoint: "db-writer.example", Port: 5432, Role: v1alpha1.RoleWriter},
		{InstanceName: "db-reader", Endpoint: "db-reader.example", Port: 5432, Role: v1alpha1.RoleReader},
	}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName: "db-reader",
		Role:         v1alpha1.RoleReader,
		Reason:       v1alpha1.MissingInstanceReasonRDSDeleting,
		MissingCount: 3,
	}}
	resource.Status.Conditions = []metav1.Condition{{Type: "DiscoveryTrusted", Status: metav1.ConditionTrue, Reason: "DiscoveryTrusted"}}
	monitor := &recordingMonitor{health: map[string]domain.HealthStatus{
		"db-writer": {Healthy: true, Reason: "healthy", ReadyReplicas: 1, PodsReady: true},
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	scheduler := Scheduler{Client: c, Monitor: monitor}

	scheduler.runMonitorJob(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace})

	if len(monitor.instances) != 1 || monitor.instances[0].Name != "db-writer" {
		t.Fatalf("traffic=none reader must not be probed: %#v", monitor.instances)
	}
}

func TestSchedulerMonitorStatusDoesNotPersistReconstructedFailoverWindow(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.LastAppliedMembership.Writer = []string{"db-new"}
	resource.Status.LastAppliedMembership.Reader = []string{"db-new", "db-old"}
	resource.Status.LastKnownTopology.Instances = []v1alpha1.InstanceTopologyStatus{{InstanceName: "db-new", Endpoint: "db-new.example", Port: 5432, Role: v1alpha1.RoleWriter}}
	resource.Status.MissingInstances = []v1alpha1.MissingInstanceStatus{{
		InstanceName:     "db-old",
		Role:             v1alpha1.RoleWriter,
		MissingCount:     5,
		FirstMissingTime: &now,
		LastMissingTime:  &now,
	}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	scheduler := Scheduler{Client: c}
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "db-new", Endpoint: "db-new.example", Port: 5432, Role: domain.RoleWriter}}}
	plan := topology.Output{
		Instances:  []domain.InstancePlan{{InstanceObservation: discovery.Instances[0], Healthy: true, ReadyReplicas: 1}},
		Membership: domain.ServiceMembership{Writer: []string{"db-new"}, Reader: []string{"db-new"}},
	}

	if err := scheduler.updateMonitorStatus(ctx, logr.Discard(), resource, discovery, plan, "", now); err != nil {
		t.Fatal(err)
	}

	updated := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(ctx, types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.FailoverWindow.ExpiresAt != nil {
		t.Fatalf("reconstructed missing-writer window must not be persisted to status: %#v", updated.Status.FailoverWindow)
	}
}

func requireEvent(t *testing.T, events <-chan event.GenericEvent, name string) {
	t.Helper()
	select {
	case got := <-events:
		if got.Object.GetName() != name {
			t.Fatalf("event object = %s, want %s", got.Object.GetName(), name)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for reconcile event for %s", name)
	}
}
