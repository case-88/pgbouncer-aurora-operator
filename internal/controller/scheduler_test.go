package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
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
		Client:    c,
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
		Client:    c,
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

func TestSchedulerHonorsWatchName(t *testing.T) {
	scheme := testScheme(t)
	resource := sampleResource()
	resource.Name = "target"
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	scheduler := Scheduler{
		Client:    c,
		Events:    events,
		Namespace: resource.Namespace,
		WatchName: "other",
	}
	scheduler.enqueueDue(context.Background())
	if len(events) != 0 {
		t.Fatalf("watch-names mismatch should not schedule reconcile")
	}
	scheduler.WatchName = "other,target"
	scheduler.enqueueDue(context.Background())
	requireEvent(t, events, "target")
}

// TestMonitorDiscoveryInstancesSkipsTrafficNone preserves the coverage the old
// scheduler monitor job carried: a reader suppressed to traffic=none by its
// lifecycle (RDS deleting) must be dropped from the monitor target set so the
// pump does not probe an instance being torn down.
func TestMonitorDiscoveryInstancesSkipsTrafficNone(t *testing.T) {
	resource := sampleResource()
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
	discovery := domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
		{Name: "db-writer", Endpoint: "db-writer.example", Port: 5432, Role: domain.RoleWriter},
		{Name: "db-reader", Endpoint: "db-reader.example", Port: 5432, Role: domain.RoleReader},
	}}

	got := monitorDiscoveryInstances(resource, discovery, metav1.Now())
	if len(got) != 1 || got[0].Name != "db-writer" {
		t.Fatalf("traffic=none reader must be excluded from monitor targets: %#v", got)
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
