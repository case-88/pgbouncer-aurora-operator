package runtime

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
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
		t.Fatalf("discovery should use the failover fast-mode interval")
	}
	if !observe.MonitorDue(resource, now) {
		t.Fatalf("monitor should use the failover fast-mode interval")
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
	expires := metav1.NewTime(time.Now().Add(control.DefaultFailoverWindow))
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
	resource.Spec.Agent.Image = "agent:new"
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:old",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 4)
	upgradeRuns := NewAgentUpgradeRuns()
	scheduler := Scheduler{
		Client:           c,
		Events:           events,
		Namespace:        resource.Namespace,
		WatchName:        "*",
		AgentImage:       "agent:new",
		AgentUpgradeRuns: upgradeRuns,
	}

	scheduler.enqueueDue(ctx)
	if len(events) != 0 {
		t.Fatalf("normal lane should not schedule active failover CR, got %d events", len(events))
	}
	if len(scheduler.failoverWindowSnapshot()) != 1 {
		t.Fatalf("active failover CR should be registered in fast lane")
	}
	if upgradeRuns.Pending(client.ObjectKeyFromObject(resource)) {
		t.Fatal("active failover must not schedule an agent upgrade even when the target image changed")
	}
	scheduler.enqueueScheduledReconciles(ctx, true)
	if len(events) != 0 {
		t.Fatalf("startup must defer its upgrade inspection during failover, got %d events", len(events))
	}
	if !upgradeRuns.Pending(client.ObjectKeyFromObject(resource)) {
		t.Fatal("deferred startup inspection must remain pending until failover ends")
	}

	scheduler.enqueueFailoverWindow(ctx)
	requireEvent(t, events, resource.Name)
	if !upgradeRuns.Pending(client.ObjectKeyFromObject(resource)) {
		t.Fatal("failover fast-lane reconcile must not consume the pending startup inspection")
	}
}

func TestAgentUpgradeRunsAreConsumedOnce(t *testing.T) {
	runs := NewAgentUpgradeRuns()
	key := client.ObjectKey{Namespace: "default", Name: "sample"}
	if runs.Consume(types.NamespacedName(key), time.Now()) {
		t.Fatal("unmarked run must stay idle")
	}
	runs.Mark(key)
	if !runs.Consume(types.NamespacedName(key), time.Now()) {
		t.Fatal("marked run was not consumed")
	}
	if runs.Consume(types.NamespacedName(key), time.Now()) {
		t.Fatal("a run must be consumed exactly once")
	}
}

func TestSchedulerMarksAgentUpgradeAtStartup(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:new",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}
	cl := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(resource).Build()
	events := make(chan event.GenericEvent, 1)
	runs := NewAgentUpgradeRuns()
	scheduler := &Scheduler{
		Client:           cl,
		Events:           events,
		Namespace:        resource.Namespace,
		AgentImage:       "agent:new",
		AgentUpgradeRuns: runs,
	}

	scheduler.enqueueScheduledReconciles(ctx, true)
	select {
	case <-events:
	default:
		t.Fatal("startup did not enqueue the CR")
	}
	if !runs.Consume(types.NamespacedName(client.ObjectKeyFromObject(resource)), time.Now()) {
		t.Fatal("startup did not mark an agent upgrade inspection")
	}
}

func TestSchedulerSendsAgentUpgradeToDedicatedChannel(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:new",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}
	now := metav1.Now()
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now
	cl := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(resource).Build()
	normalEvents := make(chan event.GenericEvent, 1)
	upgradeEvents := make(chan event.GenericEvent, 1)
	runs := NewAgentUpgradeRuns()
	scheduler := &Scheduler{
		Client:           cl,
		Events:           normalEvents,
		UpgradeEvents:    upgradeEvents,
		Namespace:        resource.Namespace,
		AgentImage:       "agent:new",
		AgentUpgradeRuns: runs,
	}

	scheduler.enqueueScheduledReconciles(ctx, true)
	if len(normalEvents) != 0 {
		t.Fatalf("startup upgrade must not use the normal reconcile channel, got %d events", len(normalEvents))
	}
	if len(upgradeEvents) != 1 {
		t.Fatalf("startup upgrade must use the dedicated channel, got %d events", len(upgradeEvents))
	}
	if !runs.Pending(client.ObjectKeyFromObject(resource)) {
		t.Fatal("startup upgrade marker must remain pending until the upgrade controller consumes it")
	}
}

func TestAgentUpgradeScheduleDueIgnoresTopologyAndCompatibilityEvents(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:new",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}
	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{
		ExpiresAt: schedulerTimePointer(now.Add(30 * time.Second)),
	}
	resource.Status.AgentCompatibility = v1alpha1.AgentCompatibilityStatus{
		Phase:              v1alpha1.AgentCompatibilityPhaseServingUnknown,
		UnacknowledgedPods: []string{"sample-reader-db-a-new"},
	}

	if agentUpgradeScheduleDue(resource, "agent:new", now) {
		t.Fatal("failover or compatibility state must not schedule an agent upgrade")
	}
}

func TestAgentUpgradeTopologyIdleRejectsFailoverAndBlueGreen(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	resource := sampleResource()
	resource.Status.FailoverWindow.ExpiresAt = schedulerTimePointer(now.Add(30 * time.Second))
	if agentUpgradeTopologyIdle(resource, control.Decision{}, now) {
		t.Fatal("active failover window must defer a scheduled agent upgrade")
	}

	resource.Status.FailoverWindow = v1alpha1.FailoverWindowStatus{}
	if agentUpgradeTopologyIdle(resource, control.Decision{BlueGreen: control.BlueGreenSwitch{Suspected: true}}, now) {
		t.Fatal("new blue/green suspicion must defer a scheduled agent upgrade")
	}
	if agentUpgradeTopologyIdle(resource, control.Decision{BlueGreen: control.BlueGreenSwitch{Confirmed: true}}, now) {
		t.Fatal("confirmed blue/green switch must defer a scheduled agent upgrade")
	}
	if !agentUpgradeTopologyIdle(resource, control.Decision{}, now) {
		t.Fatal("steady topology must allow a scheduled agent upgrade")
	}
}

func TestAgentUpgradeScheduleDueUsesOnlyStartupAndSmartCron(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:      v1alpha1.AgentUpgradeSmart,
		TargetImage: "agent:new",
		Phase:       v1alpha1.AgentUpgradePhaseComplete,
	}

	if agentUpgradeScheduleDue(resource, "agent:new", now) {
		t.Fatal("completed matching target must stay idle")
	}
	if agentUpgradeScheduleDue(resource, "agent:next", now) {
		t.Fatal("target image change alone must not start an upgrade")
	}

	resource.Status.AgentUpgrade.Phase = v1alpha1.AgentUpgradePhaseWaitingForConvergence
	if agentUpgradeScheduleDue(resource, "agent:new", now) {
		t.Fatal("active Smart rollout must not be re-registered on every scheduler tick")
	}
	resource.Spec.Agent.UpgradeWindow = "1 5 * * *"
	resource.Status.AgentUpgrade.Phase = v1alpha1.AgentUpgradePhaseWaitingForWindow
	resource.Status.AgentUpgrade.NextWindowTime = schedulerTimePointer(now.Add(time.Minute))
	if agentUpgradeScheduleDue(resource, "agent:new", now) {
		t.Fatal("closed Smart window must not advance")
	}
	if !agentUpgradeScheduleDue(resource, "agent:new", now.Add(time.Minute)) {
		t.Fatal("matching Smart cron minute must advance")
	}
}

func TestAgentUpgradeScheduleDueInspectsCompletedSmartOncePerCronOccurrence(t *testing.T) {
	now := time.Date(2026, time.July, 11, 5, 0, 0, 0, time.UTC)
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	resource.Spec.Agent.UpgradeWindow = "0 5 * * *"
	resource.Status.AgentUpgrade = v1alpha1.AgentUpgradeStatus{
		Policy:         v1alpha1.AgentUpgradeSmart,
		TargetImage:    "agent:new",
		Phase:          v1alpha1.AgentUpgradePhaseComplete,
		NextWindowTime: schedulerTimePointer(now),
	}
	if !agentUpgradeScheduleDue(resource, "agent:new", now) {
		t.Fatal("cron occurrence must inspect a completed Smart target")
	}

	resource.Status.AgentUpgrade.WindowOpen = true
	resource.Status.AgentUpgrade.NextWindowTime = schedulerTimePointer(now.Add(24 * time.Hour))
	if agentUpgradeScheduleDue(resource, "agent:new", now.Add(30*time.Second)) {
		t.Fatal("the same cron minute must not schedule a second completed inspection")
	}
}

func schedulerTimePointer(value time.Time) *metav1.Time {
	t := metav1.NewTime(value)
	return &t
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
