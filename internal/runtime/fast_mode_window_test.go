package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

func TestFastModeWindowRegistryKeepsLatestDeadline(t *testing.T) {
	registry := NewFastModeWindowRegistry(logr.Discard())
	key := types.NamespacedName{Namespace: "db-pgbouncer", Name: "pg-poc"}
	now := time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC)
	first := metav1.NewTime(now.Add(30 * time.Second))
	later := metav1.NewTime(now.Add(2 * time.Minute))
	earlier := metav1.NewTime(now.Add(10 * time.Second))

	registry.Activate(key, &first)
	registry.Activate(key, &earlier)
	if got := registry.Snapshot(now); len(got) != 1 || got[0] != key {
		t.Fatalf("earlier update must not remove active window: %#v", got)
	}
	registry.Activate(key, &later)
	if got := registry.Snapshot(now.Add(31 * time.Second)); len(got) != 1 || got[0] != key {
		t.Fatalf("later update must extend active window: %#v", got)
	}
	if got := registry.Snapshot(now.Add(2*time.Minute + time.Second)); len(got) != 0 {
		t.Fatalf("expired window must be removed: %#v", got)
	}
}

func TestReconcilerRegistersFailoverAndBlueGreenWindowImmediately(t *testing.T) {
	registry := NewFastModeWindowRegistry(logr.Discard())
	reconciler := &PgBouncerAuroraReconciler{FastModeWindows: registry}
	now := metav1.NewTime(time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC))
	failoverExpiry := metav1.NewTime(now.Add(30 * time.Second))
	blueGreenExpiry := metav1.NewTime(now.Add(2 * time.Minute))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Name = "pg-poc"
	resource.Namespace = "db-pgbouncer"
	resource.Status.FailoverWindow.ExpiresAt = &failoverExpiry
	reconciler.registerFastModeWindow(resource, now)

	scheduler := &Scheduler{FastModeWindows: registry}
	key := types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}
	if got := scheduler.FastModeWindows.Snapshot(now.Time); len(got) != 1 || got[0] != key {
		t.Fatalf("failover window must be visible to scheduler immediately: %#v", got)
	}

	resource.Status.BlueGreenWindow.ExpiresAt = &blueGreenExpiry
	reconciler.registerFastModeWindow(resource, now)
	if got := registry.expiry(key); !got.Equal(blueGreenExpiry.Time) {
		t.Fatalf("combined fast window must keep later blue/green expiry: %s", got)
	}
}

func TestFastModeWindowRegistryReportsInFlightWindowAsActive(t *testing.T) {
	registry := NewFastModeWindowRegistry(logr.Discard())
	key := types.NamespacedName{Namespace: "db-pgbouncer", Name: "pg-poc"}
	now := time.Date(2026, 7, 11, 1, 0, 0, 0, time.UTC)
	expires := metav1.NewTime(now.Add(30 * time.Second))
	registry.Activate(key, &expires)

	if !registry.IsActive(key, now) {
		t.Fatalf("in-flight window should remain active before its expiry")
	}
	if registry.IsActive(key, expires.Time) {
		t.Fatalf("window should not remain active at its expiry")
	}
}

func TestSchedulerPreservesInFlightWindowBeforeStatusPersistence(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	now := metav1.Now()
	resource.Status.ObservedGeneration = resource.Generation
	resource.Status.LastDiscoveryTime = &now
	resource.Status.LastMonitorTime = &now

	registry := NewFastModeWindowRegistry(logr.Discard())
	key := types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}
	expires := metav1.NewTime(time.Now().Add(30 * time.Second))
	registry.Activate(key, &expires)

	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(resource).Build()
	scheduler := &Scheduler{
		Client:          c,
		APIReader:       c,
		Events:          make(chan event.GenericEvent, 4),
		Namespace:       resource.Namespace,
		WatchName:       "*",
		FastModeWindows: registry,
	}

	scheduler.enqueueDueReconciles(ctx)
	if !registry.IsActive(key, time.Now()) {
		t.Fatalf("due scheduler pass must preserve an in-flight window")
	}
	scheduler.enqueueFailoverWindow(ctx)
	if !registry.IsActive(key, time.Now()) {
		t.Fatalf("fast-lane scheduler pass must preserve an in-flight window")
	}
}

func (r *FastModeWindowRegistry) expiry(key types.NamespacedName) time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.keys[key]
}
