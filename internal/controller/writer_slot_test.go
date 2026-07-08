package controller

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

func blueGreenWindowResource(now metav1.Time, windowOpen bool) *v1alpha1.PgBouncerAurora {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Name = "pg"
	resource.Status.LastAppliedMembership.Writer = []string{"pg-0"}
	if windowOpen {
		expires := metav1.NewTime(now.Add(time.Minute))
		resource.Status.BlueGreenWindow = v1alpha1.BlueGreenWindowStatus{
			Reason:    "test",
			StartedAt: now.DeepCopy(),
			ExpiresAt: &expires,
		}
	}
	return resource
}

// A confirmed blue/green switchover changes the writer; the failover window
// must not also open for that same transition. failoverWindowStatus stays in
// the controller; the blue/green window state machine now lives in
// internal/topology (see conduct_test.go).
func TestFailoverWindowSuppressedWhileBlueGreenWindowActive(t *testing.T) {
	now := metav1.Now()
	resource := blueGreenWindowResource(now, true)
	discovery := domain.DiscoveryResult{
		Trusted: true,
		Instances: []domain.InstanceObservation{
			{Name: "pg-1", Endpoint: "pg-1.x.rds", Role: v1alpha1.RoleWriter},
		},
	}
	window := topology.FailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, discovery, topology.Output{}, now)
	if window.ExpiresAt != nil {
		t.Fatalf("failover window must stay closed during a blue/green window: %+v", window)
	}

	resource = blueGreenWindowResource(now, false)
	window = topology.FailoverWindowStatus(v1alpha1.FailoverWindowStatus{}, resource, discovery, topology.Output{}, now)
	if window.ExpiresAt == nil {
		t.Fatalf("without a blue/green window the same writer change must open the failover window")
	}
}
