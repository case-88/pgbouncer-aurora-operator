package runtime

import (
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func TestPlanDesiredStateChangedIgnoresStrippedWriterMembership(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-writer"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-writer",
		Role:         v1alpha1.RoleWriter,
	}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: domain.RoleWriter},
		}},
		// This is the intentional writer-mode apply shape.
		Membership: domain.ServiceMembership{},
	}
	if planDesiredStateChanged(resource, plan, true) {
		t.Fatal("stable writer-mode plan must not be treated as a routing change")
	}
}

func TestPlanDesiredStateChangedDetectsLogicalWriterChange(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName: "db-new",
		Role:         v1alpha1.RoleWriter,
	}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-new", Role: domain.RoleWriter},
		}},
	}
	if !planDesiredStateChanged(resource, plan, true) {
		t.Fatal("writer-mode plan must detect a logical writer change")
	}
}
