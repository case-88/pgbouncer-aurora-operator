package runtime

import (
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func fieldsToMap(t *testing.T, fields []any) map[string]string {
	t.Helper()
	got := map[string]string{}
	for i := 0; i < len(fields); i += 2 {
		key, ok := fields[i].(string)
		if !ok {
			t.Fatalf("field key %d is %T", i, fields[i])
		}
		value, ok := fields[i+1].(string)
		if !ok {
			t.Fatalf("field value %q is %T", key, fields[i+1])
		}
		got[key] = value
	}
	return got
}

func TestMembershipTransitionFieldsOnlyEmitsChanges(t *testing.T) {
	got := fieldsToMap(t, membershipTransitionFields(
		[]string{"db-old"},
		[]string{"db-new"},
		[]string{"db-old", "db-reader"},
		[]string{"db-reader", "db-new"},
	))
	if got["writer"] != "db-old -> db-new" {
		t.Fatalf("writer transition mismatch: %#v", got)
	}
	if got["readersAdded"] != "db-new" || got["readersRemoved"] != "db-old" {
		t.Fatalf("reader change mismatch: %#v", got)
	}
}

func TestMembershipTransitionFieldsStaysSilentWhenUnchanged(t *testing.T) {
	got := membershipTransitionFields(
		[]string{"db-writer"},
		[]string{"db-writer"},
		[]string{"db-reader"},
		[]string{"db-reader"},
	)
	if len(got) != 0 {
		t.Fatalf("expected no fields for an unchanged membership, got %#v", got)
	}
}

func TestTopologyEventMessageReadsAsAnEvent(t *testing.T) {
	msg := topologyEventMessage(topologyEventLog{Event: "failover", OldWriter: "pg-poc-0", NewWriter: "pg-poc-1"})
	if msg != "failover: writer pg-poc-0 -> pg-poc-1" {
		t.Fatalf("failover message mismatch: %q", msg)
	}
	msg = topologyEventMessage(topologyEventLog{Event: "reader_added", AddedReaders: []string{"pg-poc-2"}})
	if msg != "reader added: pg-poc-2, traffic off until healthy" {
		t.Fatalf("reader add message mismatch: %q", msg)
	}
}

func TestTopologyEventMessageReportsRDSDeletingTrafficDisable(t *testing.T) {
	report := topologyEventLog{Event: "reader_removed", RemovedReaders: []string{"pg-poc-2"}}
	plan := control.Output{TrafficForceNone: []string{"pg-poc-2"}}
	missing := []v1alpha1.MissingInstanceStatus{{
		InstanceName: "pg-poc-2",
		Reason:       v1alpha1.MissingInstanceReasonRDSDeleting,
	}}

	got := topologyEventMessageForPlan(report, plan, missing)
	if got != "reader deleted: pg-poc-2, traffic disabled (found rds instance status: deleting)" {
		t.Fatalf("rds deleting removal message = %q", got)
	}
}

func TestApplyLogMessageUsesOperatorTerms(t *testing.T) {
	cases := map[string]string{
		applyReasonGenerationOrNeverApplied:           "spec applied",
		applyReasonDesiredStateChanged:                "routing state applied",
		applyReasonConfigMapUpdated:                   "config updated",
		applyReasonDeploymentTemplateUpdated:          "deployment templates updated",
		applyReasonRetainedInstanceDetached:           "retained instance detached from traffic",
		applyReasonStaleRoleServiceExists:             "stale service cleaned up",
		applyReasonServiceUpdated:                     "services updated",
		applyReasonPodLabelsUpdated:                   "pod labels updated",
		"deployment" + applyReasonMissingSuffix + "x": "deployment created",
	}
	for cause, want := range cases {
		if strings.Contains(cause, "drift") {
			t.Fatalf("apply cause should not use implementation wording: %q", cause)
		}
		got := applyLogMessage(cause)
		if got != want {
			t.Fatalf("apply message for %q = %q, want %q", cause, got, want)
		}
		if strings.Contains(got, "drift") {
			t.Fatalf("apply message should not use implementation wording: %q", got)
		}
	}
}

func TestTrafficDetachFieldsReportsRDSDeletingCause(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	plan := control.Output{TrafficForceNone: []string{"pg-poc-2"}}
	missing := []v1alpha1.MissingInstanceStatus{{
		InstanceName: "pg-poc-2",
		Reason:       v1alpha1.MissingInstanceReasonRDSDeleting,
	}}

	got := fieldsToMap(t, trafficDetachFields(resource, plan, missing, metav1.Now()))
	if got["trafficNone"] != "pg-poc-2" || got["trafficNoneCause"] != "rds-deleting" || got["trafficNoneDetail"] != "pg-poc-2:rds-deleting" {
		t.Fatalf("traffic none fields mismatch: %#v", got)
	}
}

func TestApplyTargetFieldsShowsDesiredMembership(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-0", Role: domain.RoleWriter},
			Healthy:             true,
			ReadyReplicas:       1,
			PodsReady:           true,
		}, {
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-1", Role: domain.RoleReader},
			Healthy:             true,
			ReadyReplicas:       1,
			PodsReady:           true,
		}, {
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-2", Role: domain.RoleReader},
			Healthy:             false,
			ReadyReplicas:       2,
			PodsReady:           true,
		}},
		Membership: domain.ServiceMembership{
			Writer: []string{"pg-poc-0"},
			Reader: []string{"pg-poc-2", "pg-poc-1"},
		},
	}
	got := fieldsToMap(t, applyTargetFields(plan, plan.Membership.Writer))
	if got["targetWriter"] != "pg-poc-0" {
		t.Fatalf("target writer mismatch: %#v", got)
	}
	if got["targetReaders"] != "pg-poc-1,pg-poc-2" {
		t.Fatalf("target readers mismatch: %#v", got)
	}
	if got["trafficReaders"] != "pg-poc-1" || got["waitingReaders"] != "pg-poc-2" {
		t.Fatalf("reader traffic fields mismatch: %#v", got)
	}
}

func TestApplyTargetFieldsUsesSemanticWriterInWriterMode(t *testing.T) {
	// Writer mode: Membership.Writer is stripped to nil before apply; the
	// semantic writer must still be printed instead of an empty target.
	stripped := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-0", Role: domain.RoleWriter},
			Healthy:             true,
		}},
	}
	semanticWriter, ok := writerMembershipForComparison(stripped, true)
	if !ok || len(semanticWriter) != 1 || semanticWriter[0] != "pg-poc-0" {
		t.Fatalf("semantic writer derivation = %v, ok=%v", semanticWriter, ok)
	}
	got := fieldsToMap(t, applyTargetFields(stripped, semanticWriter))
	if got["targetWriter"] != "pg-poc-0" {
		t.Fatalf("stripped plan must not erase the writer from logs: %#v", got)
	}
}

func TestHealthDiffForLogSeparatesHealthReadinessAndFailureChanges(t *testing.T) {
	diff := healthDiffForLog([]v1alpha1.InstanceStatus{{
		InstanceName:    "pg-poc-1",
		Healthy:         false,
		ReadyReplicas:   2,
		DesiredReplicas: 2,
		FailureKind:     "connect-failed",
	}}, []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "pg-poc-1"},
		Healthy:             true,
		ReadyReplicas:       3,
		Replicas:            2,
		FailureKind:         "",
	}})
	if len(diff.Healthy) != 1 || diff.Healthy[0].Name != "pg-poc-1" || !diff.Healthy[0].Healthy || diff.Healthy[0].Joined {
		t.Fatalf("healthy diff mismatch: %#v", diff)
	}
	if len(diff.ReadyChanged) != 1 || diff.ReadyChanged[0] != "pg-poc-1:ready=2/2->3/2" {
		t.Fatalf("ready diff mismatch: %#v", diff)
	}
	if len(diff.FailureChanged) != 1 || diff.FailureChanged[0] != "pg-poc-1:failureKind=connect-failed->none" {
		t.Fatalf("failure diff mismatch: %#v", diff)
	}
}

func TestApplyLogMessageReportsReaderTrafficEnabled(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "pg-poc-2",
		Role:          v1alpha1.RoleReader,
		Healthy:       false,
		ReadyReplicas: 2,
	}}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-2", Role: domain.RoleReader},
			Healthy:             true,
			ReadyReplicas:       2,
			PodsReady:           true,
		}},
		Membership: domain.ServiceMembership{Reader: []string{"pg-poc-2"}},
	}
	// Reader traffic open is a live Pod-label patch now, reported under the
	// pod-labels cause without a "(deployment rollout)" suffix.
	got := applyLogMessageForPlan(resource, plan, applyReasonPodLabelsUpdated, "")
	if got != "reader traffic enabled: pg-poc-2" {
		t.Fatalf("traffic enabled message mismatch: %q", got)
	}
}

func TestDiscoveryTopologyMessageDescribesFailover(t *testing.T) {
	previous := []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "pg-poc-1", Role: v1alpha1.RoleWriter},
		{InstanceName: "pg-poc-0", Role: v1alpha1.RoleReader},
	}
	// old writer vanished from discovery at detection time
	instances := []domain.InstanceObservation{{Name: "pg-poc-0", Role: domain.RoleWriter}}
	got := discoveryTopologyMessage(control.DecideDiscoveryTopology(instances, previous))
	want := "failover detected: writer pg-poc-1 -> pg-poc-0, old writer missing from discovery (now 1w/0r)"
	if got != want {
		t.Fatalf("failover message = %q, want %q", got, want)
	}

	// old writer still visible: no missing clause
	instances = []domain.InstanceObservation{
		{Name: "pg-poc-0", Role: domain.RoleWriter},
		{Name: "pg-poc-1", Role: domain.RoleReader},
	}
	got = discoveryTopologyMessage(control.DecideDiscoveryTopology(instances, previous))
	if got != "failover detected: writer pg-poc-1 -> pg-poc-0 (now 1w/1r)" {
		t.Fatalf("failover message with visible old writer = %q", got)
	}
}

func TestDiscoveryTopologyMessageDescribesReaderJoinAndMissing(t *testing.T) {
	previous := []v1alpha1.InstanceTopologyStatus{
		{InstanceName: "pg-poc-0", Role: v1alpha1.RoleWriter},
		{InstanceName: "pg-poc-1", Role: v1alpha1.RoleReader},
	}
	instances := []domain.InstanceObservation{
		{Name: "pg-poc-0", Role: domain.RoleWriter},
		{Name: "pg-poc-2", Role: domain.RoleReader},
	}
	got := discoveryTopologyMessage(control.DecideDiscoveryTopology(instances, previous))
	want := "reader joined: pg-poc-2; reader missing from discovery: pg-poc-1 (now 1w/1r)"
	if got != want {
		t.Fatalf("reader change message = %q, want %q", got, want)
	}
}

func TestFallbackTransitionMessage(t *testing.T) {
	plan := control.Output{Membership: domain.ServiceMembership{Writer: []string{"pg-poc-1"}}}
	if got := fallbackTransitionMessage(false, true, plan, plan.Membership.Writer); got != "reader fallback started: reader service now routes to writer pg-poc-1" {
		t.Fatalf("fallback start message = %q", got)
	}
	recovered := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "pg-poc-0", Role: domain.RoleReader},
			Healthy:             true,
			ReadyReplicas:       1,
			PodsReady:           true,
		}},
		Membership: domain.ServiceMembership{Writer: []string{"pg-poc-1"}, Reader: []string{"pg-poc-0"}},
	}
	if got := fallbackTransitionMessage(true, false, recovered, recovered.Membership.Writer); got != "reader fallback ended: reader traffic restored to pg-poc-0" {
		t.Fatalf("fallback end message = %q", got)
	}
	if got := fallbackTransitionMessage(true, true, recovered, recovered.Membership.Writer); got != "" {
		t.Fatalf("no transition should be silent, got %q", got)
	}
}

func TestFallbackTransitionMessageNeverPrintsWriterNoneInWriterMode(t *testing.T) {
	// Writer mode strips Membership.Writer before apply. The fallback log must
	// use the semantic writer derived from the plan instances — printing
	// "writer none" while <cr>-writer is the actual fallback target was the
	// lossy-projection defect.
	stripped := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "aurora-writer-1", Role: domain.RoleWriter},
			Healthy:             true,
		}},
	}
	semanticWriter, ok := writerMembershipForComparison(stripped, true)
	if !ok {
		t.Fatalf("semantic writer must be derivable from the plan instances")
	}
	got := fallbackTransitionMessage(false, true, stripped, semanticWriter)
	want := "reader fallback started: reader service now routes to writer aurora-writer-1"
	if got != want {
		t.Fatalf("fallback start message = %q, want %q", got, want)
	}
}

func TestTopologyEventMessageForPlanDescribesFailoverBothMoves(t *testing.T) {
	report := topologyEventLog{Event: "failover", OldWriter: "pg-poc-1", NewWriter: "pg-poc-0"}
	staged := control.Output{Membership: domain.ServiceMembership{Writer: []string{"pg-poc-0"}, Reader: []string{"pg-poc-1"}}}
	got := topologyEventMessageForPlan(report, staged, nil)
	want := "failover applied: writer pg-poc-0 registered; old writer pg-poc-1 staged as reader, traffic off until healthy"
	if got != want {
		t.Fatalf("failover applied message = %q, want %q", got, want)
	}
}
