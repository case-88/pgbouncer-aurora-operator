package controller

import (
	"strings"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/planner"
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

func TestApplyTargetFieldsShowsDesiredMembership(t *testing.T) {
	got := fieldsToMap(t, applyTargetFields(planner.Output{
		Membership: domain.ServiceMembership{
			Writer: []string{"pg-poc-0"},
			Reader: []string{"pg-poc-2", "pg-poc-1"},
		},
	}))
	if got["targetWriter"] != "pg-poc-0" {
		t.Fatalf("target writer mismatch: %#v", got)
	}
	if got["targetReaders"] != "pg-poc-1,pg-poc-2" {
		t.Fatalf("target readers mismatch: %#v", got)
	}
}
