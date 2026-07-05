package controller

import "testing"

func TestApplyCauseForLogUsesOperatorFriendlyNames(t *testing.T) {
	cases := map[string]string{
		"generation-or-never-applied":             "initial-or-spec-change",
		"desired-state-changed":                   "sync-observed-topology",
		"deployment-template-drifted":             "sync-deployment-template",
		"pod-membership-label-drifted":            "sync-live-pod-membership",
		"retained-template-membership-drifted":    "detach-retained-instance-template",
		"service-missing:pg-poc-reader":           "create-service:pg-poc-reader",
		"deployment-missing:pg-poc-pgbouncer-0":   "create-deployment:pg-poc-pgbouncer-0",
		"configmap-missing:pg-poc-pgbouncer-auth": "create-configmap:pg-poc-pgbouncer-auth",
	}
	for reason, want := range cases {
		if got := applyCauseForLog(reason); got != want {
			t.Fatalf("applyCauseForLog(%q) = %q, want %q", reason, got, want)
		}
	}
}

func TestMembershipLogFieldsAreStableStrings(t *testing.T) {
	fields := membershipLogFields(
		[]string{"db-old"},
		[]string{"db-new"},
		[]string{"db-old", "db-reader"},
		[]string{"db-reader", "db-new"},
	)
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
	if got["writerBefore"] != "db-old" || got["writerAfter"] != "db-new" ||
		got["writerAdded"] != "db-new" || got["writerRemoved"] != "db-old" {
		t.Fatalf("writer fields mismatch: %#v", got)
	}
	if got["readerBefore"] != "db-old,db-reader" || got["readerAfter"] != "db-new,db-reader" ||
		got["readerAdded"] != "db-new" || got["readerRemoved"] != "db-old" {
		t.Fatalf("reader fields mismatch: %#v", got)
	}
}
