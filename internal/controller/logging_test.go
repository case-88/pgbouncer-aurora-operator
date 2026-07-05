package controller

import "testing"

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
