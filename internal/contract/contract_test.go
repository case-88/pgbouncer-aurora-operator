// Tests for the wire contract: encoding round-trips, version defaulting,
// and backward-compatible parsing.
package contract

import (
	"strings"
	"testing"
)

func validWriterDesired() Desired {
	return Desired{
		DesiredGeneration: 1,
		Role:              RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         ApplyModeSwitch,
	}
}

func validReaderDesired() Desired {
	return Desired{
		DesiredGeneration: 3,
		Role:              RoleReader,
		BackendHosts:      []string{"db-0.example", "db-2.example"},
		BackendIdentities: map[string]string{"db-0": "db-OLD0", "db-2": "db-2"},
		BackendPort:       5432,
		ApplyMode:         ApplyModeReload,
		Database:          map[string]string{"load_balance_hosts": "round-robin"},
	}
}

func TestDesiredRoundTripStampsVersion(t *testing.T) {
	data, err := EncodeDesired(validReaderDesired())
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	parsed, err := ParseDesired(data)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.ContractVersion != Version {
		t.Fatalf("version = %d, want %d", parsed.ContractVersion, Version)
	}
	if len(parsed.BackendHosts) != 2 || parsed.BackendHosts[0] != "db-0.example" {
		t.Fatalf("hosts = %#v", parsed.BackendHosts)
	}
	if parsed.Database["load_balance_hosts"] != "round-robin" {
		t.Fatalf("database options lost: %#v", parsed.Database)
	}
	if parsed.BackendIdentities["db-0"] != "db-OLD0" {
		t.Fatalf("backend identities lost: %#v", parsed.BackendIdentities)
	}
}

func TestParseDesiredDefaultsMissingVersionToOne(t *testing.T) {
	payload := `{"desiredGeneration":2,"role":"writer","backendHosts":["db-1.example"],"backendPort":5432,"applyMode":"pause-kill-reload-resume"}`
	parsed, err := ParseDesired([]byte(payload))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.ContractVersion != 1 {
		t.Fatalf("a missing version must read as 1, got %d", parsed.ContractVersion)
	}
}

func TestDesiredValidateRejections(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Desired)
		wantErr string
	}{
		{"unknown role", func(d *Desired) { d.Role = "standby" }, "unknown role"},
		{"writer with two hosts", func(d *Desired) { d.Role = RoleWriter; d.BackendHosts = []string{"a", "b"} }, "exactly one"},
		{"reader with no hosts", func(d *Desired) { d.Role = RoleReader; d.BackendHosts = nil }, "at least one"},
		{"empty host", func(d *Desired) { d.BackendHosts = []string{""} }, "empty backend host"},
		{"empty backend identity name", func(d *Desired) { d.BackendIdentities = map[string]string{"": "dbi"} }, "identity name"},
		{"empty backend identity", func(d *Desired) { d.BackendIdentities = map[string]string{"db-0": ""} }, "identity for"},
		{"zero port", func(d *Desired) { d.BackendPort = 0 }, "port"},
		{"bad mode", func(d *Desired) { d.ApplyMode = "restart" }, "apply mode"},
		{"zero generation", func(d *Desired) { d.DesiredGeneration = 0 }, "generation"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := validWriterDesired()
			tc.mutate(&d)
			_, err := EncodeDesired(d)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestAckRoundTripDefaultsVersion(t *testing.T) {
	data, err := EncodeAck(Ack{AppliedGeneration: 8, State: AckStateReady})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	parsed, err := ParseAck(data)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.SupportedContractVersion != Version {
		t.Fatalf("version = %d, want %d", parsed.SupportedContractVersion, Version)
	}
	if parsed.AppliedGeneration != 8 || parsed.State != AckStateReady {
		t.Fatalf("ack lost fields: %#v", parsed)
	}
}

func TestParseAckMissingVersionReadsAsOne(t *testing.T) {
	parsed, err := ParseAck([]byte(`{"appliedGeneration":5,"state":"ready"}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.SupportedContractVersion != 1 {
		t.Fatalf("a missing version must read as 1, got %d", parsed.SupportedContractVersion)
	}
}

func TestParseAckGarbageIsAnError(t *testing.T) {
	if _, err := ParseAck([]byte("not-json")); err == nil {
		t.Fatalf("garbage ack must be an error, not a silent zero ack")
	}
}
