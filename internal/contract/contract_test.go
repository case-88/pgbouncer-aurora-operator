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

func TestParseDesiredIgnoresLegacyBackendIdentities(t *testing.T) {
	payload := `{"desiredGeneration":2,"role":"reader","backendHosts":["db-0.example"],"backendIdentities":{"db-0":"db-OLD"},"backendPort":5432,"applyMode":"reload"}`
	parsed, err := ParseDesired([]byte(payload))
	if err != nil {
		t.Fatalf("parse legacy desired: %v", err)
	}
	if parsed.Role != RoleReader || len(parsed.BackendHosts) != 1 || parsed.BackendHosts[0] != "db-0.example" {
		t.Fatalf("legacy payload lost reader state: %#v", parsed)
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
	if parsed.SupportedContractVersion != 1 || parsed.MinSupportedContract != 1 ||
		parsed.MaxSupportedContract != 1 || parsed.AppliedContractVersion != 1 {
		t.Fatalf("a missing v1 range must normalize completely, got %#v", parsed)
	}
}

func TestAckRangeRoundTripAndCommonVersion(t *testing.T) {
	ack := Ack{
		SupportedContractVersion: 1,
		MinSupportedContract:     1,
		MaxSupportedContract:     2,
		AppliedContractVersion:   1,
		AppliedGeneration:        8,
		State:                    AckStateReady,
	}
	raw, err := EncodeAck(ack)
	if err != nil {
		t.Fatalf("encode range ack: %v", err)
	}
	parsed, err := ParseAck(raw)
	if err != nil {
		t.Fatalf("parse range ack: %v", err)
	}
	if got := parsed.SupportedRange(); got != (VersionRange{Min: 1, Max: 2}) || parsed.AppliedContractVersion != 1 {
		t.Fatalf("range ack round trip = %#v", parsed)
	}
	if version, ok := HighestCommonVersion(VersionRange{Min: 1, Max: 2}); !ok || version != Version {
		t.Fatalf("current operator must select the highest common dialect: version=%d ok=%t", version, ok)
	}
	if _, ok := HighestCommonVersion(VersionRange{Min: 2, Max: 2}); ok {
		t.Fatal("disjoint contract ranges must have no common dialect")
	}
}

func TestParseAckGarbageIsAnError(t *testing.T) {
	if _, err := ParseAck([]byte("not-json")); err == nil {
		t.Fatalf("garbage ack must be an error, not a silent zero ack")
	}
}

func TestParseAckRejectsUnknownLifecycleState(t *testing.T) {
	if _, err := ParseAck([]byte(`{"appliedGeneration":5,"state":"complete"}`)); err == nil {
		t.Fatal("unknown ack state must not become a trusted ack")
	}
}

func TestAckConvergedForRequiresHostsAndTerminalState(t *testing.T) {
	desired := validReaderDesired()
	desired.ContractVersion = Version
	ack := Ack{
		SupportedContractVersion: Version,
		AppliedGeneration:        desired.DesiredGeneration,
		CurrentBackendHosts:      append([]string(nil), desired.BackendHosts...),
		State:                    AckStateReady,
	}
	if !ack.ConvergedFor(desired) {
		t.Fatalf("exact ready ack must converge: %#v", ack)
	}
	ack.CurrentBackendHosts = []string{"wrong.example"}
	if ack.ConvergedFor(desired) {
		t.Fatal("same generation with wrong backend hosts must not converge")
	}
	ack.CurrentBackendHosts = append([]string(nil), desired.BackendHosts...)
	ack.State = AckStateApplying
	if ack.ConvergedFor(desired) {
		t.Fatal("non-terminal ack must not converge")
	}
	desired.ApplyMode = ApplyModeHold
	ack.State = AckStateHolding
	if !ack.ConvergedFor(desired) {
		t.Fatal("hold requires and accepts the holding terminal ack")
	}
}
