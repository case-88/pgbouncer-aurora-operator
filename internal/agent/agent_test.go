// Tests for the agent apply flow: generation handling, apply-mode
// execution order, and ack correctness (including failure reporting).
package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func TestRenderINIWriterSingleHost(t *testing.T) {
	got := RenderINI(contract.Desired{
		Role:         contract.RoleWriter,
		BackendHosts: []string{"db-1.example"},
		BackendPort:  5432,
		Settings: map[string]string{
			"pool_mode":   "transaction",
			"listen_port": "6432",
		},
	})
	want := "[databases]\n" +
		"* = host=db-1.example port=5432\n" +
		"\n" +
		"[pgbouncer]\n" +
		"listen_port = 6432\n" +
		"pool_mode = transaction\n"
	if got != want {
		t.Fatalf("writer ini mismatch:\n got: %q\nwant: %q", got, want)
	}
}

func TestRenderINIReaderJoinsHostsInDecidedOrder(t *testing.T) {
	got := RenderINI(contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"db-0.example", "db-2.example"},
		BackendPort:  5432,
		Database: map[string]string{
			"server_login_retry": "1",
			"load_balance_hosts": "round-robin",
		},
	})
	if !strings.Contains(got, "* = host=db-0.example,db-2.example port=5432 load_balance_hosts=round-robin server_login_retry=1\n") {
		t.Fatalf("reader databases line mismatch:\n%s", got)
	}
}

func TestRenderINIIsDeterministic(t *testing.T) {
	d := contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"a.example", "b.example"},
		BackendPort:  5432,
		Settings:     map[string]string{"b": "2", "a": "1", "c": "3"},
		Database:     map[string]string{"y": "2", "x": "1"},
	}
	first := RenderINI(d)
	for i := 0; i < 32; i++ {
		if RenderINI(d) != first {
			t.Fatalf("render is not deterministic")
		}
	}
	if !strings.Contains(first, "a = 1\nb = 2\nc = 3\n") {
		t.Fatalf("settings must render sorted by key:\n%s", first)
	}
}

// fakePgBouncer records every admin command and config write in order —
// the Phase 0 fake PgBouncer harness.
type fakePgBouncer struct {
	calls   []string
	failOn  string
	written string
	// failLimit bounds how many times failOn fails; 0 means every time.
	failLimit int
	failed    int
}

func (f *fakePgBouncer) step(name string) error {
	f.calls = append(f.calls, name)
	if f.failOn == name && (f.failLimit == 0 || f.failed < f.failLimit) {
		f.failed++
		return errTest
	}
	return nil
}

var errTest = &testError{}

type testError struct{}

func (*testError) Error() string { return "boom" }

func (f *fakePgBouncer) Reload() error { return f.step("RELOAD") }
func (f *fakePgBouncer) Pause() error  { return f.step("PAUSE") }
func (f *fakePgBouncer) Kill() error   { return f.step("KILL") }
func (f *fakePgBouncer) Resume() error { return f.step("RESUME") }

func (f *fakePgBouncer) applier() (Applier, *[]string, *[]time.Duration) {
	var sleeps []time.Duration
	applier := Applier{
		Console: f,
		WriteConfig: func(ini string) error {
			f.calls = append(f.calls, "WRITE")
			f.written = ini
			if f.failOn == "WRITE" {
				return errTest
			}
			return nil
		},
		Sleep: func(d time.Duration) { sleeps = append(sleeps, d) },
	}
	return applier, &f.calls, &sleeps
}

func joined(calls []string) string { return strings.Join(calls, ">") }

// The reload path must never touch PAUSE/KILL/RESUME: that is the unit
// form of "host list reload keeps client connections" (plan 12 Phase 0-5).
func TestApplyReloadNeverTouchesClientConnections(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 4,
		Role:              contract.RoleReader,
		BackendHosts:      []string{"db-0.example", "db-2.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
	})
	if got := joined(*calls); got != "WRITE>RELOAD" {
		t.Fatalf("reload path = %s, want WRITE>RELOAD only", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 4 {
		t.Fatalf("ack = %#v", ack)
	}
}

func TestApplySwitchRunsTheExactSequenceWithDrain(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, sleeps := fake.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 9,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeSwitch,
		DrainMillis:       1500,
	})
	if got := joined(*calls); got != "PAUSE>KILL>WRITE>RELOAD>RESUME" {
		t.Fatalf("switch path = %s", got)
	}
	if len(*sleeps) != 1 || (*sleeps)[0] != 1500*time.Millisecond {
		t.Fatalf("drain sleeps = %v", *sleeps)
	}
	if ack.AppliedGeneration != 9 || len(ack.CurrentBackendHosts) != 1 {
		t.Fatalf("ack = %#v", ack)
	}
}

func TestApplyMidSwitchFailureResumesAndReportsError(t *testing.T) {
	fake := &fakePgBouncer{failOn: "KILL"}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 9,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeSwitch,
	})
	if got := joined(*calls); got != "PAUSE>KILL>RESUME" {
		t.Fatalf("failed switch must best-effort resume: %s", got)
	}
	if ack.State != contract.AckStateError || ack.AppliedGeneration != 0 {
		t.Fatalf("error ack must not claim the new generation: %#v", ack)
	}
	if !strings.Contains(ack.LastError, "kill") {
		t.Fatalf("error ack must name the failed step: %#v", ack)
	}
}

// The hold is the switch without its release: waiting clients keep their
// TCP connections while the green side opens. RESUME never runs here —
// only a later resume generation releases it (plan 5.5).
func TestApplyHoldStopsBeforeResume(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, sleeps := fake.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 5,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"10.0.0.42"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeHold,
		DrainMillis:       1500,
	})
	if got := joined(*calls); got != "PAUSE>KILL>WRITE>RELOAD" {
		t.Fatalf("hold path = %s, want PAUSE>KILL>WRITE>RELOAD and no RESUME", got)
	}
	if len(*sleeps) != 1 || (*sleeps)[0] != 1500*time.Millisecond {
		t.Fatalf("drain sleeps = %v", *sleeps)
	}
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("a hold acks holding with the generation claimed: %#v", ack)
	}
}

func TestApplyResumeOnlyReleases(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 6,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"10.0.0.42"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeResume,
	})
	if got := joined(*calls); got != "RESUME" {
		t.Fatalf("resume path = %s, want RESUME only (config untouched)", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 6 {
		t.Fatalf("ack = %#v", ack)
	}
}

// RESUME failures inside a pause phase retry idempotently before giving
// up: a paused pooler with a failed release is the worst state to leave.
func TestApplyResumeRetriesBeforeGivingUp(t *testing.T) {
	flaky := &fakePgBouncer{failOn: "RESUME", failLimit: 1}
	applier, calls, _ := flaky.applier()
	ack := applier.Apply(contract.Desired{
		DesiredGeneration: 6,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"10.0.0.42"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeResume,
	})
	if got := joined(*calls); got != "RESUME>RESUME" {
		t.Fatalf("one flake must retry once: %s", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 6 {
		t.Fatalf("ack = %#v", ack)
	}

	dead := &fakePgBouncer{failOn: "RESUME"}
	applier, calls, _ = dead.applier()
	ack = applier.Apply(contract.Desired{
		DesiredGeneration: 6,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"10.0.0.42"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeResume,
	})
	if got := joined(*calls); got != "RESUME>RESUME>RESUME" {
		t.Fatalf("the retry budget is three attempts: %s", got)
	}
	if ack.State != contract.AckStateError || ack.AppliedGeneration != 0 {
		t.Fatalf("exhausted retries leave the generation unapplied: %#v", ack)
	}
}
