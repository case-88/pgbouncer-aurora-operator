// Tests for the agent apply flow: generation handling, apply-mode
// execution order, and ack correctness (including failure reporting).
package agent

import (
	"context"
	"fmt"
	"strings"
	"sync"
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

// fakePgBouncer is the stateful fake harness: it records every admin
// command and config write, and models the real PAUSE semantics — PAUSE
// blocks until the active clients are gone (killed selectively, or all
// at once by a bare KILL).
type fakePgBouncer struct {
	mu      sync.Mutex
	calls   []string
	failOn  string
	written string
	// failLimit bounds how many times failOn fails; 0 means every time.
	failLimit int
	failed    int
	// actives are the cl_active client ids blocking PAUSE completion.
	actives      []int64
	noKillClient bool
	released     bool
	release      chan struct{}
	// dbs / dbErr back the SHOW DATABASES telemetry sample.
	dbs   []Database
	dbErr error
}

func (f *fakePgBouncer) step(name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stepLocked(name)
}

func (f *fakePgBouncer) stepLocked(name string) error {
	f.calls = append(f.calls, name)
	if f.failOn == name && (f.failLimit == 0 || f.failed < f.failLimit) {
		f.failed++
		return errTest
	}
	return nil
}

func (f *fakePgBouncer) releaseLocked() {
	if !f.released {
		f.released = true
		close(f.release)
	}
}

var errTest = &testError{}

type testError struct{}

func (*testError) Error() string { return "boom" }

func (f *fakePgBouncer) Reload(context.Context) error { return f.step("RELOAD") }
func (f *fakePgBouncer) Resume(context.Context) error { return f.step("RESUME") }

func (f *fakePgBouncer) Pause(ctx context.Context) error {
	f.mu.Lock()
	err := f.stepLocked("PAUSE")
	blocked := len(f.actives) > 0 && !f.released
	f.mu.Unlock()
	if err != nil {
		return err
	}
	if blocked {
		select {
		case <-f.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (f *fakePgBouncer) Kill(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.stepLocked("KILL")
	f.actives = nil
	f.releaseLocked()
	return err
}

func (f *fakePgBouncer) ActiveClients(context.Context) ([]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.actives...), nil
}

func (f *fakePgBouncer) KillClient(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.stepLocked(fmt.Sprintf("KILL_CLIENT %d", id)); err != nil {
		return err
	}
	kept := f.actives[:0]
	for _, active := range f.actives {
		if active != id {
			kept = append(kept, active)
		}
	}
	f.actives = kept
	if len(f.actives) == 0 {
		f.releaseLocked()
	}
	return nil
}

func (f *fakePgBouncer) SupportsKillClient() bool { return !f.noKillClient }

func (f *fakePgBouncer) Databases(context.Context) ([]Database, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dbErr != nil {
		return nil, f.dbErr
	}
	return append([]Database(nil), f.dbs...), nil
}

func (f *fakePgBouncer) applier() (Applier, *[]string, *[]time.Duration) {
	f.release = make(chan struct{})
	var sleeps []time.Duration
	now := time.Unix(1752300000, 0)
	var clockMu sync.Mutex
	applier := Applier{
		Console: f,
		WriteConfig: func(ini string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.written = ini
			return f.stepLocked("WRITE")
		},
		Sleep: func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			sleeps = append(sleeps, d)
			clockMu.Unlock()
			// A real sleep is a scheduling point; the fake must be one too,
			// or the pause goroutine starves behind the virtual clock.
			time.Sleep(50 * time.Microsecond)
		},
		Now: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		},
	}
	return applier, &f.calls, &sleeps
}

func joined(calls []string) string { return strings.Join(calls, ">") }

func hasCall(calls []string, want string) bool {
	for _, call := range calls {
		if call == want {
			return true
		}
	}
	return false
}

// The reload path must never touch PAUSE/KILL/RESUME: that is the unit
// form of "host list reload keeps client connections" (plan 12 Phase 0-5).
func TestApplyReloadNeverTouchesClientConnections(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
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
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration: 9,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeSwitch,
		DrainMillis:       1500,
	})
	if got := joined(*calls); got != "PAUSE>WRITE>RELOAD>RESUME" {
		t.Fatalf("a clean drain kills nothing: %s", got)
	}
	if len(*sleeps) == 0 || (*sleeps)[0] != 1500*time.Millisecond {
		t.Fatalf("the first sleep must be the drain grace: %v", *sleeps)
	}
	if ack.AppliedGeneration != 9 || len(ack.CurrentBackendHosts) != 1 {
		t.Fatalf("ack = %#v", ack)
	}
}

func TestApplyMidSwitchFailureResumesAndReportsError(t *testing.T) {
	fake := &fakePgBouncer{failOn: "WRITE"}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration: 9,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeSwitch,
	})
	if got := joined(*calls); got != "PAUSE>WRITE>RESUME" {
		t.Fatalf("failed switch must best-effort resume: %s", got)
	}
	if ack.State != contract.AckStateError || ack.AppliedGeneration != 0 {
		t.Fatalf("error ack must not claim the new generation: %#v", ack)
	}
	if !strings.Contains(ack.LastError, "write config") {
		t.Fatalf("error ack must name the failed step: %#v", ack)
	}
}

// The hold is the switch without its release: waiting clients keep their
// TCP connections while the green side opens. RESUME never runs here —
// only a later resume generation releases it (plan 5.5).
func TestApplyHoldStopsBeforeResume(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, sleeps := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration: 5,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"10.0.0.42"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeHold,
		DrainMillis:       1500,
	})
	if got := joined(*calls); got != "PAUSE>WRITE>RELOAD" {
		t.Fatalf("hold path = %s, want PAUSE>WRITE>RELOAD and no RESUME", got)
	}
	if len(*sleeps) == 0 || (*sleeps)[0] != 1500*time.Millisecond {
		t.Fatalf("the first sleep must be the drain grace: %v", *sleeps)
	}
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("a hold acks holding with the generation claimed: %#v", ack)
	}
}

func TestApplyResumeOnlyReleases(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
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
	ack := applier.Apply(context.Background(), contract.Desired{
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
	ack = applier.Apply(context.Background(), contract.Desired{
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

// The pause phase sweeps ONLY the active clients (plan 7.6, Switch 실행
// 규율): stuck work dies by KILL_CLIENT, waiting clients keep their TCP —
// the bare KILL never runs when the sweep can finish the drain.
func TestApplyPausePhaseSweepsOnlyActiveClients(t *testing.T) {
	fake := &fakePgBouncer{actives: []int64{7, 9}}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration:       5,
		Role:                    contract.RoleWriter,
		BackendHosts:            []string{"10.0.0.42"},
		BackendPort:             5432,
		ApplyMode:               contract.ApplyModeHold,
		DrainMillis:             100,
		PausePhaseTimeoutMillis: 5000,
	})
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("ack = %#v", ack)
	}
	got := *calls
	if !hasCall(got, "KILL_CLIENT 7") || !hasCall(got, "KILL_CLIENT 9") {
		t.Fatalf("the sweep must kill each active client: %s", joined(got))
	}
	if hasCall(got, "KILL") {
		t.Fatalf("a successful sweep must never escalate to the bare KILL: %s", joined(got))
	}
	if got[len(got)-1] != "RELOAD" || got[len(got)-2] != "WRITE" {
		t.Fatalf("the phase must end write-then-reload: %s", joined(got))
	}
}

// Without KILL_CLIENT (pre-1.24 pooler) the sweep is skipped: the natural
// drain runs out the T1 budget and the bare KILL forces PAUSE to finish.
func TestApplyPausePhaseForcesBareKillAtT1(t *testing.T) {
	fake := &fakePgBouncer{actives: []int64{7}, noKillClient: true}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration:       5,
		Role:                    contract.RoleWriter,
		BackendHosts:            []string{"10.0.0.42"},
		BackendPort:             5432,
		ApplyMode:               contract.ApplyModeHold,
		DrainMillis:             100,
		PausePhaseTimeoutMillis: 300,
	})
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("ack = %#v", ack)
	}
	got := *calls
	if !hasCall(got, "KILL") {
		t.Fatalf("T1 must force completion with the bare KILL: %s", joined(got))
	}
	for _, call := range got {
		if strings.HasPrefix(call, "KILL_CLIENT") {
			t.Fatalf("a legacy pooler must not run a KILL_CLIENT sweep: %s", joined(got))
		}
	}
}

// P1-7: if even the bare KILL cannot make PAUSE return (a hung admin
// transport), the pause phase gives up at the hard deadline with an error
// instead of looping forever.
func TestApplyPausePhaseHardDeadline(t *testing.T) {
	stuck := &stuckPgBouncer{fakePgBouncer: &fakePgBouncer{actives: []int64{7}}}
	applier, calls, _ := stuck.applier()
	applier.Console = stuck
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration:       5,
		Role:                    contract.RoleWriter,
		BackendHosts:            []string{"10.0.0.42"},
		BackendPort:             5432,
		ApplyMode:               contract.ApplyModeHold,
		DrainMillis:             10,
		PausePhaseTimeoutMillis: 100,
		TimeoutSeconds:          1,
	})
	if ack.State != contract.AckStateError {
		t.Fatalf("a pause that never completes must error at the hard deadline: %#v (calls %s)", ack, joined(*calls))
	}
	if !hasCall(*calls, "KILL") {
		t.Fatalf("the bare KILL must still be attempted at T1: %s", joined(*calls))
	}
}

// stuckPgBouncer never releases the pause — not on KILL_CLIENT, not on the
// bare KILL. PAUSE blocks forever, so only the hard deadline ends it.
type stuckPgBouncer struct{ *fakePgBouncer }

func (s *stuckPgBouncer) Kill(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stepLocked("KILL")
}
func (s *stuckPgBouncer) KillClient(_ context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stepLocked(fmt.Sprintf("KILL_CLIENT %d", id))
}
func (s *stuckPgBouncer) ActiveClients(context.Context) ([]int64, error) { return []int64{7}, nil }

// The connection pool is load-bearing: PAUSE blocks holding ONE
// connection, and the KILL_CLIENT sweep that unblocks it MUST run on
// another free connection. With two lanes the switch completes; a single
// lane would deadlock the sweep behind the very PAUSE it is meant to
// unblock (codex re-review; the two-session / pool design).
func TestApplyPoolLetsTheSweepRunWhilePauseBlocks(t *testing.T) {
	shared := &poolAdmin{actives: []int64{7}, release: make(chan struct{})}
	sess := func() Session { return Session{Exec: shared.exec, Query: shared.query} }
	applier := Applier{
		Console:     AdminConsole{Pool: NewPool(sess(), sess())},
		WriteConfig: func(string) error { return nil },
		Sleep:       func(time.Duration) {},
		Now:         time.Now,
	}
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration: 5, Role: contract.RoleWriter,
		BackendHosts: []string{"db-1.example"}, BackendPort: 5432,
		ApplyMode: contract.ApplyModeSwitch, DrainMillis: 1, PausePhaseTimeoutMillis: 2000, TimeoutSeconds: 5,
	})
	if ack.State != contract.AckStateReady {
		t.Fatalf("the sweep on a free lane must unblock PAUSE and complete the switch: %#v", ack)
	}
}

// poolAdmin is a shared admin state behind every pool connection: PAUSE
// blocks until the active clients are swept away.
type poolAdmin struct {
	mu       sync.Mutex
	actives  []int64
	released bool
	release  chan struct{}
}

func (a *poolAdmin) exec(ctx context.Context, cmd string) error {
	if cmd == "PAUSE" {
		select {
		case <-a.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if strings.HasPrefix(cmd, "KILL_CLIENT") {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.actives = nil
		if !a.released {
			a.released = true
			close(a.release)
		}
	}
	return nil
}

func (a *poolAdmin) query(context.Context, string) ([]map[string]string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var rows []map[string]string
	for _, id := range a.actives {
		rows = append(rows, map[string]string{"id": fmt.Sprintf("%d", id), "state": "active", "database": "app"})
	}
	return rows, nil
}

// High re-review P0: TimeoutSeconds bounds the WHOLE attempt. A RELOAD that
// hangs after PAUSE already completed must still end in an error ack within
// the deadline, not a stuck agent.
func TestApplyWholeAttemptDeadlineBoundsReload(t *testing.T) {
	pool := NewPool(
		Session{Query: func(context.Context, string) ([]map[string]string, error) { return nil, nil },
			Exec: func(ctx context.Context, cmd string) error {
				if cmd == "RELOAD" {
					<-ctx.Done() // hang until the attempt deadline cancels us
					return ctx.Err()
				}
				return nil // PAUSE completes cleanly (no active clients)
			}},
	)
	applier := Applier{
		Console:     AdminConsole{Pool: pool},
		WriteConfig: func(string) error { return nil },
		Sleep:       func(time.Duration) {},
		Now:         time.Now,
	}
	done := make(chan contract.Ack, 1)
	go func() {
		done <- applier.Apply(context.Background(), contract.Desired{
			DesiredGeneration: 5, Role: contract.RoleWriter,
			BackendHosts: []string{"db-1.example"}, BackendPort: 5432,
			ApplyMode: contract.ApplyModeSwitch, PausePhaseTimeoutMillis: 50, TimeoutSeconds: 1,
		})
	}()
	select {
	case ack := <-done:
		if ack.State != contract.AckStateError {
			t.Fatalf("a hung RELOAD must end in an error ack: %#v", ack)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("the whole attempt must be bounded by TimeoutSeconds, but Apply hung")
	}
}

// The Runner applies each generation exactly once, skips already-applied
// ones (marker seeding), absorbs a generation chain to the latest, and
// releases a hold with a resume — the sidecar loop (plan 12 Phase 6-1).
func TestRunnerAppliesEachGenerationOnce(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	var desired contract.Desired
	var present bool
	var acks []contract.Ack
	r := &Runner{
		Applier:     applier,
		ReadDesired: func(context.Context) (contract.Desired, bool, error) { return desired, present, nil },
		PostAck:     func(_ context.Context, a contract.Ack) error { acks = append(acks, a); return nil },
	}

	// Init wrote generation 3: seed it, so gen 3 is skipped.
	r.SeedApplied(3)
	desired, present = contract.Desired{
		DesiredGeneration: 3, Role: contract.RoleWriter, BackendHosts: []string{"db-1.example"},
		BackendPort: 5432, ApplyMode: contract.ApplyModeReload,
	}, true
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if len(*calls) != 0 {
		t.Fatalf("a seeded generation must not re-apply: %s", joined(*calls))
	}

	// Generation 4 (a reader host change): applied once, acked.
	desired.DesiredGeneration = 4
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if r.Applied() != 4 || joined(*calls) != "WRITE>RELOAD" {
		t.Fatalf("gen 4 must apply once: applied=%d calls=%s", r.Applied(), joined(*calls))
	}
	// The same generation again is a no-op.
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if joined(*calls) != "WRITE>RELOAD" {
		t.Fatalf("an already-applied generation must not re-apply: %s", joined(*calls))
	}
	if len(acks) != 1 || acks[0].AppliedGeneration != 4 {
		t.Fatalf("exactly one ack for gen 4: %+v", acks)
	}
}

// An error ack (a failed apply) leaves the generation unapplied so the
// operator's T2 reclaim can catch it, and the next pass retries.
func TestRunnerErrorAckLeavesGenerationUnapplied(t *testing.T) {
	flaky := &fakePgBouncer{failOn: "RELOAD"}
	applier, _, _ := flaky.applier()
	var posted []contract.Ack
	r := &Runner{
		Applier: applier,
		ReadDesired: func(context.Context) (contract.Desired, bool, error) {
			return contract.Desired{DesiredGeneration: 7, Role: contract.RoleReader,
				BackendHosts: []string{"db-0.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload}, true, nil
		},
		PostAck: func(_ context.Context, a contract.Ack) error { posted = append(posted, a); return nil },
	}
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if r.Applied() != 0 {
		t.Fatalf("a failed apply must leave the generation unapplied: %d", r.Applied())
	}
	if len(posted) != 1 || posted[0].State != contract.AckStateError {
		t.Fatalf("the error ack must be posted: %+v", posted)
	}
}

// hostConnStats sums SHOW DATABASES rows per backend host (across that host's
// [databases] entries), drops the admin/virtual rows with no host, and orders
// the result by host then port for a stable ack payload.
func TestHostConnStatsRollsUpPerHost(t *testing.T) {
	stats := hostConnStats([]Database{
		{Name: "app", Host: "db-1.example", Port: 5432, CurrentConnections: 3, CurrentClientConnections: 10},
		{Name: "reports", Host: "db-1.example", Port: 5432, CurrentConnections: 2, CurrentClientConnections: 4},
		{Name: "pgbouncer", Host: "", Port: 0, CurrentConnections: 0, CurrentClientConnections: 0},
		{Name: "app", Host: "db-0.example", Port: 5432, CurrentConnections: 1, CurrentClientConnections: 6},
	})
	want := []contract.HostConnStat{
		{Host: "db-0.example", Port: 5432, CurrentConnections: 1, CurrentClientConnections: 6},
		{Host: "db-1.example", Port: 5432, CurrentConnections: 5, CurrentClientConnections: 14},
	}
	if len(stats) != len(want) {
		t.Fatalf("stats = %+v, want %+v", stats, want)
	}
	for i := range want {
		if stats[i] != want[i] {
			t.Fatalf("stats[%d] = %+v, want %+v", i, stats[i], want[i])
		}
	}
}

// AdminConsole.Databases parses SHOW DATABASES rows by column name, tolerating
// an absent or empty numeric cell (a virtual database has no host/port).
func TestAdminConsoleDatabasesParsesByColumn(t *testing.T) {
	pool := NewPool(Session{
		Query: func(_ context.Context, cmd string) ([]map[string]string, error) {
			if cmd != "SHOW DATABASES" {
				t.Fatalf("unexpected query %q", cmd)
			}
			return []map[string]string{
				{"name": "app", "host": "db-1.example", "port": "5432", "current_connections": "3", "current_client_connections": "12"},
				{"name": "pgbouncer", "host": "", "port": "", "current_connections": "0"},
			}, nil
		},
	})
	got, err := AdminConsole{Pool: pool}.Databases(context.Background())
	if err != nil {
		t.Fatalf("Databases: %v", err)
	}
	want := []Database{
		{Name: "app", Host: "db-1.example", Port: 5432, CurrentConnections: 3, CurrentClientConnections: 12},
		{Name: "pgbouncer", Host: "", Port: 0, CurrentConnections: 0, CurrentClientConnections: 0},
	}
	if len(got) != len(want) {
		t.Fatalf("databases = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("database[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// ReportStats re-posts the last ack augmented with a fresh per-host load
// sample; a sampling error skips the tick without posting anything.
func TestRunnerReportStatsAugmentsLastAck(t *testing.T) {
	fake := &fakePgBouncer{dbs: []Database{
		{Name: "app", Host: "db-1.example", Port: 5432, CurrentConnections: 4, CurrentClientConnections: 20},
	}}
	applier, _, _ := fake.applier()
	var acks []contract.Ack
	r := &Runner{
		Applier: applier,
		ReadDesired: func(context.Context) (contract.Desired, bool, error) {
			return contract.Desired{DesiredGeneration: 4, Role: contract.RoleWriter,
				BackendHosts: []string{"db-1.example"}, BackendPort: 5432, ApplyMode: contract.ApplyModeReload}, true, nil
		},
		PostAck: func(_ context.Context, a contract.Ack) error { acks = append(acks, a); return nil },
	}
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if err := r.ReportStats(context.Background()); err != nil {
		t.Fatalf("report stats: %v", err)
	}
	if len(acks) != 2 {
		t.Fatalf("expected an apply ack and a stats ack, got %d", len(acks))
	}
	stats := acks[1]
	// The stats ack carries the applied state (ready, gen 4) plus the sample.
	if stats.State != contract.AckStateReady || stats.AppliedGeneration != 4 {
		t.Fatalf("stats ack must ride the applied state: %#v", stats)
	}
	if len(stats.HostConnections) != 1 || stats.HostConnections[0] != (contract.HostConnStat{
		Host: "db-1.example", Port: 5432, CurrentConnections: 4, CurrentClientConnections: 20}) {
		t.Fatalf("stats ack host load = %+v", stats.HostConnections)
	}

	// A sampling error skips the tick: no ack is posted.
	fake.dbErr = errTest
	before := len(acks)
	if err := r.ReportStats(context.Background()); err == nil {
		t.Fatalf("a sampling error must be returned so the caller skips the tick")
	}
	if len(acks) != before {
		t.Fatalf("a skipped tick must not post an ack: %+v", acks[before:])
	}
}
