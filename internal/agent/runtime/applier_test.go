package runtime

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent/admin"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// fakeAdmin scripts the admin control plane. Pause blocks until the test
// releases it, mirroring the real blocking PAUSE semantics.
type fakeAdmin struct {
	mu           sync.Mutex
	calls        []string
	clients      []admin.ShowClient
	pauseRelease chan error
	killErr      error
	reloadErr    error
	resumeErr    error
	// killed collects ids so tests can assert sweep targeting.
	killed []int64
	// noKillClient makes the fake report a pre-1.24 pooler.
	noKillClient bool
	// killAllReleases, when set, makes a forced KILL complete the blocking
	// PAUSE the way the real bare KILL drops the servers that block it.
	killAllReleases bool
	// databases / showDatabasesErr back the SHOW DATABASES status sample.
	databases        []admin.Database
	showDatabasesErr error
	// reloadFailuresLeft fails RELOAD this many times before succeeding, for
	// retry tests.
	reloadFailuresLeft int
}

func newFakeAdmin() *fakeAdmin {
	return &fakeAdmin{pauseRelease: make(chan error, 8)}
}

func (f *fakeAdmin) SupportsKillClient(ctx context.Context) bool {
	return !f.noKillClient
}

func (f *fakeAdmin) ShowDatabases(ctx context.Context) ([]admin.Database, error) {
	f.record("show-databases")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.showDatabasesErr != nil {
		return nil, f.showDatabasesErr
	}
	return append([]admin.Database{}, f.databases...), nil
}

func (f *fakeAdmin) Kill(ctx context.Context) error {
	f.record("kill-all")
	if f.killAllReleases {
		select {
		case f.pauseRelease <- nil:
		default:
		}
	}
	return nil
}

func (f *fakeAdmin) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeAdmin) callList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.calls...)
}

func (f *fakeAdmin) Pause(ctx context.Context) error {
	f.record("pause")
	select {
	case err := <-f.pauseRelease:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeAdmin) Resume(ctx context.Context) error { f.record("resume"); return f.resumeErr }

func (f *fakeAdmin) ForceResume(ctx context.Context) error {
	f.record("resume")
	return f.resumeErr
}

func (f *fakeAdmin) Reload(ctx context.Context) error {
	f.record("reload")
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reloadFailuresLeft > 0 {
		f.reloadFailuresLeft--
		return fmt.Errorf("transient reload failure")
	}
	return f.reloadErr
}

func (f *fakeAdmin) ShowClients(ctx context.Context) ([]admin.ShowClient, error) {
	f.record("show-clients")
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]admin.ShowClient{}, f.clients...), nil
}

func (f *fakeAdmin) KillClient(ctx context.Context, id int64) error {
	f.record(fmt.Sprintf("kill:%d", id))
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killed = append(f.killed, id)
	// A killed client leaves the roster, letting the sweep converge.
	remaining := f.clients[:0]
	for _, c := range f.clients {
		if c.ID != id {
			remaining = append(remaining, c)
		}
	}
	f.clients = remaining
	return f.killErr
}

func desired(gen int64, mode contract.ApplyMode, kill contract.KillPolicy) contract.DesiredConfigMap {
	return contract.DesiredConfigMap{
		PGBouncerINI: fmt.Sprintf("[databases]\n* = host=backend-%d\n", gen),
		Desired: contract.DesiredConfig{
			DesiredGeneration:   gen,
			ApplyMode:           mode,
			TimeoutSeconds:      2,
			PoolMode:            contract.PoolModeTransaction,
			KillPolicy:          kill,
			ExpectedBackendHost: fmt.Sprintf("backend-%d", gen),
		},
	}
}

type harness struct {
	admin   *fakeAdmin
	applier *Applier
	written []string
	acks    []contract.AgentAck
	mu      sync.Mutex
}

type logEntry struct {
	message string
	values  map[string]any
}

type recordingLogSink struct {
	mu      sync.Mutex
	entries []logEntry
}

func (s *recordingLogSink) Init(logr.RuntimeInfo) {}

func (s *recordingLogSink) Enabled(int) bool { return true }

func (s *recordingLogSink) Info(_ int, message string, keysAndValues ...any) {
	values := make(map[string]any, len(keysAndValues)/2)
	for i := 0; i+1 < len(keysAndValues); i += 2 {
		values[fmt.Sprint(keysAndValues[i])] = keysAndValues[i+1]
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries = append(s.entries, logEntry{message: message, values: values})
}

func (s *recordingLogSink) Error(_ error, message string, keysAndValues ...any) {
	s.Info(0, message, keysAndValues...)
}

func (s *recordingLogSink) WithValues(...any) logr.LogSink { return s }

func (s *recordingLogSink) WithName(string) logr.LogSink { return s }

func (s *recordingLogSink) snapshot() []logEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]logEntry(nil), s.entries...)
}

func newHarness() *harness {
	h := &harness{admin: newFakeAdmin()}
	h.applier = &Applier{
		Admin: h.admin,
		WriteConfig: func(ini string) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.written = append(h.written, ini)
			return nil
		},
		Report: func(ack contract.AgentAck) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.acks = append(h.acks, ack)
		},
		Log:               logr.Discard(),
		KillSweepInterval: 5 * time.Millisecond,
	}
	return h
}

func (h *harness) lastAck() contract.AgentAck {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.acks[len(h.acks)-1]
}

func (h *harness) snapshotAcks() []contract.AgentAck {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]contract.AgentAck{}, h.acks...)
}

func run(t *testing.T, h *harness, feed func(chan<- contract.DesiredConfigMap)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ch := make(chan contract.DesiredConfigMap, 8)
	done := make(chan struct{})
	go func() {
		h.applier.Run(ctx, ch)
		close(done)
	}()
	feed(ch)
	close(ch)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("applier did not finish in time")
	}
}

func reloadCount(calls []string) int {
	n := 0
	for _, c := range calls {
		if c == "reload" {
			n++
		}
	}
	return n
}

// A fresh pod: the init container already materialized the current generation
// (recorded in the marker) and PgBouncer booted with it. Seeding the applied
// generation with it makes the first matching desired a generation no-op, so no
// redundant startup RELOAD is issued.
func TestInitialGenerationSkipsStartupReload(t *testing.T) {
	h := newHarness()
	h.applier.InitialGeneration = 3

	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(3, contract.ApplyModeReload, contract.KillPolicyNone)
	})

	if n := reloadCount(h.admin.callList()); n != 0 {
		t.Fatalf("reloads = %d, want 0 (gen 3 already materialized by init); calls=%v", n, h.admin.callList())
	}
	if len(h.written) != 0 {
		t.Fatalf("startup rewrote the config; written=%v", h.written)
	}
	if got := h.lastAck().AppliedGeneration; got != 3 {
		t.Fatalf("AppliedGeneration = %d, want 3 (seeded from init)", got)
	}
}

// Seeding must not swallow a genuine change: a desired past the seeded generation
// (the config moved on between init and sidecar start) still applies.
func TestInitialGenerationDoesNotBlockNewerGeneration(t *testing.T) {
	h := newHarness()
	h.applier.InitialGeneration = 3

	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(4, contract.ApplyModeReload, contract.KillPolicyNone)
	})

	if n := reloadCount(h.admin.callList()); n != 1 {
		t.Fatalf("reloads = %d, want 1 (gen 4 > seeded gen 3 must apply); calls=%v", n, h.admin.callList())
	}
	if got := h.lastAck().AppliedGeneration; got != 4 {
		t.Fatalf("AppliedGeneration = %d, want 4", got)
	}
}

// No marker (InitialGeneration 0): the first generation applies as before.
func TestNoInitialGenerationAppliesFirstGeneration(t *testing.T) {
	h := newHarness()

	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(3, contract.ApplyModeReload, contract.KillPolicyNone)
	})

	if n := reloadCount(h.admin.callList()); n != 1 {
		t.Fatalf("reloads = %d, want 1 (no marker, first generation applies); calls=%v", n, h.admin.callList())
	}
}

func TestReloadModeSkipsPause(t *testing.T) {
	h := newHarness()
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)
	})
	calls := h.admin.callList()
	if strings.Join(calls, ",") != "reload" {
		t.Fatalf("calls = %v, want only reload", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 || ack.LastError != "" {
		t.Fatalf("last ack = %+v", ack)
	}
}

func TestApplyCompletedLogsModeAndResumeDetails(t *testing.T) {
	h := newHarness()
	sink := &recordingLogSink{}
	h.applier.Log = logr.New(sink)
	h.admin.pauseRelease <- nil
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})

	var completed *logEntry
	for _, entry := range sink.snapshot() {
		if entry.message == "apply completed" {
			entryCopy := entry
			completed = &entryCopy
		}
	}
	if completed == nil {
		t.Fatal("apply completed log was not emitted")
	}
	if completed.values["mode"] != string(contract.ApplyModePauseReloadResume) {
		t.Fatalf("completed mode = %#v", completed.values["mode"])
	}
	if completed.values["resumed"] != true {
		t.Fatalf("completed resumed = %#v", completed.values["resumed"])
	}
	if completed.values["killedClients"] != 0 {
		t.Fatalf("completed killedClients = %#v", completed.values["killedClients"])
	}
}

func TestPauseKillReloadResumeOrderAndSweepTargets(t *testing.T) {
	h := newHarness()
	h.admin.clients = []admin.ShowClient{
		{ID: 1, State: "active", Database: "app"},
		{ID: 2, State: "waiting", Database: "app"},
		{ID: 3, State: "active", Database: admin.AdminDatabase},
	}
	go func() {
		// PAUSE completes only after the active app client is gone.
		for {
			h.admin.mu.Lock()
			var activeLeft bool
			for _, c := range h.admin.clients {
				if c.Database == "app" && c.State == "active" {
					activeLeft = true
				}
			}
			h.admin.mu.Unlock()
			if !activeLeft {
				h.admin.pauseRelease <- nil
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseKillReloadResume, contract.KillPolicyActive)
	})

	if got := h.admin.killed; len(got) != 1 || got[0] != 1 {
		t.Fatalf("killed = %v, want only client 1 (active app client)", got)
	}
	calls := strings.Join(h.admin.callList(), ",")
	if !strings.Contains(calls, "pause") || !strings.HasSuffix(calls, "reload,resume") {
		t.Fatalf("unexpected call order: %s", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 {
		t.Fatalf("appliedGeneration = %d, want 1", ack.AppliedGeneration)
	}
}

func TestAbsorbsNewerGenerationInsidePauseWindow(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil // drain completes immediately
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
		ch <- desired(2, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})

	calls := h.admin.callList()
	var pauses, resumes, reloads int
	for _, c := range calls {
		switch c {
		case "pause":
			pauses++
		case "resume":
			resumes++
		case "reload":
			reloads++
		}
	}
	// Generation 2 may be absorbed inside generation 1's pause window or
	// applied as its own window depending on arrival timing; either way the
	// end state is generation 2 applied with both configs written.
	if pauses != resumes {
		t.Fatalf("pause/resume mismatch: %v", calls)
	}
	if reloads != 2 {
		t.Fatalf("reloads = %d, want 2 (one per generation), calls=%v", reloads, calls)
	}
	if len(h.written) != 2 || !strings.Contains(h.written[1], "backend-2") {
		t.Fatalf("written = %v", h.written)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 2 {
		t.Fatalf("appliedGeneration = %d, want 2", ack.AppliedGeneration)
	}
}

func TestDuplicateGenerationIsIdempotent(t *testing.T) {
	h := newHarness()
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)
		ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)
	})
	calls := h.admin.callList()
	if len(calls) != 1 {
		t.Fatalf("duplicate generation must not re-apply, calls = %v", calls)
	}
}

func TestPauseTimeoutResumesAndReportsError(t *testing.T) {
	h := newHarness()
	// Never release PAUSE: the 2s desired timeout must fire, then the
	// safety-valve RESUME runs so waiting clients are not held forever.
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})
	ack := h.lastAck()
	if ack.AppliedGeneration != 0 {
		t.Fatalf("appliedGeneration = %d, want 0", ack.AppliedGeneration)
	}
	if !strings.Contains(ack.LastError, "did not complete") {
		t.Fatalf("lastError = %q", ack.LastError)
	}
	calls := strings.Join(h.admin.callList(), ",")
	if !strings.Contains(calls, "resume") {
		t.Fatalf("expected best-effort resume, calls = %s", calls)
	}
}

func TestReloadFailureInsidePauseResumesBestEffort(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil
	h.admin.reloadErr = fmt.Errorf("boom")
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})
	ack := h.lastAck()
	if ack.AppliedGeneration != 0 || !strings.Contains(ack.LastError, "reload") {
		t.Fatalf("ack = %+v", ack)
	}
	calls := strings.Join(h.admin.callList(), ",")
	if !strings.Contains(calls, "resume") {
		t.Fatalf("expected best-effort resume, calls = %s", calls)
	}
}

func TestResumeFailureDoesNotCompleteTheGeneration(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil
	h.admin.resumeErr = fmt.Errorf("resume boom")
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})
	ack := h.lastAck()
	// Clients only reach the new backend once RESUME succeeds, so a failed
	// RESUME means the switch is not complete and the generation must stay
	// unapplied for the operator to retry or escalate.
	if ack.AppliedGeneration != 0 {
		t.Fatalf("appliedGeneration = %d, want 0", ack.AppliedGeneration)
	}
	if !strings.Contains(ack.LastError, "resume") {
		t.Fatalf("lastError = %q", ack.LastError)
	}
}

func TestPausedAtIsReportedDuringPauseSteps(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	var sawPausedAt bool
	for _, ack := range h.acks {
		if ack.CurrentStep == StepResume && ack.PausedAt != nil {
			sawPausedAt = true
		}
	}
	if !sawPausedAt {
		t.Fatalf("resume step ack must carry pausedAt; acks = %+v", h.acks)
	}
}

func TestHoldModeKeepsPausedUntilResumeGeneration(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseKillReloadHold, contract.KillPolicyActive)
		ch <- desired(2, contract.ApplyModeResume, contract.KillPolicyNone)
	})
	calls := strings.Join(h.admin.callList(), ",")
	// Exactly one resume, and only after the hold generation finished; the
	// resume generation must not write or reload anything.
	if strings.Count(calls, "resume") != 1 {
		t.Fatalf("resume must run exactly once, calls = %s", calls)
	}
	if strings.Count(calls, "reload") != 1 {
		t.Fatalf("resume generation must not reload, calls = %s", calls)
	}
	ack := h.lastAck()
	if ack.AppliedGeneration != 2 {
		t.Fatalf("appliedGeneration = %d, want 2", ack.AppliedGeneration)
	}
	if ack.PausedAt != nil {
		t.Fatalf("pausedAt must clear after resume: %+v", ack)
	}
}

func TestHoldModeIdleAckKeepsPausedAt(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseKillReloadHold, contract.KillPolicyActive)
	})
	ack := h.lastAck()
	if ack.AppliedGeneration != 1 {
		t.Fatalf("hold generation completes at reload: applied = %d", ack.AppliedGeneration)
	}
	if ack.PausedAt == nil {
		t.Fatalf("idle ack while holding must carry pausedAt so the stuck-pause watch stays armed")
	}
}

// desiredT1 is desired() with a short pause-phase timeout and a longer overall
// timeout, so the T1 force lever fires before the apply context expires.
func desiredT1(gen int64, mode contract.ApplyMode, kill contract.KillPolicy) contract.DesiredConfigMap {
	d := desired(gen, mode, kill)
	d.Desired.TimeoutSeconds = 10
	d.Desired.PausePhaseTimeoutMillis = 400
	return d
}

func TestPausePhaseTimeoutForcesKill(t *testing.T) {
	h := newHarness()
	// Pause never drains on its own; only the forced KILL releases it, exactly
	// like the real bare KILL dropping the servers that block PAUSE.
	h.admin.killAllReleases = true
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desiredT1(1, contract.ApplyModePauseKillReloadResume, contract.KillPolicyActive)
	})
	calls := strings.Join(h.admin.callList(), ",")
	if !strings.Contains(calls, "kill-all") {
		t.Fatalf("T1 must force completion with a bare KILL, calls = %s", calls)
	}
	if !strings.Contains(calls, "reload") || !strings.Contains(calls, "resume") {
		t.Fatalf("after forcing, the switch must reload and resume, calls = %s", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 {
		t.Fatalf("forced switch must still complete: applied = %d", ack.AppliedGeneration)
	}
}

func TestLegacyPoolerSkipsKillClientSweepThenForces(t *testing.T) {
	h := newHarness()
	h.admin.noKillClient = true // pre-1.24: no KILL_CLIENT
	h.admin.killAllReleases = true
	h.admin.clients = []admin.ShowClient{{ID: 7, State: "active", Database: "app"}}
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desiredT1(1, contract.ApplyModePauseKillReloadResume, contract.KillPolicyActive)
	})
	calls := strings.Join(h.admin.callList(), ",")
	if strings.Contains(calls, "show-clients") || strings.Contains(calls, "kill:") {
		t.Fatalf("legacy pooler must not run a KILL_CLIENT sweep, calls = %s", calls)
	}
	if !strings.Contains(calls, "kill-all") {
		t.Fatalf("legacy pooler must still force with a bare KILL at T1, calls = %s", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 {
		t.Fatalf("legacy forced switch must complete: applied = %d", ack.AppliedGeneration)
	}
}

func TestReloadRetriesThenSucceeds(t *testing.T) {
	h := newHarness()
	h.admin.reloadFailuresLeft = 2 // fail twice, succeed on the third attempt
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)
	})
	if got := strings.Count(strings.Join(h.admin.callList(), ","), "reload"); got != 3 {
		t.Fatalf("reload must be retried up to 3 times, got %d calls", got)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 || ack.LastError != "" {
		t.Fatalf("generation must apply after a successful retry: %+v", ack)
	}
}

func TestReloadRetriesExhaustLeaveGenerationUnapplied(t *testing.T) {
	h := newHarness()
	h.admin.reloadErr = fmt.Errorf("permanent reload failure")
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)
	})
	if got := strings.Count(strings.Join(h.admin.callList(), ","), "reload"); got != 3 {
		t.Fatalf("reload must be attempted exactly 3 times, got %d", got)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 0 || ack.LastError == "" {
		t.Fatalf("exhausted retries must leave the generation unapplied for T2: %+v", ack)
	}
}

func TestDrainWindowSkippedWhenPauseDrainsNaturally(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil // pause finishes during the drain window
	d := desired(1, contract.ApplyModePauseKillReloadResume, contract.KillPolicyActive)
	d.Desired.DrainMillis = 40
	run(t, h, func(ch chan<- contract.DesiredConfigMap) { ch <- d })
	// A natural drain means no kill sweep ran at all.
	if calls := strings.Join(h.admin.callList(), ","); strings.Contains(calls, "kill:") || strings.Contains(calls, "show-clients") {
		t.Fatalf("clean drain must not kill any client, calls = %s", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 {
		t.Fatalf("generation must complete: %+v", ack)
	}
}

func TestPeriodicStatusReportsHostConnections(t *testing.T) {
	h := newHarness()
	h.applier.StatsInterval = 15 * time.Millisecond
	h.admin.databases = []admin.Database{
		{Name: "app", Host: "pg-0.x.rds", Port: 5432, CurrentConnections: 3, CurrentClientConnections: 10},
		{Name: "reports", Host: "pg-0.x.rds", Port: 5432, CurrentConnections: 2, CurrentClientConnections: 5},
		{Name: "other", Host: "pg-9.x.rds", Port: 5432, CurrentConnections: 1, CurrentClientConnections: 1},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ch := make(chan contract.DesiredConfigMap, 1)
	done := make(chan struct{})
	go func() { h.applier.Run(ctx, ch); close(done) }()
	// Stats only report once a generation has been seen, so apply one first.
	ch <- desired(1, contract.ApplyModeReload, contract.KillPolicyNone)

	var stats []contract.HostConnStat
	deadline := time.After(1500 * time.Millisecond)
	for stats == nil {
		select {
		case <-deadline:
			t.Fatal("no host-connection status was reported")
		case <-time.After(10 * time.Millisecond):
			for _, ack := range h.snapshotAcks() {
				if len(ack.HostConnections) > 0 {
					stats = ack.HostConnections
				}
			}
		}
	}
	cancel()
	<-done

	if len(stats) != 2 {
		t.Fatalf("two distinct hosts expected, got %d: %+v", len(stats), stats)
	}
	// Ordered by host; first host sums both of its databases.
	if stats[0].Host != "pg-0.x.rds" || stats[0].CurrentConnections != 5 || stats[0].CurrentClientConnections != 15 {
		t.Fatalf("per-host sums wrong: %+v", stats[0])
	}
}

func TestResumeFailureTriggersBestEffortResume(t *testing.T) {
	h := newHarness()
	h.admin.pauseRelease <- nil // drain completes; we only care about resume
	h.admin.resumeErr = fmt.Errorf("resume rejected")
	run(t, h, func(ch chan<- contract.DesiredConfigMap) {
		ch <- desired(1, contract.ApplyModePauseReloadResume, contract.KillPolicyNone)
	})
	// 3 in-band retries + 1 detached best-effort attempt = the pooler is never
	// left paused without a release attempt.
	if got := strings.Count(strings.Join(h.admin.callList(), ","), "resume"); got != maxAdminRetries+1 {
		t.Fatalf("resume must be retried %d times then best-effort once, got %d", maxAdminRetries, got)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 0 || ack.LastError == "" {
		t.Fatalf("a failed resume must not complete the generation: %+v", ack)
	}
}

func TestDrainClampedToT1SoForceKillStillFires(t *testing.T) {
	h := newHarness()
	h.admin.killAllReleases = true // only the forced KILL completes the pause
	d := desired(1, contract.ApplyModePauseKillReloadResume, contract.KillPolicyActive)
	d.Desired.TimeoutSeconds = 10
	d.Desired.PausePhaseTimeoutMillis = 400 // T1 = 400ms
	d.Desired.DrainMillis = 60000           // 60s drain, far beyond T1
	run(t, h, func(ch chan<- contract.DesiredConfigMap) { ch <- d })
	// If the drain were not clamped to T1, the agent would block in the drain
	// for 60s (bounded only by the 10s apply ctx) and never force — the ctx
	// would expire and the generation would fail. The clamp makes T1 win.
	calls := strings.Join(h.admin.callList(), ",")
	if !strings.Contains(calls, "kill-all") {
		t.Fatalf("force KILL must fire at T1 despite a large drain, calls = %s", calls)
	}
	if ack := h.lastAck(); ack.AppliedGeneration != 1 {
		t.Fatalf("switch must complete via the T1 force, not time out: %+v", ack)
	}
}
