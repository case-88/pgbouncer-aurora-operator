// Tests for the agent apply flow: generation handling, apply-mode
// execution order, and ack correctness (including failure reporting).
package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func mustRenderINI(t *testing.T, desired contract.Desired, accounts ManagerAccounts) string {
	t.Helper()
	ini, err := RenderINI(desired, accounts)
	if err != nil {
		t.Fatalf("render ini: %v", err)
	}
	return ini
}

func TestAdminDSNUsesSimpleProtocol(t *testing.T) {
	parsed, err := pgx.ParseConfig(adminDSN(Config{
		AdminPort:     6432,
		AdminUser:     "admin",
		AdminPassword: "secret",
	}, "/var/run/pgbouncer", adminDatabase))
	if err != nil {
		t.Fatalf("parse admin DSN: %v", err)
	}
	if got := parsed.DefaultQueryExecMode; got != pgx.QueryExecModeSimpleProtocol {
		t.Fatalf("query exec mode = %s, want %s", got, pgx.QueryExecModeSimpleProtocol)
	}
}

func TestRenderINIWriterSingleHost(t *testing.T) {
	got := mustRenderINI(t, contract.Desired{
		Role:         contract.RoleWriter,
		BackendHosts: []string{"db-1.example"},
		BackendPort:  5432,
		Settings: map[string]string{
			"pool_mode":   "transaction",
			"listen_port": "6432",
		},
	}, ManagerAccounts{})
	// The [pgbouncer] section gets the agent-owned auth defaults; no manager
	// accounts here, so no admin_users.
	want := "[databases]\n" +
		"* = host=db-1.example port=5432\n" +
		"\n" +
		"[pgbouncer]\n" +
		"auth_file = /etc/pgbouncer/userlist.txt\n" +
		"auth_type = scram-sha-256\n" +
		"listen_addr = 0.0.0.0\n" +
		"listen_port = 6432\n" +
		"pool_mode = transaction\n" +
		"unix_socket_dir = /var/run/pgbouncer\n" +
		"unix_socket_mode = 0777\n"
	if got != want {
		t.Fatalf("writer ini mismatch:\n got: %q\nwant: %q", got, want)
	}
}

// The manager admin/stats usernames are folded into admin_users/stats_users
// (after any user value, deduped), and a user override of auth_type wins.
func TestRenderINIMergesConsoleUsersAndHonorsAuthOverride(t *testing.T) {
	got := mustRenderINI(t, contract.Desired{
		Role:         contract.RoleWriter,
		BackendHosts: []string{"db-1.example"},
		BackendPort:  5432,
		Settings:     map[string]string{"auth_type": "md5", "admin_users": "ops"},
	}, ManagerAccounts{
		Admin: UserlistAccount{Username: "pgb_admin"},
		Stats: UserlistAccount{Username: "pgb_stats"},
	})
	if !strings.Contains(got, "auth_type = md5\n") {
		t.Fatalf("a user auth_type override must win:\n%s", got)
	}
	if !strings.Contains(got, "admin_users = ops,pgb_admin\n") {
		t.Fatalf("admin_users must append the manager account after the user value:\n%s", got)
	}
	if !strings.Contains(got, "stats_users = pgb_stats\n") {
		t.Fatalf("stats_users must carry the manager stats account:\n%s", got)
	}
}

func TestRenderINIReaderJoinsHostsInDecidedOrder(t *testing.T) {
	got := mustRenderINI(t, contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"db-0.example", "db-2.example"},
		BackendPort:  5432,
		Databases: map[string]map[string]string{
			"*": {
				"server_login_retry": "1",
				"load_balance_hosts": "round-robin",
			},
		},
	}, ManagerAccounts{})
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
		Databases:    map[string]map[string]string{"*": {"y": "2", "x": "1"}},
	}
	first := mustRenderINI(t, d, ManagerAccounts{})
	for i := 0; i < 32; i++ {
		if mustRenderINI(t, d, ManagerAccounts{}) != first {
			t.Fatalf("render is not deterministic")
		}
	}
	// Keys render sorted, with the injected auth defaults in place: the sorted
	// order is a, auth_file, auth_type, b, c.
	if !strings.Contains(first, "a = 1\nauth_file = /etc/pgbouncer/userlist.txt\nauth_type = scram-sha-256\nb = 2\nc = 3\n") {
		t.Fatalf("settings must render sorted by key:\n%s", first)
	}
}

func TestRenderINIRendersAllStructuredSections(t *testing.T) {
	got := mustRenderINI(t, contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"db-a.example", "db-b.example"},
		BackendPort:  5432,
		Databases: map[string]map[string]string{
			"*":   {"load_balance_hosts": "round-robin"},
			"app": {"pool_size": "20"},
		},
		Users: map[string]map[string]string{"app": {"Application_Name": "reader", "pool_mode": "session"}},
		Peers: map[string]map[string]string{"1": {"host": "peer.example", "port": "6432"}},
	}, ManagerAccounts{})

	for _, line := range []string{
		"* = host=db-a.example,db-b.example port=5432 load_balance_hosts=round-robin",
		"app = host=db-a.example,db-b.example port=5432 pool_size=20",
		"[users]\napp = Application_Name=reader pool_mode=session",
		"[peers]\n1 = host=peer.example port=6432",
	} {
		if !strings.Contains(got, line) {
			t.Fatalf("rendered ini missing %q:\n%s", line, got)
		}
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
		WriteConfig: func(ini string) (bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.written = ini
			return true, f.stepLocked("WRITE")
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

type failingSecretReader struct {
	reads int
}

func (f *failingSecretReader) ReadUserlist(context.Context) (string, error) {
	f.reads++
	return "", fmt.Errorf("secret read must not run for resume")
}

func (f *failingSecretReader) ReadManagerAccounts(context.Context) (ManagerAccounts, error) {
	f.reads++
	return ManagerAccounts{}, fmt.Errorf("secret read must not run for resume")
}

func hasCall(calls []string, want string) bool {
	for _, call := range calls {
		if call == want {
			return true
		}
	}
	return false
}

// The reload path must never touch PAUSE/KILL/RESUME: that is the unit
// form of "host list reload keeps client connections".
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
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 4 ||
		ack.AppliedContractVersion != contract.Version || ack.SupportedRange() != contract.CurrentVersionRange() {
		t.Fatalf("ack = %#v", ack)
	}
}

func TestApplyReloadSkipsAdminForProvenUnchangedNormalization(t *testing.T) {
	desired := contract.Desired{
		DesiredGeneration:         5,
		Role:                      contract.RoleWriter,
		BackendHosts:              []string{"db-1.example"},
		BackendPort:               5432,
		ApplyMode:                 contract.ApplyModeReload,
		SkipReloadAfterGeneration: 4,
	}
	configPath := filepath.Join(t.TempDir(), "pgbouncer.ini")
	if err := os.WriteFile(configPath, []byte(mustRenderINI(t, desired, ManagerAccounts{})), 0o644); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	applier.WriteConfig = WriteConfigFile(configPath)
	ack := applier.Apply(context.Background(), desired)

	if got := joined(*calls); got != "" {
		t.Fatalf("an unchanged reload generation must only ack, not run admin commands: %s", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 5 {
		t.Fatalf("unchanged generation ack = %#v", ack)
	}
}

func TestApplyReloadRunsAdminWithoutNormalizationHint(t *testing.T) {
	desired := contract.Desired{
		DesiredGeneration: 5,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"db-1.example"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
	}
	configPath := filepath.Join(t.TempDir(), "pgbouncer.ini")
	if err := os.WriteFile(configPath, []byte(mustRenderINI(t, desired, ManagerAccounts{})), 0o644); err != nil {
		t.Fatalf("seed config: %v", err)
	}

	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	applier.WriteConfig = WriteConfigFile(configPath)
	ack := applier.Apply(context.Background(), desired)

	if got := joined(*calls); got != "RELOAD" {
		t.Fatalf("an ordinary reload must run even when files match: %s", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 5 {
		t.Fatalf("ordinary reload ack = %#v", ack)
	}
}

func TestApplyReloadRunsForUserlistOnlyChange(t *testing.T) {
	desired := contract.Desired{
		DesiredGeneration:         6,
		Role:                      contract.RoleWriter,
		BackendHosts:              []string{"db-1.example"},
		BackendPort:               5432,
		ApplyMode:                 contract.ApplyModeReload,
		SkipReloadAfterGeneration: 5,
	}
	dir := t.TempDir()
	configPath := filepath.Join(dir, "pgbouncer.ini")
	userlistPath := filepath.Join(dir, "userlist.txt")
	secrets := fakeReader{userlist: "\"app\" \"new\"\n"}
	if err := os.WriteFile(configPath, []byte(mustRenderINI(t, desired, ManagerAccounts{})), 0o644); err != nil {
		t.Fatalf("seed config: %v", err)
	}
	if err := os.WriteFile(userlistPath, []byte("\"app\" \"old\"\n"), 0o644); err != nil {
		t.Fatalf("seed userlist: %v", err)
	}

	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	applier.WriteConfig = WriteConfigFile(configPath)
	applier.Secrets = secrets
	applier.UserlistPath = userlistPath
	ack := applier.Apply(context.Background(), desired)

	if got := joined(*calls); got != "RELOAD" {
		t.Fatalf("a userlist-only change must reload once: %s", got)
	}
	if ack.State != contract.AckStateReady || ack.AppliedGeneration != 6 {
		t.Fatalf("userlist-only generation ack = %#v", ack)
	}
}

func TestRunnerAcceptsNormalizationHintOnlyAfterApplyingItsPredecessor(t *testing.T) {
	for _, tc := range []struct {
		name      string
		applied   int64
		wantCalls string
	}{
		{name: "exact predecessor", applied: 4, wantCalls: ""},
		{name: "missed predecessor", applied: 3, wantCalls: "RELOAD"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			desired := contract.Desired{
				DesiredGeneration:         5,
				Role:                      contract.RoleWriter,
				BackendHosts:              []string{"db-1.example"},
				BackendPort:               5432,
				ApplyMode:                 contract.ApplyModeReload,
				SkipReloadAfterGeneration: 4,
			}
			configPath := filepath.Join(t.TempDir(), "pgbouncer.ini")
			if err := os.WriteFile(configPath, []byte(mustRenderINI(t, desired, ManagerAccounts{})), 0o644); err != nil {
				t.Fatalf("seed config: %v", err)
			}
			fake := &fakePgBouncer{}
			applier, calls, _ := fake.applier()
			applier.WriteConfig = WriteConfigFile(configPath)
			runner := Runner{
				Applier:     applier,
				ReadDesired: func(context.Context) (contract.Desired, bool, error) { return desired, true, nil },
				PostAck:     func(context.Context, contract.Ack) error { return nil },
			}
			runner.SeedApplied(tc.applied)
			if err := runner.Step(context.Background()); err != nil {
				t.Fatalf("step: %v", err)
			}
			if got := joined(*calls); got != tc.wantCalls {
				t.Fatalf("calls = %q, want %q", got, tc.wantCalls)
			}
		})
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
	// A PAUSE that completes on its own must NOT wait out the full drain grace:
	// the grace only gates the ACTIVE-client sweep, which a clean pause skips.
	for _, slept := range *sleeps {
		if slept >= 1500*time.Millisecond {
			t.Fatalf("clean PAUSE must not serve the full drain grace: %v", *sleeps)
		}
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
// only a later resume generation releases it.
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
	for _, slept := range *sleeps {
		if slept >= 1500*time.Millisecond {
			t.Fatalf("clean PAUSE must not serve the full drain grace: %v", *sleeps)
		}
	}
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("a hold acks holding with the generation claimed: %#v", ack)
	}
}

func TestApplyResumeOnlyReleases(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	secrets := &failingSecretReader{}
	applier.Secrets = secrets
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
	if secrets.reads != 0 || fake.written != "" {
		t.Fatalf("resume must skip Secret and config I/O: reads=%d written=%q", secrets.reads, fake.written)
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

// The pause phase sweeps only active clients: stuck work dies by KILL_CLIENT,
// waiting clients keep their TCP —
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

// A 1.24+ pooler never receives bare KILL. If KILL_CLIENT cannot make PAUSE
// return, the hard deadline reports an error and leaves waiting clients intact.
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
	if hasCall(*calls, "KILL") {
		t.Fatalf("a KILL_CLIENT-capable pooler must never receive bare KILL: %s", joined(*calls))
	}
	if !hasCall(*calls, "KILL_CLIENT 7") {
		t.Fatalf("active-client sweeps must continue until the hard deadline: %s", joined(*calls))
	}
}

// A configured drain longer than T1 cannot postpone the first KILL_CLIENT
// sweep beyond T1. This keeps the phase deadline meaningful without using
// the destructive bare KILL on a modern pooler.
func TestApplyPausePhaseClampsDrainToT1(t *testing.T) {
	fake := &fakePgBouncer{actives: []int64{7}}
	applier, calls, _ := fake.applier()
	ack := applier.Apply(context.Background(), contract.Desired{
		DesiredGeneration:       5,
		Role:                    contract.RoleWriter,
		BackendHosts:            []string{"10.0.0.42"},
		BackendPort:             5432,
		ApplyMode:               contract.ApplyModeHold,
		DrainMillis:             5000,
		PausePhaseTimeoutMillis: 300,
	})
	if ack.State != contract.AckStateHolding || ack.AppliedGeneration != 5 {
		t.Fatalf("ack = %#v", ack)
	}
	if !hasCall(*calls, "KILL_CLIENT 7") {
		t.Fatalf("drain grace must be clamped to T1: %s", joined(*calls))
	}
	if hasCall(*calls, "KILL") {
		t.Fatalf("a modern pooler must not receive bare KILL: %s", joined(*calls))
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
// unblock.
func TestApplyPoolLetsTheSweepRunWhilePauseBlocks(t *testing.T) {
	shared := &poolAdmin{actives: []int64{7}, release: make(chan struct{})}
	sess := func() Session { return Session{Exec: shared.exec, Query: shared.query} }
	applier := Applier{
		Console:     AdminConsole{Pool: NewPool(sess(), sess())},
		WriteConfig: func(string) (bool, error) { return true, nil },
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

// TimeoutSeconds bounds the whole attempt. A RELOAD that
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
		WriteConfig: func(string) (bool, error) { return true, nil },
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
// releases a hold with a resume — the sidecar loop.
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
	// But the seeded generation posts one ready ack immediately (no admin), so
	// the operator sees the Pod converged without waiting for the stats tick.
	if len(acks) != 1 || acks[0].AppliedGeneration != 3 || acks[0].AppliedContractVersion != contract.Version ||
		acks[0].State != contract.AckStateReady ||
		len(acks[0].CurrentBackendHosts) != 1 {
		t.Fatalf("seeded generation must post one ready ack with hosts: %+v", acks)
	}

	// Generation 4 (a reader host change): applied once, acked.
	desired.DesiredGeneration = 4
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if r.Applied() != 4 || joined(*calls) != "WRITE>RELOAD" {
		t.Fatalf("gen 4 must apply once: applied=%d calls=%s", r.Applied(), joined(*calls))
	}
	// The same generation again is a no-op (already applied AND already acked).
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if joined(*calls) != "WRITE>RELOAD" {
		t.Fatalf("an already-applied generation must not re-apply: %s", joined(*calls))
	}
	if len(acks) != 2 || acks[1].AppliedGeneration != 4 {
		t.Fatalf("seeded ack (gen 3) then one ack for gen 4: %+v", acks)
	}
}

// A failed ack PATCH must be retried on its own, never by re-applying the
// generation — the disruptive PAUSE/KILL/RELOAD runs exactly once.
func TestRunnerRetriesAckWithoutReapplying(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, calls, _ := fake.applier()
	postFails := true
	var posted []contract.Ack
	r := &Runner{
		Applier: applier,
		ReadDesired: func(context.Context) (contract.Desired, bool, error) {
			return contract.Desired{DesiredGeneration: 5, Role: contract.RoleWriter,
				BackendHosts: []string{"10.0.0.42"}, BackendPort: 5432,
				ApplyMode: contract.ApplyModeSwitch, DrainMillis: 1}, true, nil
		},
		PostAck: func(_ context.Context, a contract.Ack) error {
			if postFails {
				return errTest
			}
			posted = append(posted, a)
			return nil
		},
	}

	// First Step: the switch applies (PAUSE...RESUME) but the ack PATCH fails.
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("a failed ack must not fail the step: %v", err)
	}
	firstCalls := joined(*calls)
	if !strings.Contains(firstCalls, "PAUSE") || r.Applied() != 5 {
		t.Fatalf("the switch must apply and commit despite the ack failure: applied=%d calls=%s", r.Applied(), firstCalls)
	}

	// Second Step: the ack retries and succeeds — with NO further admin work.
	postFails = false
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("step: %v", err)
	}
	if joined(*calls) != firstCalls {
		t.Fatalf("a redelivered ack must not re-run the pause phase: before=%s after=%s", firstCalls, joined(*calls))
	}
	if len(posted) != 1 || posted[0].AppliedGeneration != 5 {
		t.Fatalf("the ack must eventually post exactly once: %+v", posted)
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

func TestKillClientFromVersion(t *testing.T) {
	cases := []struct {
		version string
		want    bool
	}{
		{"PgBouncer 1.24.0", true},
		{"PgBouncer 1.24.1", true},
		{"PgBouncer 1.23.1", false},
		{"PgBouncer 1.21.0", false},
		{"1.24", true},
		{"v1.24.0", true},
		{"PgBouncer 2.0.1", true},
		{"PgBouncer 0.9.9", false},
		{"unparsable garbage", true}, // unknown reads true; T1 force cleans up
		{"", true},
	}
	for _, tc := range cases {
		if got := killClientFromVersion(tc.version); got != tc.want {
			t.Errorf("killClientFromVersion(%q) = %v, want %v", tc.version, got, tc.want)
		}
	}
}

func TestVersionTextTakesFirstNonEmptyCell(t *testing.T) {
	rows := []map[string]string{{"blank": "", "version": "PgBouncer 1.24.0"}}
	if got := versionText(rows); got != "PgBouncer 1.24.0" {
		t.Fatalf("versionText = %q, want the version cell", got)
	}
	if got := versionText(nil); got != "" {
		t.Fatalf("versionText(nil) = %q, want empty", got)
	}
}

func TestMarkerRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "generation")

	// A missing marker reads as 0, not an error.
	if got, err := ReadMarker(path); err != nil || got != 0 {
		t.Fatalf("ReadMarker(missing) = %d, %v; want 0, nil", got, err)
	}

	if err := WriteMarker(path, 42); err != nil {
		t.Fatalf("WriteMarker: %v", err)
	}
	if got, err := ReadMarker(path); err != nil || got != 42 {
		t.Fatalf("ReadMarker = %d, %v; want 42, nil", got, err)
	}
}

// fakeReader stands in for the init source (ConfigMap + both Secrets).
type fakeReader struct {
	desired  contract.Desired
	ok       bool
	err      error
	userlist string
	accounts ManagerAccounts
}

func (f fakeReader) ReadDesired(context.Context) (contract.Desired, bool, error) {
	return f.desired, f.ok, f.err
}
func (f fakeReader) ReadUserlist(context.Context) (string, error) { return f.userlist, nil }
func (f fakeReader) ReadManagerAccounts(context.Context) (ManagerAccounts, error) {
	return f.accounts, nil
}

// The init container renders the ini, the generation marker, AND the userlist
// (app users from the user Secret + admin/stats from the manager Secret) so
// PgBouncer can accept the sidecar's admin login. The explicit userlist path
// is a test injection for the operator-owned auth_file location.
func TestRenderInitConfigWritesConfigMarkerAndUserlist(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "pgbouncer.ini")
	markerPath := filepath.Join(dir, "generation")
	userlistPath := filepath.Join(dir, "userlist.txt")
	desired := contract.Desired{
		ContractVersion:   contract.Version,
		DesiredGeneration: 7,
		Role:              contract.RoleWriter,
		BackendHosts:      []string{"writer.example.com"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
		Settings:          map[string]string{"auth_type": "scram-sha-256"},
	}
	src := fakeReader{
		desired:  desired,
		ok:       true,
		userlist: "\"app_user\" \"app_pw\"\n",
		accounts: ManagerAccounts{
			Admin: UserlistAccount{Username: "pgb_admin", Password: "admin_pw"},
			Stats: UserlistAccount{Username: "pgb_stats", Password: "stats_pw"},
		},
	}
	if err := os.WriteFile(userlistPath, []byte("stale"), 0o600); err != nil {
		t.Fatalf("seed restricted userlist: %v", err)
	}

	if err := RenderInitConfig(context.Background(), src, src, configPath, markerPath, userlistPath); err != nil {
		t.Fatalf("RenderInitConfig: %v", err)
	}
	if got, err := ReadMarker(markerPath); err != nil || got != 7 {
		t.Fatalf("marker = %d, %v; want 7, nil", got, err)
	}
	ini, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read ini: %v", err)
	}
	if string(ini) != mustRenderINI(t, desired, src.accounts) {
		t.Fatalf("rendered ini mismatch:\n%s", ini)
	}
	// The userlist must land at the operator-owned auth_file with all accounts.
	list, err := os.ReadFile(userlistPath)
	if err != nil {
		t.Fatalf("read userlist: %v", err)
	}
	want := "\"app_user\" \"app_pw\"\n\"pgb_admin\" \"admin_pw\"\n\"pgb_stats\" \"stats_pw\"\n"
	if string(list) != want {
		t.Fatalf("userlist =\n%q\nwant\n%q", list, want)
	}
	info, err := os.Stat(userlistPath)
	if err != nil {
		t.Fatalf("stat userlist: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("userlist mode = %o, want 644", got)
	}
}

// With no desired payload yet, the init still writes the userlist (so admin
// login works) to the fallback path, and records generation 0.
func TestRenderInitConfigWithNoDesiredWritesUserlistAndZeroMarker(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "pgbouncer.ini")
	markerPath := filepath.Join(dir, "generation")
	userlistFallback := filepath.Join(dir, "userlist.txt")
	src := fakeReader{
		ok:       false,
		accounts: ManagerAccounts{Admin: UserlistAccount{Username: "pgb_admin", Password: "admin_pw"}},
	}

	if err := RenderInitConfig(context.Background(), src, src, configPath, markerPath, userlistFallback); err != nil {
		t.Fatalf("RenderInitConfig: %v", err)
	}
	if got, err := ReadMarker(markerPath); err != nil || got != 0 {
		t.Fatalf("marker = %d, %v; want 0, nil", got, err)
	}
	if _, err := os.ReadFile(configPath); !os.IsNotExist(err) {
		t.Fatalf("expected no ini written when nothing is published, got err %v", err)
	}
	list, err := os.ReadFile(userlistFallback)
	if err != nil {
		t.Fatalf("read userlist fallback: %v", err)
	}
	if string(list) != "\"pgb_admin\" \"admin_pw\"\n" {
		t.Fatalf("userlist = %q, want the admin account", list)
	}
}

// RenderUserlist folds the manager admin/stats into the user's userlist,
// dedups, and fails on a username that carries two different passwords.
func TestRenderUserlist(t *testing.T) {
	admin := UserlistAccount{Username: "pgb_admin", Password: "admin_pw"}
	stats := UserlistAccount{Username: "pgb_stats", Password: "stats_pw"}

	got, err := RenderUserlist("\"app\" \"app_pw\"\n# comment\n\n", admin, stats)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	want := "\"app\" \"app_pw\"\n\"pgb_admin\" \"admin_pw\"\n\"pgb_stats\" \"stats_pw\"\n"
	if got != want {
		t.Fatalf("userlist =\n%q\nwant\n%q", got, want)
	}

	// An identical duplicate is dropped (no error).
	if got, err := RenderUserlist("\"pgb_admin\" \"admin_pw\"\n", admin); err != nil || got != "\"pgb_admin\" \"admin_pw\"\n" {
		t.Fatalf("identical dup = %q, %v; want single line", got, err)
	}
	// A conflicting duplicate is a hard error.
	if _, err := RenderUserlist("\"pgb_admin\" \"different\"\n", admin); err == nil {
		t.Fatalf("a username with two different passwords must fail")
	}
	// An empty (absent) stats account is skipped.
	if got, err := RenderUserlist("", admin, UserlistAccount{}); err != nil || got != "\"pgb_admin\" \"admin_pw\"\n" {
		t.Fatalf("empty account = %q, %v; want just admin", got, err)
	}
}

func TestKubeIOReadDesired(t *testing.T) {
	valid, err := contract.EncodeDesired(contract.Desired{
		DesiredGeneration: 3,
		Role:              contract.RoleReader,
		BackendHosts:      []string{"r1.example.com", "r2.example.com"},
		BackendPort:       5432,
		ApplyMode:         contract.ApplyModeReload,
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	client := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample-reader"},
		Data:       map[string]string{contract.DesiredKey: string(valid)},
	})
	io := KubeIO{Client: client, Namespace: "default", ConfigMapName: "sample-reader"}

	desired, ok, err := io.ReadDesired(context.Background())
	if err != nil || !ok {
		t.Fatalf("ReadDesired = ok %v, err %v; want ok, nil", ok, err)
	}
	if desired.DesiredGeneration != 3 || desired.Role != contract.RoleReader {
		t.Fatalf("desired = %+v; want generation 3 reader", desired)
	}

	// A missing ConfigMap is ok=false, not an error.
	missing := KubeIO{Client: client, Namespace: "default", ConfigMapName: "absent"}
	if _, ok, err := missing.ReadDesired(context.Background()); ok || err != nil {
		t.Fatalf("ReadDesired(absent) = ok %v, err %v; want false, nil", ok, err)
	}
}

// Watch opens a live watch on the role ConfigMap so the sidecar reacts to a
// published generation instead of polling.
func TestKubeIOWatchDeliversConfigMapEvents(t *testing.T) {
	client := fake.NewSimpleClientset()
	io := KubeIO{Client: client, Namespace: "default", ConfigMapName: "sample-writer"}
	w, err := io.Watch(context.Background())
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	defer w.Stop()

	_, err = client.CoreV1().ConfigMaps("default").Create(context.Background(),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample-writer"}},
		metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	select {
	case ev := <-w.ResultChan():
		if ev.Type != watch.Added {
			t.Fatalf("event = %v, want Added", ev.Type)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("watch delivered no event")
	}
}

func TestKubeIOPostAck(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample-writer-abc"},
	})
	io := KubeIO{Client: client, Namespace: "default", PodName: "sample-writer-abc"}

	ack := contract.Ack{AppliedGeneration: 5, State: contract.AckStateReady}
	if err := io.PostAck(context.Background(), ack); err != nil {
		t.Fatalf("PostAck: %v", err)
	}

	pod, err := client.CoreV1().Pods("default").Get(context.Background(), "sample-writer-abc", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	raw, ok := pod.Annotations[contract.AckKey]
	if !ok {
		t.Fatalf("ack annotation not set; annotations=%v", pod.Annotations)
	}
	got, err := contract.ParseAck([]byte(raw))
	if err != nil {
		t.Fatalf("parse posted ack: %v", err)
	}
	if got.AppliedGeneration != 5 || got.State != contract.AckStateReady {
		t.Fatalf("posted ack = %+v; want generation 5 ready", got)
	}
}

// AdminUsername returns the trimmed admin account name from the mounted manager
// Secret, and "" when the key is absent so the caller keeps its flag default.
func TestMountedSecretsAdminUsername(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, contract.SecretKeyAdminUsername), []byte("  pgb_admin \n"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := (MountedSecrets{ManagerDir: dir}).AdminUsername(); got != "pgb_admin" {
		t.Fatalf("AdminUsername() = %q, want trimmed %q", got, "pgb_admin")
	}
	if got := (MountedSecrets{ManagerDir: t.TempDir()}).AdminUsername(); got != "" {
		t.Fatalf("absent admin_username must yield empty, got %q", got)
	}
}

// A failed ack PATCH is logged once per fresh failure (log-on-change): the
// first failure logs, its retries do not re-log (the retry bypasses deliver
// and surfaces the error), and a later fresh failure logs again.
func TestRunnerLogsAckFailureOnce(t *testing.T) {
	fake := &fakePgBouncer{}
	applier, _, _ := fake.applier()
	postFails := true
	gen := int64(5)
	var logs []error
	r := &Runner{
		Applier: applier,
		ReadDesired: func(context.Context) (contract.Desired, bool, error) {
			return contract.Desired{DesiredGeneration: gen, Role: contract.RoleWriter,
				BackendHosts: []string{"10.0.0.7"}, BackendPort: 5432,
				ApplyMode: contract.ApplyModeReload}, true, nil
		},
		PostAck: func(_ context.Context, _ contract.Ack) error {
			if postFails {
				return errTest
			}
			return nil
		},
		LogError: func(err error) { logs = append(logs, err) },
	}

	// Gen 5: apply + ack fails -> deliver stashes and logs once (step returns nil).
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("a failed ack must not fail the apply step: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("a fresh ack failure must log once, got %d", len(logs))
	}
	// Retry still failing: the pending-ack path surfaces the error and does NOT
	// re-log via LogError.
	if err := r.Step(context.Background()); err == nil {
		t.Fatalf("a still-failing retry must surface the error")
	}
	if len(logs) != 1 {
		t.Fatalf("a retry must not re-log via LogError, got %d", len(logs))
	}
	// Recover: the pending ack delivers, clearing pendingAck.
	postFails = false
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("recovered retry: %v", err)
	}
	// A NEW generation whose ack fails afresh logs again.
	postFails = true
	gen = 6
	if err := r.Step(context.Background()); err != nil {
		t.Fatalf("gen 6 apply: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("a later fresh failure must log again, got %d", len(logs))
	}
}
