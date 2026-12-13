package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// --- 가짜 ---

// recorder 는 연결 번호와 SQL 을 순서대로 적는다.
type recorder struct {
	mu  sync.Mutex
	log []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	r.log = append(r.log, s)
	r.mu.Unlock()
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.log...)
}

type fakeDialer struct {
	rec  *recorder
	mu   sync.Mutex
	n    int
	fail func(n int) error                                     // n 번째 Dial 을 실패시킨다
	exec func(ctx context.Context, conn int, sql string) error // nil 이면 성공
	rows func(sql string) []map[string]string
}

func (d *fakeDialer) Dial(context.Context) (Admin, error) {
	d.mu.Lock()
	d.n++
	n := d.n
	d.mu.Unlock()
	if d.fail != nil {
		if err := d.fail(n); err != nil {
			return nil, err
		}
	}
	return &fakeAdmin{d: d, id: n}, nil
}

type fakeAdmin struct {
	d  *fakeDialer
	id int
}

func (a *fakeAdmin) Exec(ctx context.Context, sql string) error {
	a.d.rec.add(fmt.Sprintf("%s@%d", sql, a.id))
	if a.d.exec != nil {
		return a.d.exec(ctx, a.id, sql)
	}
	return nil
}

func (a *fakeAdmin) Query(_ context.Context, sql string) ([]map[string]string, error) {
	a.d.rec.add(fmt.Sprintf("%s@%d", sql, a.id))
	if a.d.rows != nil {
		return a.d.rows(sql), nil
	}
	return nil, nil
}

func (a *fakeAdmin) Close() {}

type fakeAcks struct {
	rec *recorder
	mu  sync.Mutex
	ack contract.Ack
	has bool
	err error
}

func (f *fakeAcks) Load(context.Context) (contract.Ack, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ack, f.has, nil
}

func (f *fakeAcks) Store(_ context.Context, a contract.Ack) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.ack, f.has = a, true
	if f.rec != nil {
		f.rec.add(fmt.Sprintf("ack(%d/%d)", a.ContractVersion, a.AppliedGeneration))
	}
	return nil
}

type nopLog struct{}

func (nopLog) Info(string, ...any)         {}
func (nopLog) Error(string, error, ...any) {}

type fixture struct {
	rec   *recorder
	dial  *fakeDialer
	acks  *fakeAcks
	paths Paths
	app   *Applier
	state *State
	disp  *Display
}

func testPaths(t *testing.T) Paths {
	t.Helper()
	dir := t.TempDir()
	manager := filepath.Join(dir, "manager")
	if err := os.MkdirAll(manager, 0o755); err != nil {
		t.Fatal(err)
	}
	writeSecret(t, manager, contract.SecretKeyAdminUsername, "pgba_admin")
	writeSecret(t, manager, contract.SecretKeyAdminPassword, "admin-pw")
	writeSecret(t, manager, contract.SecretKeyStatsUsername, "pgba_stats")
	writeSecret(t, manager, contract.SecretKeyStatsPassword, "stats-pw")
	return Paths{
		INI: filepath.Join(dir, "pgbouncer.ini"), Userlist: filepath.Join(dir, "userlist.txt"), Marker: filepath.Join(dir, "marker.json"),
		ManagerSecretDir: manager, UserSecretDir: filepath.Join(dir, "user"),
	}
}

func newFixture(t *testing.T, ack *contract.Ack) *fixture {
	t.Helper()
	rec := &recorder{}
	f := &fixture{rec: rec, dial: &fakeDialer{rec: rec}, acks: &fakeAcks{rec: rec}, paths: testPaths(t), state: &State{}}
	if ack != nil {
		f.acks.ack, f.acks.has = *ack, true
	}
	clock := func() time.Time { return time.Unix(1000, 0) }
	f.disp = &Display{B: newLink(f.dial, time.Second), C: newLink(f.dial, time.Second), State: f.state, Clock: clock, Log: nopLog{},
		SelfResumeAfter: time.Minute, ReadEvery: time.Second, PublishEvery: time.Minute}
	secrets := func() (Secrets, error) { return ReadSecrets(f.paths.ManagerSecretDir, f.paths.UserSecretDir) }
	app, err := NewApplier(context.Background(), f.paths, secrets, f.dial, f.acks, clock, nopLog{}, f.state, f.disp)
	if err != nil {
		t.Fatal(err)
	}
	app.group, app.role = "writer", "writer"
	f.app = app
	return f
}

func encode(t *testing.T, d contract.Desired) []byte {
	t.Helper()
	b, err := contract.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func desired(gen int64, mode contract.ApplyMode) contract.Desired {
	d := validDesired()
	d.DesiredGeneration, d.ApplyMode = gen, mode
	return d
}

func sqls(log []string) []string {
	out := make([]string, len(log))
	for i, l := range log {
		out[i], _, _ = strings.Cut(l, "@")
	}
	return out
}

// --- Apply ---

func TestApplyOrder(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.rows = func(sql string) []map[string]string {
		switch sql {
		case "SHOW SERVERS":
			return []map[string]string{{"ptr": "s1", "close_needed": "1"}, {"ptr": "s2", "close_needed": "0"}}
		case "SHOW CLIENTS":
			return []map[string]string{
				{"id": "7", "state": "active", "link": "s1", "database": "app"},
				{"id": "8", "state": "waiting", "link": "s1", "database": "app"},
				{"id": "9", "state": "active", "link": "s2", "database": "app"},
				{"id": "10", "state": "active", "link": "s1", "database": "pgbouncer"},
			}
		}
		return nil
	}
	out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadKillResume)))
	log := f.rec.all()
	t.Logf("%v → %s", log, out)
	want := []string{"PAUSE", "RELOAD", "SHOW SERVERS", "SHOW CLIENTS", "KILL_CLIENT 7", "ack(1/2)"}
	if out != OutcomeAcked || strings.Join(sqls(log), ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, outcome %s", log, out)
	}
	pauseConn, reloadConn := strings.Split(log[0], "@")[1], strings.Split(log[1], "@")[1]
	if pauseConn == reloadConn {
		t.Fatalf("PAUSE and RELOAD share connection %s", pauseConn)
	}
	for _, l := range log[2:5] {
		if !strings.HasSuffix(l, "@"+reloadConn) {
			t.Fatalf("%s did not use the B connection %s", l, reloadConn)
		}
	}
	if _, err := os.Stat(f.paths.INI); err != nil {
		t.Fatalf("ini not written: %v", err)
	}

	before := len(f.rec.all())
	if out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadKillResume))); out != OutcomeSkipped || len(f.rec.all()) != before {
		t.Fatalf("same tuple: outcome %s, new commands %v", out, f.rec.all()[before:])
	}
}

func TestPauseHeldDoesNotBlockReload(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.exec = func(ctx context.Context, _ int, sql string) error {
		if sql == "PAUSE" {
			<-ctx.Done() // 활성 트랜잭션이 끝날 때까지 돌아오지 않는 PAUSE
			return ctx.Err()
		}
		return nil
	}
	start := time.Now()
	out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadResume)))
	if out != OutcomeAcked || time.Since(start) > 2*time.Second {
		t.Fatalf("outcome %s after %v", out, time.Since(start))
	}
	if got := sqls(f.rec.all()); strings.Join(got, ",") != "PAUSE,RELOAD,ack(1/2)" {
		t.Fatalf("order = %v", got)
	}
	if len(f.state.bestEffortErrors) != 0 {
		t.Fatalf("an unanswered PAUSE is not a failure: %v", f.state.bestEffortErrors)
	}
}

func TestReloadFailureSendsCleanupResume(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RELOAD" {
			return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
		}
		return nil
	}
	out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadResume)))
	if out != OutcomeFailed {
		t.Fatalf("outcome = %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "PAUSE,RELOAD,RESUME" {
		t.Fatalf("order = %s", got)
	}
	if a, _ := f.app.Current(); a.AppliedGeneration != 1 {
		t.Fatalf("ack advanced to %d", a.AppliedGeneration)
	}
}

func TestBestEffortFailuresStillAck(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.fail = func(n int) error {
		if n == 1 { // 첫 Dial 은 A 연결(PAUSE)이다
			return errors.New("socket refused")
		}
		return nil
	}
	f.dial.rows = func(sql string) []map[string]string {
		switch sql {
		case "SHOW SERVERS":
			return []map[string]string{{"ptr": "s1", "close_needed": "1"}}
		case "SHOW CLIENTS":
			return []map[string]string{{"id": "7", "state": "active", "link": "s1", "database": "app"}}
		}
		return nil
	}
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if strings.HasPrefix(sql, "KILL_CLIENT") {
			return &pgconn.PgError{Severity: "ERROR", Message: "no such client"}
		}
		return nil
	}
	out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadKillResume)))
	if out != OutcomeAcked {
		t.Fatalf("outcome = %s", out)
	}
	if len(f.state.bestEffortErrors) != 2 {
		t.Fatalf("best-effort errors = %v", f.state.bestEffortErrors)
	}
	if strings.Contains(strings.Join(f.rec.all(), ","), "RESUME") {
		t.Fatal("PAUSE never reached PgBouncer; no cleanup RESUME is needed")
	}
}

func TestResumeBranches(t *testing.T) {
	t.Run("new pod acks without RESUME", func(t *testing.T) {
		f := newFixture(t, nil)
		if out := f.app.Apply(context.Background(), encode(t, desired(3, contract.ApplyResume))); out != OutcomeAcked {
			t.Fatalf("outcome = %s", out)
		}
		if got := strings.Join(sqls(f.rec.all()), ","); got != "ack(1/3)" {
			t.Fatalf("commands = %s", got)
		}
	})
	already := &pgconn.PgError{Severity: "ERROR", Message: "pooler is not paused/suspended"}
	cases := []struct {
		name    string
		err     error
		state   []map[string]string
		outcome Outcome
	}{
		{"resume succeeds", nil, nil, OutcomeAcked},
		{"already resumed and verified", already, []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "no"}}, OutcomeAcked},
		{"already resumed but still paused", already, []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}, OutcomeFailed},
		{"already resumed but no rows", already, nil, OutcomeFailed},
		{"auth error", &pgconn.PgError{Severity: "FATAL", Message: "password authentication failed"}, nil, OutcomeFailed},
		{"timeout", context.DeadlineExceeded, nil, OutcomeFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
			f.dial.exec = func(_ context.Context, _ int, sql string) error {
				if sql == "RESUME" {
					return tc.err
				}
				return nil
			}
			f.dial.rows = func(sql string) []map[string]string {
				if sql == "SHOW STATE" {
					return tc.state
				}
				return nil
			}
			if out := f.app.Apply(context.Background(), encode(t, desired(3, contract.ApplyResume))); out != tc.outcome {
				t.Fatalf("outcome = %s, commands %v", out, f.rec.all())
			}
		})
	}
}

func TestReloadSkipConditions(t *testing.T) {
	ctx := context.Background()
	t.Run("skipReloadAfter matches ack and files unchanged", func(t *testing.T) {
		f := newFixture(t, nil)
		f.app.Apply(ctx, encode(t, desired(4, contract.ApplyReload))) // 파일을 깔고 Ack 4
		n := len(f.rec.all())
		d := desired(5, contract.ApplyReload)
		d.SkipReloadAfterGeneration = 4
		if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeAcked || strings.Contains(strings.Join(f.rec.all()[n:], ","), "RELOAD") {
			t.Fatalf("outcome %s, commands %v", out, f.rec.all()[n:])
		}
		// 파일이 달라지면 같은 hint 여도 RELOAD 한다.
		d = desired(6, contract.ApplyReload)
		d.SkipReloadAfterGeneration = 5
		d.Settings = map[string]string{"listen_port": "6432", "max_client_conn": "200"}
		n = len(f.rec.all())
		f.app.Apply(ctx, encode(t, d))
		if !strings.Contains(strings.Join(f.rec.all()[n:], ","), "RELOAD") {
			t.Fatalf("changed files must reload: %v", f.rec.all()[n:])
		}
	})
	t.Run("fresh pod with matching marker", func(t *testing.T) {
		f := newFixture(t, nil)
		d := desired(7, contract.ApplyReload)
		files, err := Render(d, mustSecrets(t, f.paths))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := WriteAtomic(f.paths.INI, files.INI); err != nil {
			t.Fatal(err)
		}
		if _, err := WriteAtomic(f.paths.Userlist, files.Userlist); err != nil {
			t.Fatal(err)
		}
		f.app.Marker = Marker{ContractVersion: contract.Version, DesiredGeneration: 7}
		if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeAcked || strings.Join(sqls(f.rec.all()), ",") != "ack(1/7)" {
			t.Fatalf("outcome %s, commands %v", out, f.rec.all())
		}
	})
	t.Run("fresh pod with matching marker but changed files", func(t *testing.T) {
		f := newFixture(t, nil)
		f.app.Marker = Marker{ContractVersion: contract.Version, DesiredGeneration: 7}
		if out := f.app.Apply(ctx, encode(t, desired(7, contract.ApplyReload))); out != OutcomeAcked || !strings.Contains(strings.Join(f.rec.all(), ","), "RELOAD") {
			t.Fatalf("outcome %s, commands %v", out, f.rec.all())
		}
	})
}

func mustSecrets(t *testing.T, p Paths) Secrets {
	t.Helper()
	s, err := ReadSecrets(p.ManagerSecretDir, p.UserSecretDir)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestBrokenAndForeignDesired(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	ctx := context.Background()
	if out := f.app.Apply(ctx, nil); out != OutcomeNoTarget {
		t.Fatalf("empty = %s", out)
	}
	if out := f.app.Apply(ctx, []byte("{not json")); out != OutcomeBroken {
		t.Fatalf("broken = %s", out)
	}
	other := desired(2, contract.ApplyReload)
	other.Group = "reader-analytics"
	other.Role = contract.RoleReader
	if out := f.app.Apply(ctx, encode(t, other)); out != OutcomeBroken {
		t.Fatalf("foreign group = %s", out)
	}
	roleOnly := desired(2, contract.ApplyReload)
	roleOnly.Role = contract.RoleReader
	if out := f.app.Apply(ctx, encode(t, roleOnly)); out != OutcomeBroken {
		t.Fatalf("foreign role = %s", out)
	}
	if len(f.rec.all()) != 0 {
		t.Fatalf("no command may be sent: %v", f.rec.all())
	}
	if _, err := os.Stat(f.paths.INI); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("files must stay untouched: %v", err)
	}
	if a, _ := f.app.Current(); a.AppliedGeneration != 1 {
		t.Fatalf("ack moved to %d", a.AppliedGeneration)
	}
	msgs := strings.Join(f.state.applyErrors, "\n")
	if !strings.Contains(msgs, `group="reader-analytics"`) || !strings.Contains(msgs, `pod group="writer"`) {
		t.Fatalf("state must name both identities: %s", msgs)
	}
}

// --- Display ---

func TestSelfResume(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.disp.OnSelfResume, f.disp.CurrentAck = f.app.MarkSelfResumed, f.app.Current
	paused := "yes"
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": paused}}
		}
		return nil
	}
	ctx := context.Background()
	f.disp.tick(ctx) // 재시작 경로: 발견한 시각부터 잰다
	now = now.Add(59 * time.Second)
	f.disp.tick(ctx)
	if strings.Contains(strings.Join(f.rec.all(), ","), "RESUME") {
		t.Fatal("resumed before SelfResumeAfter")
	}
	now = now.Add(time.Second)
	f.disp.tick(ctx)
	if n := strings.Count(strings.Join(sqls(f.rec.all()), ","), "RESUME"); n != 1 {
		t.Fatalf("RESUME count = %d", n)
	}
	if a, _ := f.app.Current(); !a.SelfResumed {
		t.Fatal("selfResumed not recorded")
	}
	paused = "no"
	f.disp.tick(ctx)
	now = now.Add(2 * time.Minute)
	f.disp.tick(ctx)
	if n := strings.Count(strings.Join(sqls(f.rec.all()), ","), "RESUME"); n != 1 {
		t.Fatalf("a cleared measurement must not resume again: %d", n)
	}
}

// 적용 loop 와 display 가 같은 B 연결을 쓴다. -race 로 본다.
func TestApplyAndDisplayConcurrently(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			f.disp.tick(ctx)
			f.disp.notePause(time.Unix(0, 0), contract.Ack{ContractVersion: contract.Version, AppliedGeneration: int64(i)})
		}
	}()
	for g := int64(2); g < 30; g++ {
		f.app.Apply(ctx, encode(t, desired(g, contract.ApplyPauseReloadKillResume)))
	}
	wg.Wait()
}

// --- Kube·init ---

type fakeKube struct {
	mu      sync.Mutex
	watched string
	onData  func(map[string]string)
	ready   chan struct{}
}

func (k *fakeKube) WatchConfigMap(ctx context.Context, _ string, name string, onData func(map[string]string)) error {
	k.mu.Lock()
	k.watched, k.onData = name, onData
	k.mu.Unlock()
	close(k.ready)
	<-ctx.Done()
	return nil
}
func (k *fakeKube) GetPodAnnotations(context.Context, string, string) (map[string]string, error) {
	return nil, nil
}
func (k *fakeKube) PatchPodAnnotations(context.Context, string, string, map[string]string) error {
	return nil
}
func (k *fakeKube) send(data map[string]string) {
	<-k.ready
	k.mu.Lock()
	fn := k.onData
	k.mu.Unlock()
	fn(data)
}

func TestRunInit(t *testing.T) {
	env := Env{Namespace: "db", PodName: "p", Group: "reader-analytics", Role: "reader", ConfigMap: "example-reader-analytics"}
	good := desired(5, contract.ApplyReload)
	good.Group, good.Role = "reader-analytics", contract.RoleReader
	good.Settings = map[string]string{"listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer"}

	t.Run("waits through absent, broken and foreign desired", func(t *testing.T) {
		p := testPaths(t)
		k := &fakeKube{ready: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- RunInit(context.Background(), env, k, p, nopLog{}) }()
		foreign := good
		foreign.Group = "writer"
		k.send(nil)
		k.send(map[string]string{contract.CurrentKey: "{broken"})
		k.send(map[string]string{contract.CurrentKey: string(encode(t, foreign)), "desired.v9.json": "{}"})
		select {
		case err := <-done:
			t.Fatalf("init ended early: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		if _, err := os.Stat(p.Marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("marker written for an unusable desired")
		}
		k.send(map[string]string{contract.CurrentKey: string(encode(t, good))})
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if k.watched != env.ConfigMap {
			t.Fatalf("watched %q", k.watched)
		}
		m, err := ReadMarker(p.Marker)
		if err != nil || m != (Marker{ContractVersion: contract.Version, DesiredGeneration: 5, SocketDir: "/var/run/pgbouncer", ListenPort: 6432}) {
			t.Fatalf("marker = %+v err=%v", m, err)
		}
		if _, err := os.Stat(p.INI); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("canceled while waiting", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		k := &fakeKube{ready: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- RunInit(ctx, env, k, testPaths(t), nopLog{}) }()
		k.send(nil)
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestRunRequiresMarker(t *testing.T) {
	p := testPaths(t)
	err := Run(context.Background(), Env{}, &fakeKube{ready: make(chan struct{})}, p, DefaultOptions(), time.Now, nopLog{})
	if err == nil || !strings.Contains(err.Error(), "init container") {
		t.Fatalf("err = %v", err)
	}
}

// --- ReadEnv ---

func TestReadEnv(t *testing.T) {
	base := map[string]string{
		contract.EnvNamespace: "db", contract.EnvPodName: "p", contract.EnvGroup: "reader-analytics",
		contract.EnvRole: "reader", contract.EnvConfigMap: "example-reader-analytics", contract.EnvSelfResumeAfter: "5m",
	}
	get := func(over map[string]string) func(string) string {
		return func(k string) string {
			if v, ok := over[k]; ok {
				return v
			}
			return base[k]
		}
	}
	e, err := ReadEnv(get(nil))
	if err != nil || e.LogFormat != "plain" || e.SelfResumeAfter != 5*time.Minute || e.ConfigMap != "example-reader-analytics" {
		t.Fatalf("env = %+v err=%v", e, err)
	}
	if _, err := ReadEnv(get(map[string]string{contract.EnvGroup: "writer", contract.EnvRole: "reader"})); err != nil {
		t.Fatalf("group and role must not be compared: %v", err)
	}
	for name, over := range map[string]map[string]string{
		"role missing":    {contract.EnvRole: ""},
		"configmap empty": {contract.EnvConfigMap: ""},
		"bad role":        {contract.EnvRole: "primary"},
		"bad group":       {contract.EnvGroup: "writerx"},
		"reserved name":   {contract.EnvGroup: "reader-writer"},
		"bad duration":    {contract.EnvSelfResumeAfter: "0s"},
		"bad log format":  {contract.EnvLogFormat: "xml"},
	} {
		if _, err := ReadEnv(get(over)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	_, err = ReadEnv(func(string) string { return "" })
	if err == nil || strings.Count(err.Error(), "is required") != 6 {
		t.Fatalf("all six required names must be reported: %v", err)
	}
}

// PAUSE 뒤 Ack 저장이 실패해도 pause 를 남기지 않고, 같은 세대의 재시도는 자가 해제 시계를 밀지 않는다.
func TestAckFailureAfterPauseResumes(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.acks.err = errors.New("apiserver unavailable")
	ctx := context.Background()
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeFailed {
		t.Fatalf("outcome %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "PAUSE,RELOAD,RESUME" {
		t.Fatalf("a failed ack after PAUSE must send a cleanup RESUME: %s", got)
	}

	// 정리 RESUME 마저 실패한 채 재시도하면 측정 시작 시각은 첫 PAUSE 그대로다.
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RESUME" {
			return errors.New("socket gone")
		}
		return nil
	}
	now := time.Unix(1000, 0)
	f.app.Clock = func() time.Time { return now }
	f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume)))
	first := f.disp.pausedSince
	now = now.Add(30 * time.Second)
	f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume)))
	if !f.disp.pausedSince.Equal(first) {
		t.Fatalf("a retry of the same tuple moved the self-resume clock: %v -> %v", first, f.disp.pausedSince)
	}
	f.app.Apply(ctx, encode(t, desired(3, contract.ApplyPauseReloadResume)))
	if !f.disp.pausedSince.Equal(now) {
		t.Fatal("a new paused generation must restart the measurement")
	}
}

// 파일을 바꾼 뒤 RELOAD 가 실패하면, 재시도에서 파일이 그대로여도 RELOAD 를 생략하지 않는다.
func TestReloadOwedAfterFailure(t *testing.T) {
	f := newFixture(t, nil) // Ack 없는 새 Pod: marker 가 같은 세대면 RELOAD 생략 조건이 선다
	d := desired(1, contract.ApplyReload)
	f.app.Marker = Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration}
	fail := true
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RELOAD" && fail {
			return errors.New("socket not ready")
		}
		return nil
	}
	ctx := context.Background()
	if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeFailed {
		t.Fatalf("outcome %s", out)
	}
	fail = false
	if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeAcked {
		t.Fatalf("retry outcome %s", out)
	}
	if n := strings.Count(strings.Join(sqls(f.rec.all()), ","), "RELOAD"); n != 2 {
		t.Fatalf("RELOAD count = %d: the retry must not skip the owed reload", n)
	}
	// Agent 가 재시작해도(새 Applier, 메모리 상태 없음) 지워진 marker 때문에 RELOAD 를 생략하지 않는다.
	m, err := ReadMarker(f.app.Paths.Marker)
	if err != nil || m.ContractVersion != 0 || m.DesiredGeneration != 0 {
		t.Fatalf("marker after rewrite = %+v %v", m, err)
	}
}

// 자가 해제 기록은 pause 를 건 세대에만 붙는다.
func TestSelfResumeMarksOnlyItsTuple(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 3})
	ctx := context.Background()
	if err := f.app.MarkSelfResumed(ctx, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}); err != nil {
		t.Fatal(err)
	}
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("selfResumed attached to a later generation")
	}
	if err := f.app.MarkSelfResumed(ctx, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 3}); err != nil {
		t.Fatal(err)
	}
	if a, _ := f.app.Current(); !a.SelfResumed {
		t.Fatal("selfResumed not recorded for its own generation")
	}
}
