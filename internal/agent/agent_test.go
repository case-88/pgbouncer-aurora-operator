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
		if rows := a.d.rows(sql); rows != nil {
			return rows, nil
		}
	}
	if sql == "SHOW VERSION" {
		return []map[string]string{{"version": "PgBouncer 1.25.2"}}, nil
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

// restart 는 Agent container 재시작이다. 메모리 상태 없이 디스크의 marker 와 fakeAcks 의 Ack 로 새 Applier 를 만든다.
func (f *fixture) restart(t *testing.T) {
	t.Helper()
	app, err := NewApplier(context.Background(), f.paths, f.app.Secrets, f.dial, f.acks, f.app.Clock, nopLog{}, f.state, f.disp)
	if err != nil {
		t.Fatal(err)
	}
	app.group, app.role = "writer", "writer"
	f.app = app
}

// layFiles 는 init 이 d 를 렌더한 Pod 를 만든다. 두 파일과 marker(cv, gen) 를 쓰고 Agent 를 다시 띄운다.
func (f *fixture) layFiles(t *testing.T, d contract.Desired) {
	t.Helper()
	files, err := Render(d, mustSecrets(t, f.paths))
	if err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string][]byte{f.paths.INI: files.INI, f.paths.Userlist: files.Userlist} {
		if _, err := WriteAtomic(path, data); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteMarker(f.paths.Marker, Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration}); err != nil {
		t.Fatal(err)
	}
	f.restart(t)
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
	want := []string{"SHOW VERSION", "PAUSE", "RELOAD", "SHOW SERVERS", "SHOW CLIENTS", "KILL_CLIENT 7", "ack(2/2)"}
	if out != OutcomeAcked || strings.Join(sqls(log), ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, outcome %s", log, out)
	}
	pauseConn, reloadConn := strings.Split(log[1], "@")[1], strings.Split(log[2], "@")[1]
	if pauseConn == reloadConn {
		t.Fatalf("PAUSE and RELOAD share connection %s", pauseConn)
	}
	for _, l := range append([]string{log[0]}, log[3:6]...) {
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
	if got := sqls(f.rec.all()); strings.Join(got, ",") != "SHOW VERSION,PAUSE,RELOAD,ack(2/2)" {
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
	if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION,PAUSE,RELOAD,RESUME" {
		t.Fatalf("order = %s", got)
	}
	if a, _ := f.app.Current(); a.AppliedGeneration != 1 {
		t.Fatalf("ack advanced to %d", a.AppliedGeneration)
	}
}

func TestBestEffortFailuresStillAck(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.fail = func(n int) error {
		if n == 2 { // 첫 Dial 은 B(SHOW VERSION), 둘째가 A 연결(PAUSE)이다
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
	t.Run("new pod sends RESUME too", func(t *testing.T) {
		// PAUSE 뒤 Ack 와 정리 RESUME 이 모두 실패했거나 PAUSE 직후 재시작한 Pod 는 Ack 없이 paused 다.
		f := newFixture(t, nil)
		d := desired(3, contract.ApplyResume)
		f.layFiles(t, d) // 파일이 이 세대 그대로면 RELOAD 없이 RESUME 만 간다
		if out := f.app.Apply(context.Background(), encode(t, d)); out != OutcomeAcked {
			t.Fatalf("outcome = %s", out)
		}
		if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION,RESUME,ack(2/3)" {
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
		f.layFiles(t, d)
		if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeAcked || strings.Join(sqls(f.rec.all()), ",") != "SHOW VERSION,ack(2/7)" {
			t.Fatalf("outcome %s, commands %v", out, f.rec.all())
		}
	})
	t.Run("fresh pod with matching marker but changed files", func(t *testing.T) {
		f := newFixture(t, nil)
		if err := WriteMarker(f.paths.Marker, Marker{ContractVersion: contract.Version, DesiredGeneration: 7}); err != nil {
			t.Fatal(err)
		}
		f.restart(t)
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
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("the watchdog must not call the Kubernetes API; selfResumed is recorded by the publish loop")
	}
	f.disp.publish(ctx)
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
	ann     map[string]string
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
func (k *fakeKube) PatchPodAnnotations(_ context.Context, _ string, _ string, set map[string]string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ann == nil {
		k.ann = map[string]string{}
	}
	for key, v := range set {
		k.ann[key] = v
	}
	return nil
}
func (k *fakeKube) annotation(key string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.ann[key]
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
		// latestBox 는 최신 게시물만 남긴다. 입력마다 그 사유가 state annotation 에 실릴 때까지 기다려야 셋 모두 처리된다.
		for _, step := range []struct {
			data   map[string]string
			reason string
		}{
			{nil, "no desired published"},
			{map[string]string{contract.CurrentKey: "{broken"}, "desired is not readable"},
			{map[string]string{contract.CurrentKey: string(encode(t, foreign)), "desired.v9.json": "{}"}, "desired is for another identity"},
		} {
			k.send(step.data)
			eventually(t, 2*time.Second, "init waiting reason: "+step.reason, func() bool {
				return strings.Contains(k.annotation(contract.AnnotationState), step.reason)
			})
		}
		select {
		case err := <-done:
			t.Fatalf("init ended early: %v", err)
		default:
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
	t.Run("socket coordinates are read the way PgBouncer reads them", func(t *testing.T) {
		// PgBouncer 는 "06432" 를 8진수 3354 로 듣고 unix_socket_dir 앞뒤 공백을 뗀다. marker 좌표가 실제 socket 과 갈리면 안 된다.
		p := testPaths(t)
		k := &fakeKube{ready: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- RunInit(context.Background(), env, k, p, nopLog{}) }()
		octal, padded := good, good
		octal.Settings = map[string]string{"listen_port": "06432", "unix_socket_dir": "/var/run/pgbouncer"}
		padded.Settings = map[string]string{"listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer "}
		// 입력마다 거절 사유(그 입력의 좌표가 적힌 문구)가 state annotation 에 실릴 때까지 기다린다. annotation 은 JSON 이라 따옴표가 \" 다.
		for _, step := range []struct {
			d      contract.Desired
			reason string
		}{
			{octal, `listen_port=\"06432\"`},
			{padded, `unix_socket_dir=\"/var/run/pgbouncer \"`},
		} {
			k.send(map[string]string{contract.CurrentKey: string(encode(t, step.d))})
			eventually(t, 2*time.Second, "init refusing "+step.reason, func() bool {
				return strings.Contains(k.annotation(contract.AnnotationState), step.reason)
			})
		}
		select {
		case err := <-done:
			t.Fatalf("init accepted unusable socket coordinates: %v", err)
		default:
		}
		if _, err := os.Stat(p.Marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("marker written for unusable socket coordinates")
		}
		k.send(map[string]string{contract.CurrentKey: string(encode(t, good))})
		if err := <-done; err != nil {
			t.Fatal(err)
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

// PAUSE 뒤 Ack 저장이 실패하면 pause 를 남기지 않고, 같은 tuple 의 재시도는 Ack 저장만 다시 한다(PAUSE 를 다시 걸지 않는다).
func TestAckFailureAfterPauseRetriesOnlyTheAck(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.acks.err = errors.New("apiserver unavailable")
	ctx := context.Background()
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeFailed {
		t.Fatalf("outcome %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION,PAUSE,RELOAD,RESUME" {
		t.Fatalf("a failed ack after PAUSE must send a cleanup RESUME: %s", got)
	}
	n := len(f.rec.all())
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeFailed {
		t.Fatalf("retry outcome %s", out)
	}
	if extra := f.rec.all()[n:]; len(extra) != 0 {
		t.Fatalf("a retry of an applied tuple must only store the ack, got %v", extra)
	}
	f.acks.err = nil
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeAcked {
		t.Fatalf("retry outcome %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()[n:]), ","); got != "ack(2/2)" {
		t.Fatalf("retry commands = %s", got)
	}
}

// RELOAD 와 정리 RESUME 이 모두 실패한 세대를 다시 적용하면 PAUSE 를 다시 보내지만, 같은 세대의 재시도는 자가 해제 시계를 밀지 않는다.
func TestPauseRetryKeepsSelfResumeClock(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RELOAD" || sql == "RESUME" {
			return &pgconn.PgError{Severity: "ERROR", Message: "refused"}
		}
		return nil
	}
	ctx := context.Background()
	now := time.Unix(1000, 0)
	f.app.Clock = func() time.Time { return now }
	f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadResume)))
	first := f.disp.pausedSince
	if first.IsZero() {
		t.Fatal("a sent PAUSE must start the measurement")
	}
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

// 파일을 바꾼 뒤 RELOAD 가 실패하면, 재시도에서 파일이 그대로여도 RELOAD 를 생략하지 않는다. 그 사이 Agent 가 재시작해도 같다.
func TestReloadOwedAfterFailure(t *testing.T) {
	for name, restart := range map[string]bool{"retry in the same process": false, "retry after an agent restart": true} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, nil) // Ack 없는 새 Pod: marker 가 같은 세대면 RELOAD 생략 조건이 선다
			d := desired(1, contract.ApplyReload)
			if err := WriteMarker(f.paths.Marker, Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration}); err != nil {
				t.Fatal(err)
			}
			f.restart(t)
			fail := true
			f.dial.exec = func(_ context.Context, _ int, sql string) error {
				if sql == "RELOAD" && fail {
					return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
				}
				return nil
			}
			ctx := context.Background()
			if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeFailed {
				t.Fatalf("outcome %s", out)
			}
			if restart {
				// 새 Applier 는 메모리의 reloadOwed 를 모른다. 파일을 바꾸기 전에 지운 marker 만이 RELOAD 가 남았음을 알린다.
				f.restart(t)
			}
			fail = false
			n := len(f.rec.all())
			if out := f.app.Apply(ctx, encode(t, d)); out != OutcomeAcked {
				t.Fatalf("retry outcome %s", out)
			}
			if !strings.Contains(strings.Join(f.rec.all()[n:], ","), "RELOAD") {
				t.Fatalf("the retry must not skip the owed reload: %v", f.rec.all()[n:])
			}
		})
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

// retryGateAcks 는 첫 Store 를 붙잡았다가 실패시키고, 다음 Store 부터 받는다.
// Ack 저장이 API 때문에 실패하는 동안 자가 RESUME 과 재시도가 겹치는 경로를 만든다.
type retryGateAcks struct {
	fakeAcks
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (g *retryGateAcks) Store(ctx context.Context, a contract.Ack) error {
	var err error
	g.once.Do(func() {
		close(g.entered)
		<-g.release
		err = errors.New("apiserver unavailable")
	})
	if err != nil {
		return err
	}
	return g.fakeAcks.Store(ctx, a)
}

// Ack 저장 전에 Watchdog 이 자가 RESUME 을 하면, 늦게 저장되는 그 세대의 Ack 에 selfResumed 가 보존돼야 한다.
func TestSelfResumeBeforeAckRetryKeepsSelfResumed(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.app.Clock = func() time.Time { return now }
	f.disp.OnSelfResume, f.disp.CurrentAck = f.app.MarkSelfResumed, f.app.Current
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}
		}
		return nil
	}
	gate := &retryGateAcks{entered: make(chan struct{}), release: make(chan struct{})}
	f.app.Acks = gate
	ctx := context.Background()
	out := make(chan Outcome, 1)
	raw := encode(t, desired(2, contract.ApplyPauseReloadResume))
	go func() { out <- f.app.Apply(ctx, raw) }()
	select {
	case <-gate.entered: // PAUSE·RELOAD 뒤 Ack 저장이 붙잡혀 있다
	case result := <-out:
		t.Fatalf("expected Ack attempt, got %s", result)
	}
	now = now.Add(time.Minute)
	f.disp.tick(ctx) // 실제 Watchdog 이 gen2 pause 를 RESUME 한다
	published := make(chan struct{})
	go func() { defer close(published); f.disp.publish(ctx) }()
	close(gate.release) // 첫 Ack 저장은 실패한다
	if got := <-out; got != OutcomeFailed {
		t.Fatalf("outcome = %s", got)
	}
	<-published
	n := len(f.rec.all())
	if got := f.app.Apply(ctx, raw); got != OutcomeAcked {
		t.Fatalf("ack retry outcome = %s", got)
	}
	if extra := f.rec.all()[n:]; len(extra) != 0 {
		t.Fatalf("ack retry must not resend PAUSE or stale state: %v", extra)
	}
	if a, ok, err := gate.Load(ctx); err != nil || !ok || !a.SelfResumed || a.AppliedGeneration != 2 {
		t.Fatal("selfResumed lost when the Ack was stored after the self RESUME")
	}
}

// Ack 를 아직 저장하지 못한 세대의 자가 해제는 그 세대의 Ack 가 늦게 저장될 때 붙고, 다음 세대로 넘어가지 않는다.
func TestSelfResumedWaitsForItsAckAndStopsAtIt(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	ctx := context.Background()
	if err := f.app.MarkSelfResumed(ctx, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}); err != nil {
		t.Fatal(err)
	}
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("selfResumed attached to the older Ack")
	}
	f.acks.err = errors.New("apiserver unavailable")
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyReload))); out != OutcomeFailed {
		t.Fatalf("gen2 first outcome = %s", out)
	}
	f.acks.err = nil
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyReload))); out != OutcomeAcked {
		t.Fatalf("gen2 outcome = %s", out)
	}
	if a, _ := f.app.Current(); !a.SelfResumed {
		t.Fatal("deferred selfResumed not attached when its generation was stored")
	}
	if out := f.app.Apply(ctx, encode(t, desired(3, contract.ApplyReload))); out != OutcomeAcked {
		t.Fatalf("gen3 outcome = %s", out)
	}
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("selfResumed carried into the next generation")
	}
}

// Ack 되지 않은 세대의 자가 해제는 그 세대를 건너뛴 다음 세대에도 붙지 않는다.
func TestSelfResumedPendingDoesNotLeakOverSkippedGeneration(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	if err := f.app.MarkSelfResumed(ctx, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}); err != nil {
		t.Fatal(err)
	}
	if out := f.app.Apply(ctx, encode(t, desired(3, contract.ApplyReload))); out != OutcomeAcked {
		t.Fatalf("gen3 outcome = %s", out)
	}
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("unapplied generation's selfResumed leaked into the next generation")
	}
}

// --- 검수 수정(§5.14 재검토) ---

// 1.25.0 미만 PgBouncer 에는 어떤 세대도 Ack 하지 않는다(D-48). 파일도 다른 명령도 건드리지 않고 state 에 버전과 사유를 남긴다.
func TestApplyRefusesOldPgBouncer(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW VERSION" {
			return []map[string]string{{"version": "PgBouncer 1.24.1"}}
		}
		return nil
	}
	if out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeFailed {
		t.Fatalf("outcome = %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION" {
		t.Fatalf("commands = %s", got)
	}
	if a, _ := f.app.Current(); a.AppliedGeneration != 1 {
		t.Fatalf("ack advanced to %d", a.AppliedGeneration)
	}
	if _, err := os.Stat(f.paths.INI); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("files must stay untouched: %v", err)
	}
	if js := f.state.json(); !strings.Contains(js, `"pgbouncerVersion":"PgBouncer 1.24.1"`) || !strings.Contains(js, "below 1.25.0") {
		t.Fatalf("state = %s", js)
	}
}

func TestSupportedVersion(t *testing.T) {
	for v, want := range map[string]bool{
		"PgBouncer 1.25.0": true, "PgBouncer 1.25.2": true, "PgBouncer 1.26.1": true, "PgBouncer 2.0.0": true,
		"PgBouncer 1.24.1": false, "PgBouncer 1.9.0": false, "PgBouncer 1": false, "pgbouncer 1.25.2": false, "": false,
	} {
		if got := supportedVersion(v); got != want {
			t.Errorf("supportedVersion(%q) = %v", v, got)
		}
	}
}

// resume 세대도 파일을 렌더해 디스크와 견준다. 앞 pause 세대를 쓰지 못한 Pod 는 RESUME 전에 새 host 로 RELOAD 한다.
func TestResumeGenerationRewritesStaleFiles(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.layFiles(t, withDB(desired(1, contract.ApplyReload))) // blue host 로 돈다. pause 세대(green)는 이 Pod 에 닿지 못했다
	resume := withDB(desired(3, contract.ApplyResume))
	resume.BackendHosts = []string{"10.0.9.9"}
	if out := f.app.Apply(context.Background(), encode(t, resume)); out != OutcomeAcked {
		t.Fatalf("outcome = %s, commands %v", out, f.rec.all())
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION,RELOAD,RESUME,ack(2/3)" {
		t.Fatalf("commands = %s", got)
	}
	if ini, err := os.ReadFile(f.paths.INI); err != nil || !strings.Contains(string(ini), "10.0.9.9") {
		t.Fatalf("the resume generation was acked with stale hosts: %s %v", ini, err)
	}
}

// Secret 이 바뀌면 Ack 한 세대를 다시 렌더해 파일을 바꾸고 RELOAD 만 한다. PAUSE·sweep·Ack 는 건드리지 않는다.
func TestRefreshAppliesSecretChange(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	ctx := context.Background()
	if out := f.app.Apply(ctx, encode(t, desired(2, contract.ApplyPauseReloadKillResume))); out != OutcomeAcked {
		t.Fatalf("outcome = %s", out)
	}
	n := len(f.rec.all())
	f.app.Refresh(ctx)
	if extra := f.rec.all()[n:]; len(extra) != 0 {
		t.Fatalf("unchanged secrets must not reload: %v", extra)
	}

	if err := os.MkdirAll(f.paths.UserSecretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeSecret(t, f.paths.UserSecretDir, contract.SecretKeyUserlist, `"app_user" "pw"`+"\n")
	f.app.Refresh(ctx)
	if got := strings.Join(sqls(f.rec.all()[n:]), ","); got != "RELOAD" {
		t.Fatalf("refresh commands = %s", got)
	}
	if ul, err := os.ReadFile(f.paths.Userlist); err != nil || !strings.Contains(string(ul), `"app_user" "pw"`) {
		t.Fatalf("userlist not re-rendered: %s %v", ul, err)
	}
	if a, _ := f.app.Current(); a != (contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}) {
		t.Fatalf("a refresh must not touch the ack: %+v", a)
	}

	// RELOAD 가 실패하면 파일이 이미 같아도 다음 회차에 다시 RELOAD 한다.
	writeSecret(t, f.paths.UserSecretDir, contract.SecretKeyUserlist, `"app_user" "pw2"`+"\n")
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RELOAD" {
			return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
		}
		return nil
	}
	f.app.Refresh(ctx)
	if !strings.Contains(strings.Join(f.state.applyErrors, "\n"), "refresh: RELOAD") {
		t.Fatalf("state = %v", f.state.applyErrors)
	}
	f.dial.exec = nil
	n = len(f.rec.all())
	f.app.Refresh(ctx)
	if got := strings.Join(sqls(f.rec.all()[n:]), ","); got != "RELOAD" {
		t.Fatalf("an owed reload must be retried: %s", got)
	}

	// 새 세대가 실패 중이면 그 세대가 쓴 파일을 Ack 한 세대로 되돌리지 않는다.
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RELOAD" {
			return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
		}
		return nil
	}
	next := withDB(desired(3, contract.ApplyReload))
	next.BackendHosts = []string{"10.0.9.9"}
	if out := f.app.Apply(ctx, encode(t, next)); out != OutcomeFailed {
		t.Fatalf("outcome = %s", out)
	}
	n = len(f.rec.all())
	f.app.Refresh(ctx)
	if extra := f.rec.all()[n:]; len(extra) != 0 {
		t.Fatalf("refresh ran while a newer generation is failing: %v", extra)
	}
	if ini, _ := os.ReadFile(f.paths.INI); !strings.Contains(string(ini), "10.0.9.9") {
		t.Fatal("refresh rewrote the failing generation's files")
	}
}

// withDB 는 database 항목 하나를 더한다. backend host 는 [databases] 항목에만 렌더된다.
func withDB(d contract.Desired) contract.Desired {
	d.Databases = map[string]map[string]string{"app": {"dbname": "app"}}
	return d
}

// reader 그룹을 닫는 빈 목록은 database 항목 없이 렌더하고 RELOAD 한다. 닫힌 채 다시 뜬 Pod 의 init 도 같은 파일을 쓰고,
// 목록이 다시 채워지면 database 가 돌아온다.
func TestEmptyBackendHostsCloseAndReopenTheGroup(t *testing.T) {
	reader := func(gen int64, hosts ...string) contract.Desired {
		d := withDB(desired(gen, contract.ApplyReload))
		d.Group, d.Role, d.BackendHosts = "reader-az", contract.RoleReader, append([]string{}, hosts...)
		return d
	}
	databases := func(p Paths) string {
		t.Helper()
		ini, err := os.ReadFile(p.INI)
		if err != nil {
			t.Fatal(err)
		}
		body, _, _ := strings.Cut(strings.TrimPrefix(string(ini), "[databases]\n"), "\n[pgbouncer]\n")
		return body
	}
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.layFiles(t, reader(1, "10.0.1.2"))
	f.app.group, f.app.role = "reader-az", "reader"
	if !strings.Contains(databases(f.paths), "10.0.1.2") {
		t.Fatalf("setup: databases = %q", databases(f.paths))
	}

	closed := reader(2)
	if out := f.app.Apply(context.Background(), encode(t, closed)); out != OutcomeAcked {
		t.Fatalf("closing: outcome %s, commands %v, errors %v", out, f.rec.all(), f.state.applyErrors)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); !strings.HasSuffix(got, "RELOAD,ack(2/2)") || databases(f.paths) != "" {
		t.Fatalf("closing: commands %s, databases %q", got, databases(f.paths))
	}

	p := testPaths(t)
	closed.Settings = map[string]string{"listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer"}
	if _, err := renderInit(closed, p); err != nil {
		t.Fatalf("init of a closed group: %v", err)
	}
	if got := databases(p); got != "" {
		t.Fatalf("init of a closed group: databases %q", got)
	}

	if out := f.app.Apply(context.Background(), encode(t, reader(3, "10.0.1.3"))); out != OutcomeAcked {
		t.Fatalf("reopening: outcome %s, commands %v", out, f.rec.all())
	}
	if got := strings.Join(sqls(f.rec.all()), ","); !strings.HasSuffix(got, "RELOAD,ack(2/3)") || !strings.Contains(databases(f.paths), "10.0.1.3") {
		t.Fatalf("reopening: commands %s, databases %q", got, databases(f.paths))
	}
}

// marker 의 렌더 세대는 어느 파일을 바꾸기보다도 먼저 지운다. 바꾸는 도중에 멈춰도 재시작한 Agent 가 RELOAD 를 건너뛰지 않는다.
func TestMarkerClearedBeforeFilesReplaced(t *testing.T) {
	for name, blocked := range map[string]func(Paths) string{
		"first write (pgbouncer.ini) fails": func(p Paths) string { return p.INI },
		"second write (userlist.txt) fails": func(p Paths) string { return p.Userlist },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, nil)
			d := desired(4, contract.ApplyReload)
			if err := WriteMarker(f.paths.Marker, Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration, SocketDir: "/s", ListenPort: 6432}); err != nil {
				t.Fatal(err)
			}
			f.restart(t)
			if err := os.Mkdir(blocked(f.paths), 0o755); err != nil { // 이 경로가 디렉터리라 그 파일 쓰기(rename)가 실패한다
				t.Fatal(err)
			}
			if out := f.app.Apply(context.Background(), encode(t, d)); out != OutcomeFailed {
				t.Fatalf("outcome = %s", out)
			}
			m, err := ReadMarker(f.paths.Marker)
			if err != nil || m != (Marker{SocketDir: "/s", ListenPort: 6432}) {
				t.Fatalf("marker after a failed replace = %+v %v", m, err)
			}
		})
	}
}

// SHOW STATE 를 묻는 사이 PAUSE 가 나가면, 그 질의의 paused=no 로 새 측정을 지우지 않는다.
func TestReadKeepsMeasurementOfPauseSentDuringQuery(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			f.disp.notePause(time.Unix(1000, 0), contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "no"}}
		}
		return nil
	}
	f.disp.read(context.Background(), time.Unix(1000, 0))
	if f.disp.pausedSince.IsZero() {
		t.Fatal("an observation taken before the PAUSE cleared its measurement")
	}
}

// 나가지 않은 PAUSE 는 자가 해제 시계를 시작하지 않는다.
func TestPauseDialFailureStartsNoMeasurement(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.fail = func(int) error { return errors.New("socket refused") }
	if f.app.pause(context.Background(), contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}) {
		t.Fatal("PAUSE reported as sent")
	}
	if !f.disp.pausedSince.IsZero() {
		t.Fatal("a PAUSE that never left started the self-resume clock")
	}
}

type blockingAcks struct{ entered, release chan struct{} }

func (b blockingAcks) Load(context.Context) (contract.Ack, bool, error) {
	return contract.Ack{}, false, nil
}
func (b blockingAcks) Store(context.Context, contract.Ack) error {
	close(b.entered)
	<-b.release
	return nil
}

// Ack 저장이 API 에 매달려도 Current(Display 의 읽기가 부른다)는 기다리지 않는다.
func TestAckStoreDoesNotBlockCurrent(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	acks := blockingAcks{entered: make(chan struct{}), release: make(chan struct{})}
	f.app.Acks = acks
	done := make(chan Outcome, 1)
	go func() { done <- f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyReload))) }()
	<-acks.entered
	got := make(chan struct{})
	go func() { f.app.Current(); close(got) }()
	select {
	case <-got:
	case <-time.After(time.Second):
		t.Error("Current waited for the ack patch")
	}
	close(acks.release)
	if out := <-done; out != OutcomeAcked {
		t.Fatalf("outcome = %s", out)
	}
}

type hangingStore struct{}

func (hangingStore) StoreDisplay(ctx context.Context, _, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

// state·stats 게시가 API 에 매달려도 자가 해제 감시는 돈다.
func TestSelfResumeNotBlockedByPublish(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	var mu sync.Mutex
	paused := true
	f.dial.rows = func(sql string) []map[string]string {
		if sql != "SHOW STATE" {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		v := "no"
		if paused {
			v = "yes"
		}
		return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": v}}
	}
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RESUME" {
			mu.Lock()
			paused = false
			mu.Unlock()
		}
		return nil
	}
	f.disp.Clock, f.disp.SelfResumeAfter, f.disp.ReadEvery, f.disp.Store = time.Now, 50*time.Millisecond, 10*time.Millisecond, hangingStore{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.disp.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		p := paused
		mu.Unlock()
		if !p {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no self RESUME while the display publish hangs")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type deadlineKube struct {
	fakeKube
	mu        sync.Mutex
	deadlines []time.Duration // 호출 때 ctx 의 남은 시간. 마감이 없으면 -1
}

func (k *deadlineKube) note(ctx context.Context) {
	left := time.Duration(-1)
	if dl, ok := ctx.Deadline(); ok {
		left = time.Until(dl)
	}
	k.mu.Lock()
	k.deadlines = append(k.deadlines, left)
	k.mu.Unlock()
}
func (k *deadlineKube) GetPodAnnotations(ctx context.Context, _, _ string) (map[string]string, error) {
	k.note(ctx)
	return nil, nil
}
func (k *deadlineKube) PatchPodAnnotations(ctx context.Context, _, _ string, _ map[string]string) error {
	k.note(ctx)
	return nil
}

// Pod annotation 읽기·쓰기는 마감을 건다. API 가 응답하지 않아도 적용과 게시가 그 자리에 서지 않는다.
func TestPodStoreCallsHaveDeadline(t *testing.T) {
	k := &deadlineKube{}
	s := podStore{k: k, namespace: "db", pod: "p"}
	ctx := context.Background()
	s.Load(ctx)
	s.Store(ctx, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	s.StoreDisplay(ctx, "{}", "{}")
	if len(k.deadlines) != 3 {
		t.Fatalf("calls = %d", len(k.deadlines))
	}
	for i, left := range k.deadlines {
		if left <= 0 || left > 10*time.Second {
			t.Errorf("call %d: remaining deadline %v, want a deadline of at most 10s", i, left)
		}
	}
}

// spec 이 적은 user Secret 의 mount 는 있는데 userlist.txt 가 없으면 state 에 경고를 남기고, 파일이 생기면 지운다.
func TestUserSecretWarning(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	f.app.Apply(ctx, encode(t, desired(1, contract.ApplyReload)))
	if strings.Contains(f.state.json(), "userSecretWarning") {
		t.Fatal("no user Secret mount means no user Secret was named; nothing to warn")
	}
	if err := os.MkdirAll(f.paths.UserSecretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	f.app.Apply(ctx, encode(t, desired(2, contract.ApplyReload)))
	if !strings.Contains(f.state.json(), "userSecretWarning") {
		t.Fatalf("state = %s", f.state.json())
	}
	writeSecret(t, f.paths.UserSecretDir, contract.SecretKeyUserlist, `"app_user" "pw"`+"\n")
	f.app.Apply(ctx, encode(t, desired(3, contract.ApplyReload)))
	if strings.Contains(f.state.json(), "userSecretWarning") {
		t.Fatalf("warning kept after the file appeared: %s", f.state.json())
	}
}

type recLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *recLog) Info(msg string, _ ...any) { l.add(msg) }
func (l *recLog) Error(msg string, err error, _ ...any) {
	l.add(msg + ": " + err.Error())
}
func (l *recLog) add(s string) {
	l.mu.Lock()
	l.msgs = append(l.msgs, s)
	l.mu.Unlock()
}
func (l *recLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.msgs...)
}

// init 의 렌더 실패는 Secret 을 고치면 알림 없이도 풀린다. 사유 문구가 바뀌면 다시 로그하고, 사유를 state annotation 에 남긴다.
func TestRunInitRetriesRenderFailure(t *testing.T) {
	t.Parallel()
	env := Env{Namespace: "db", PodName: "p", Group: "writer", Role: "writer", ConfigMap: "example-writer"}
	d := desired(5, contract.ApplyReload)
	d.Settings = map[string]string{"listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer"}
	p := testPaths(t)
	if err := os.MkdirAll(p.UserSecretDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeSecret(t, p.UserSecretDir, contract.SecretKeyUserlist, `"pgba_admin" "other-pw"`+"\n") // admin 이름에 다른 password
	k := &fakeKube{ready: make(chan struct{})}
	log := &recLog{}
	done := make(chan error, 1)
	go func() { done <- RunInit(context.Background(), env, k, p, log) }()
	send := func() { k.send(map[string]string{contract.CurrentKey: string(encode(t, d))}) }
	send()
	waitFor := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s; logs %v, state %q", what, log.all(), k.annotation(contract.AnnotationState))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// 두 실패는 문구가 다르다: 첫째는 "password 가 둘이다", 둘째는 "1번째 줄이 … 형식이 아니다".
	const firstReason, secondReason = "password 가 둘이다", "1번째 줄"
	renderFailures := func() []string {
		var out []string
		for _, m := range log.all() {
			if strings.HasPrefix(m, "init waiting: render failed") {
				out = append(out, m)
			}
		}
		return out
	}
	waitFor("render failure in the state annotation", func() bool {
		return strings.Contains(k.annotation(contract.AnnotationState), "render failed") &&
			strings.Contains(k.annotation(contract.AnnotationState), firstReason)
	})

	writeSecret(t, p.UserSecretDir, contract.SecretKeyUserlist, "pgba_admin other-pw\n") // 다른 이유로 실패한다
	send()
	waitFor("the changed reason in the state annotation", func() bool {
		st := k.annotation(contract.AnnotationState)
		return strings.Contains(st, secondReason) && !strings.Contains(st, firstReason)
	})
	// 로그는 annotation 보다 먼저 남는다. 사유마다 한 줄씩, 바뀐 사유의 문구로 남아야 한다.
	if got := renderFailures(); len(got) != 2 || !strings.Contains(got[0], firstReason) || !strings.Contains(got[1], secondReason) {
		t.Fatalf("render failure logs = %q", got)
	}
	// Secret 을 그대로 두고 applyRetry 를 넘긴다. 같은 사유로 한 번 이상 다시 실패하지만 로그는 늘지 않아야 한다.
	time.Sleep(applyRetry + time.Second)
	if got := renderFailures(); len(got) != 2 {
		t.Fatalf("a reason that did not change was logged again: %q", got)
	}

	writeSecret(t, p.UserSecretDir, contract.SecretKeyUserlist, `"app_user" "pw"`+"\n") // 고쳤다. 새 게시는 없다
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(applyRetry + 3*time.Second):
		t.Fatal("init did not retry the render after the secret was fixed")
	}
	if st := k.annotation(contract.AnnotationState); strings.Contains(st, "initWaiting") {
		t.Fatalf("init finished but the state annotation still has its waiting reason: %s", st)
	}
}

// 정리 RESUME 이 "이미 해제됨" 으로 돌아오면 pause 는 이미 풀려 있다. 실패로 적지 않고 자가 해제 측정을 지운다.
func TestCleanupResumeAlreadyResumedClearsPause(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1})
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		switch sql {
		case "RELOAD":
			return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
		case "RESUME":
			return &pgconn.PgError{Severity: "ERROR", Message: "pooler is not paused/suspended"}
		}
		return nil
	}
	if out := f.app.Apply(context.Background(), encode(t, desired(2, contract.ApplyPauseReloadResume))); out != OutcomeFailed {
		t.Fatalf("outcome = %s", out)
	}
	if got := strings.Join(sqls(f.rec.all()), ","); got != "SHOW VERSION,PAUSE,RELOAD,RESUME" {
		t.Fatalf("order = %s", got)
	}
	if !f.disp.pausedSince.IsZero() {
		t.Fatal("an already-resumed cleanup RESUME left the self-resume measurement running")
	}
	if msgs := strings.Join(f.state.bestEffortErrors, "\n"); strings.Contains(msgs, "cleanup RESUME") {
		t.Fatalf("an already-resumed cleanup RESUME was recorded as a failure: %s", msgs)
	}
}

// Ack 를 읽는 일(bindAck)이 자가 RESUME 을 보내는 사이에 끝나도, 그 자가 해제는 읽은 Ack 세대의 selfResumed 로 남는다.
func TestBindAckDuringSelfResumeKeepsRecord(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.disp.OnSelfResume = f.app.MarkSelfResumed // CurrentAck 는 비워 둔다. Ack 를 아직 읽지 못한 Run 과 같다
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}
		}
		return nil
	}
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql == "RESUME" {
			f.disp.bindAck(f.app.Current()) // RESUME 이 PgBouncer 에 가 있는 사이 Run 이 Ack 를 읽었다
		}
		return nil
	}
	ctx := context.Background()
	f.disp.tick(ctx) // 세대를 모르는 pause 를 발견한다
	now = now.Add(time.Minute)
	f.disp.tick(ctx) // 자가 RESUME
	if n := strings.Count(strings.Join(sqls(f.rec.all()), ","), "RESUME"); n != 1 {
		t.Fatalf("RESUME count = %d", n)
	}
	f.disp.publish(ctx)
	if a, _ := f.app.Current(); !a.SelfResumed {
		t.Fatal("selfResumed lost when the ack was bound while the self RESUME was in flight")
	}
}

// 앞 세대의 자가 해제 기록을 아직 쓰지 못했는데 다음 세대의 자가 해제가 일어나도, 두 기록 모두 남는다.
func TestSelfResumeRecordSurvivesLaterSelfResume(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.disp.OnSelfResume, f.disp.CurrentAck = f.app.MarkSelfResumed, f.app.Current
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}
		}
		return nil
	}
	ctx := context.Background()
	f.disp.notePause(now, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now = now.Add(time.Minute)
	f.disp.tick(ctx) // 2세대의 자가 RESUME
	f.acks.err = errors.New("apiserver unavailable")
	f.disp.publish(ctx) // 기록하지 못했다
	f.disp.notePause(now, contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 3})
	now = now.Add(time.Minute)
	f.disp.tick(ctx) // 3세대의 자가 RESUME. Ack 는 아직 2세대다
	if n := strings.Count(strings.Join(sqls(f.rec.all()), ","), "RESUME"); n != 2 {
		t.Fatalf("RESUME count = %d", n)
	}
	f.acks.err = nil
	f.disp.publish(ctx)
	if a, _ := f.app.Current(); a.AppliedGeneration != 2 || !a.SelfResumed {
		t.Fatalf("the earlier generation's selfResumed was lost: %+v", a)
	}
	if out := f.app.Apply(ctx, encode(t, desired(3, contract.ApplyReload))); out != OutcomeAcked {
		t.Fatalf("gen3 outcome = %s", out)
	}
	if a, _ := f.app.Current(); a.AppliedGeneration != 3 || !a.SelfResumed {
		t.Fatalf("the later generation's selfResumed was lost: %+v", a)
	}
}

// cancelOnPatchKube 는 첫 state annotation 쓰기 안에서 fire 를 한 번 부른다.
type cancelOnPatchKube struct {
	*fakeKube
	once sync.Once
	fire func()
}

func (k *cancelOnPatchKube) PatchPodAnnotations(ctx context.Context, namespace, pod string, set map[string]string) error {
	k.once.Do(k.fire)
	return k.fakeKube.PatchPodAnnotations(ctx, namespace, pod, set)
}

// ctx 가 끝난 뒤에는 유효한 게시물이 와 있어도 렌더를 시작하지 않고 ctx.Err() 를 돌려준다.
// select 는 준비된 갈래 가운데 하나를 무작위로 고르므로 여러 번 돌려 본다.
func TestRunInitDoesNotRenderAfterCancel(t *testing.T) {
	env := Env{Namespace: "db", PodName: "p", Group: "writer", Role: "writer", ConfigMap: "example-writer"}
	good := desired(5, contract.ApplyReload)
	good.Settings = map[string]string{"listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer"}
	for i := 0; i < 20; i++ {
		p := testPaths(t)
		ctx, cancel := context.WithCancel(context.Background())
		k := &cancelOnPatchKube{fakeKube: &fakeKube{ready: make(chan struct{})}}
		// "no desired published" 사유를 쓰는 동안 유효한 게시물이 오고 ctx 가 끝난다. 다음 select 에는 둘 다 준비돼 있다.
		k.fire = func() {
			k.send(map[string]string{contract.CurrentKey: string(encode(t, good))})
			cancel()
		}
		done := make(chan error, 1)
		go func() { done <- RunInit(ctx, env, k, p, nopLog{}) }()
		k.send(nil)
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("run %d: err = %v, want context.Canceled", i, err)
		}
		if _, err := os.Stat(p.Marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("run %d: init rendered after its context ended", i)
		}
		cancel()
	}
}

// 끊긴 재사용 연결에서 실패해 새 연결로 다시 보낸 자가 RESUME 이 "이미 해제됨" 을 받으면, 첫 RESUME 이 PgBouncer 에서
// 실행되고 응답만 잃었을 수 있다. 자가 해제로 기록한다.
func TestSelfResumeAlreadyResumedAfterRetryIsRecorded(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.disp.OnSelfResume, f.disp.CurrentAck = f.app.MarkSelfResumed, f.app.Current
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}
		}
		return nil
	}
	resumes := 0
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql != "RESUME" {
			return nil
		}
		resumes++
		if resumes == 1 {
			return errors.New("conn closed") // PgBouncer 는 실행했고 응답만 잃었다
		}
		return &pgconn.PgError{Severity: "ERROR", Message: "pooler is not paused/suspended"}
	}
	ctx := context.Background()
	if err := f.disp.B.exec(ctx, "RELOAD"); err != nil { // B 를 이미 열려 있던 연결로 만든다
		t.Fatal(err)
	}
	f.disp.tick(ctx)
	now = now.Add(time.Minute)
	f.disp.tick(ctx)
	if resumes != 2 {
		t.Fatalf("RESUME sent %d times, want the lost attempt and one resend", resumes)
	}
	if !f.disp.pausedSince.IsZero() {
		t.Fatal("the measurement kept running after the pause was released")
	}
	f.disp.publish(ctx)
	if a, _ := f.app.Current(); !a.SelfResumed {
		t.Fatal("selfResumed lost when the resent self RESUME found the pause already released")
	}
}

// 자가 RESUME 이 첫 시도에서 곧바로 "이미 해제됨" 을 받으면 다른 경로가 먼저 푼 것이다. 측정만 지우고 selfResumed 는 남기지 않는다.
func TestSelfResumeAlreadyResumedOnFirstAttemptIsNotRecorded(t *testing.T) {
	f := newFixture(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2})
	now := time.Unix(1000, 0)
	f.disp.Clock = func() time.Time { return now }
	f.disp.OnSelfResume, f.disp.CurrentAck = f.app.MarkSelfResumed, f.app.Current
	f.dial.rows = func(sql string) []map[string]string {
		if sql == "SHOW STATE" {
			return []map[string]string{{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}}
		}
		return nil
	}
	resumes := 0
	f.dial.exec = func(_ context.Context, _ int, sql string) error {
		if sql != "RESUME" {
			return nil
		}
		resumes++
		return &pgconn.PgError{Severity: "ERROR", Message: "pooler is not paused/suspended"}
	}
	ctx := context.Background()
	if err := f.disp.B.exec(ctx, "RELOAD"); err != nil { // 이미 열려 있던 연결이어도 첫 시도의 답이면 기록하지 않는다
		t.Fatal(err)
	}
	f.disp.tick(ctx)
	now = now.Add(time.Minute)
	f.disp.tick(ctx)
	if resumes != 1 {
		t.Fatalf("RESUME sent %d times", resumes)
	}
	if !f.disp.pausedSince.IsZero() {
		t.Fatal("the measurement kept running after the pause was found released")
	}
	f.disp.publish(ctx)
	if a, _ := f.app.Current(); a.SelfResumed {
		t.Fatal("selfResumed recorded for a pause that another path released")
	}
}
