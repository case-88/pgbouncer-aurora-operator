// §5.14 · internal/agent · 완료 기준: 결정적 렌더, 원자적 파일, 다섯 ApplyMode 와 실패 표, A/B 분리, 자가 해제, init
package agent

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// ─── fakes ───────────────────────────────────────────────────────────────────

type fakeAdmin struct {
	d      *fakeDialer
	id     int
	closed bool
}

func (a *fakeAdmin) Exec(ctx context.Context, sql string) error {
	a.d.mu.Lock()
	a.d.log = append(a.d.log, sqlOn(a.id, sql))
	err, failed := a.d.fail[sql]
	hang := strings.HasPrefix(sql, "PAUSE") && a.d.pauseHangs
	a.d.mu.Unlock()
	if failed {
		return err
	}
	if hang {
		// 실제 pgconn 은 context 취소로 연결을 닫고 돌아온다. 붙든 PAUSE 를 흉내 낸다.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pauseWindow * 10):
		}
	}
	return nil
}

func (a *fakeAdmin) Query(_ context.Context, sql string) ([]map[string]string, error) {
	a.d.mu.Lock()
	defer a.d.mu.Unlock()
	a.d.log = append(a.d.log, sqlOn(a.id, sql))
	if err, ok := a.d.fail[sql]; ok {
		return nil, err
	}
	return a.d.rows[sql], nil
}

func (a *fakeAdmin) Close() {
	a.d.mu.Lock()
	defer a.d.mu.Unlock()
	a.closed = true
	a.d.closed++
}

type fakeDialer struct {
	mu         sync.Mutex
	dials      int
	closed     int
	dialErr    error
	fail       map[string]error
	rows       map[string][]map[string]string
	log        []string
	pauseHangs bool
}

func sqlOn(id int, sql string) string { return "c" + itoa(id) + ":" + sql }

func itoa(i int) string { return string(rune('0' + i)) }

func (d *fakeDialer) Dial(context.Context) (Admin, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dialErr != nil {
		return nil, d.dialErr
	}
	d.dials++
	return &fakeAdmin{d: d, id: d.dials}, nil
}

func (d *fakeDialer) commands() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.log...)
}

func (d *fakeDialer) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.log = nil
}

type fakeAcks struct {
	mu   sync.Mutex
	ack  contract.Ack
	has  bool
	err  error
	puts int
}

func (a *fakeAcks) Load(context.Context) (contract.Ack, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.ack, a.has, nil
}

func (a *fakeAcks) Store(_ context.Context, ack contract.Ack) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.err != nil {
		return a.err
	}
	a.ack, a.has, a.puts = ack, true, a.puts+1
	return nil
}

func (a *fakeAcks) StoreDisplay(_ context.Context, state, stats string) error { return nil }

type nopLog struct{}

func (nopLog) Info(string, ...any)         {}
func (nopLog) Error(string, error, ...any) {}

func secrets() Secrets {
	return Secrets{AdminUser: "admin", AdminPassword: "apw", StatsUser: "stats", StatsPassword: "spw", Userlist: "\"app\" \"app\"\"pw\"\n; comment\n\n\"admin\" \"apw\"\n"}
}

func desired(gen int64, mode contract.ApplyMode, hosts ...string) contract.Desired {
	return contract.Desired{ContractVersion: contract.Version, DesiredGeneration: gen, Role: contract.RoleReader, BackendHosts: hosts, BackendPort: 5432, ApplyMode: mode,
		Settings:  map[string]string{"pool_mode": "transaction", "listen_port": "6432", "unix_socket_dir": "/var/run/pgbouncer", "unix_socket_mode": "0777", "listen_addr": "*", "auth_type": "md5"},
		Databases: map[string]map[string]string{"*": {}}}
}

func encode(t *testing.T, d contract.Desired) []byte {
	t.Helper()
	b, err := contract.Encode(d)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ─── 렌더·파일 ────────────────────────────────────────────────────────────────

func TestRenderIsDeterministicAndMergesManagerAccounts(t *testing.T) {
	d := desired(3, contract.ApplyReload, "b.example", "a.example")
	f1, err := Render(d, secrets())
	if err != nil {
		t.Fatal(err)
	}
	f2, _ := Render(d, secrets())
	if !bytes.Equal(f1.INI, f2.INI) || !bytes.Equal(f1.Userlist, f2.Userlist) {
		t.Fatal("같은 입력은 같은 바이트")
	}
	ini := string(f1.INI)
	for _, want := range []string{"* = host=b.example,a.example load_balance_hosts=round-robin port=5432", "auth_file = " + contract.FileUserlist, "server_round_robin = 1", "admin_users = admin", "stats_users = stats", "auth_type = md5"} {
		if !strings.Contains(ini, want) {
			t.Errorf("ini 에 %q 가 없다:\n%s", want, ini)
		}
	}
	if got := string(f1.Userlist); got != "\"admin\" \"apw\"\n\"app\" \"app\"\"pw\"\n\"stats\" \"spw\"\n" {
		t.Fatalf("userlist: 정렬 + manager 계정 + 같은 항목 중복 제거:\n%s", got)
	}
	s := secrets()
	s.Userlist = "\"admin\" \"other\"\n"
	if _, err := Render(d, s); err == nil {
		t.Fatal("같은 이름에 다른 password 는 실패")
	}
	s.Userlist = "admin apw"
	if _, err := Render(d, s); err == nil {
		t.Fatal("따옴표 없는 줄은 형식 오류")
	}
	s = secrets()
	s.Userlist = ""
	if f, err := Render(d, s); err != nil || !strings.Contains(string(f.Userlist), "\"admin\"") {
		t.Fatalf("user Secret 이 없어도 manager 계정은 렌더: %v %s", err, f.Userlist)
	}
}

func TestWriteAtomicAndMarker(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "pgbouncer.ini")
	if ch, err := WriteAtomic(p, []byte("a")); err != nil || !ch {
		t.Fatalf("첫 쓰기: %v %v", ch, err)
	}
	if ch, err := WriteAtomic(p, []byte("a")); err != nil || ch {
		t.Fatalf("같은 바이트는 쓰지 않는다: %v %v", ch, err)
	}
	st, _ := os.Stat(p)
	if st.Mode().Perm() != 0o644 {
		t.Fatalf("mode: %v", st.Mode())
	}
	if ch, _ := WriteAtomic(p, []byte("b")); !ch {
		t.Fatal("다른 바이트는 쓴다")
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("임시 파일이 남지 않는다: %v", entries)
	}
	mp := filepath.Join(dir, "marker.json")
	if m, err := ReadMarker(mp); err != nil || m != (Marker{}) {
		t.Fatalf("없는 marker 는 (0,0): %+v %v", m, err)
	}
	if err := WriteMarker(mp, Marker{ContractVersion: contract.Version, DesiredGeneration: 4}); err != nil {
		t.Fatal(err)
	}
	if m, _ := ReadMarker(mp); m.DesiredGeneration != 4 || m.ContractVersion != contract.Version {
		t.Fatalf("marker 왕복: %+v", m)
	}
	_ = os.WriteFile(mp, []byte("{"), 0o644)
	if m, err := ReadMarker(mp); err == nil || m != (Marker{}) {
		t.Fatalf("깨진 marker 는 (0,0) + error: %+v %v", m, err)
	}
}

// ─── 적용 ────────────────────────────────────────────────────────────────────

type rig struct {
	a     *Applier
	d     *fakeDialer
	acks  *fakeAcks
	paths Paths
	disp  *Display
	state *State
}

func newRig(t *testing.T, prior *contract.Ack, marker Marker) *rig {
	t.Helper()
	dir := t.TempDir()
	p := Paths{INI: filepath.Join(dir, "pgbouncer.ini"), Userlist: filepath.Join(dir, "userlist.txt"), Marker: filepath.Join(dir, "marker.json")}
	if marker != (Marker{}) {
		_ = WriteMarker(p.Marker, marker)
	}
	d := &fakeDialer{fail: map[string]error{}, rows: map[string][]map[string]string{}}
	acks := &fakeAcks{}
	if prior != nil {
		acks.ack, acks.has = *prior, true
	}
	state := &State{}
	disp := &Display{B: &link{dial: d}, C: &link{dial: d}, Store: acks, State: state, Clock: func() time.Time { return t0 }, Log: nopLog{}}
	a, err := NewApplier(context.Background(), p, func() (Secrets, error) { return secrets(), nil }, d, acks, func() time.Time { return t0 }, nopLog{}, state, disp)
	if err != nil {
		t.Fatal(err)
	}
	a.B = disp.B
	a.dialTimeout = 100 * time.Millisecond
	return &rig{a: a, d: d, acks: acks, paths: p, disp: disp, state: state}
}

func (r *rig) apply(t *testing.T, d contract.Desired) Outcome {
	t.Helper()
	return r.a.Apply(context.Background(), encode(t, d))
}

func TestApplyReloadWritesFilesReloadsAndAcksThenSkipsSameTuple(t *testing.T) {
	r := newRig(t, nil, Marker{})
	if out := r.apply(t, desired(1, contract.ApplyReload, "h1")); out != OutcomeAcked {
		t.Fatalf("reload: %s", out)
	}
	if got := r.d.commands(); strings.Join(got, ",") != "c1:RELOAD" {
		t.Fatalf("RELOAD 하나(B 연결): %v", got)
	}
	if r.acks.ack.AppliedGeneration != 1 || r.acks.ack.ContractVersion != contract.Version || r.acks.ack.SelfResumed {
		t.Fatalf("Ack: %+v", r.acks.ack)
	}
	if b, _ := os.ReadFile(r.paths.INI); !strings.Contains(string(b), "host=h1") {
		t.Fatal("파일이 쓰였다")
	}
	r.d.reset()
	if out := r.apply(t, desired(1, contract.ApplyReload, "h1")); out != OutcomeSkipped || len(r.d.commands()) != 0 || r.acks.puts != 1 {
		t.Fatalf("같은 tuple 재수신은 생략: %s %v", out, r.d.commands())
	}
	// 같은 파일이라도 새 세대는 RELOAD 한다(skipReloadAfterGeneration=0).
	r.d.reset()
	if out := r.apply(t, desired(2, contract.ApplyReload, "h1")); out != OutcomeAcked || strings.Join(r.d.commands(), ",") != "c1:RELOAD" {
		t.Fatalf("새 세대는 파일이 같아도 RELOAD: %s %v", out, r.d.commands())
	}
	// skipReloadAfterGeneration: 이 Pod 가 2 를 적용했고 파일이 같으면 RELOAD 생략.
	r.d.reset()
	d := desired(3, contract.ApplyReload, "h1")
	d.SkipReloadAfterGeneration = 2
	if out := r.apply(t, d); out != OutcomeAcked || len(r.d.commands()) != 0 || r.acks.ack.AppliedGeneration != 3 {
		t.Fatalf("조건을 만족하면 RELOAD 생략, Ack 는 한다: %s %v %+v", out, r.d.commands(), r.acks.ack)
	}
	// 파일이 바뀌면 생략하지 않는다.
	r.d.reset()
	d = desired(4, contract.ApplyReload, "h2")
	d.SkipReloadAfterGeneration = 3
	if out := r.apply(t, d); out != OutcomeAcked || strings.Join(r.d.commands(), ",") != "c1:RELOAD" {
		t.Fatalf("파일이 다르면 RELOAD: %s %v", out, r.d.commands())
	}
}

func TestApplyBootSkipsReloadWhenMarkerMatchesAndFilesUnchanged(t *testing.T) {
	d := desired(5, contract.ApplyReload, "h1")
	r := newRig(t, nil, Marker{ContractVersion: contract.Version, DesiredGeneration: 5})
	files, _ := Render(d, secrets())
	_, _ = writeFiles(r.paths, files) // init 이 만든 파일
	if out := r.apply(t, d); out != OutcomeAcked || len(r.d.commands()) != 0 {
		t.Fatalf("init 이 같은 세대를 렌더했으면 기동 RELOAD 생략: %s %v", out, r.d.commands())
	}
	// marker 가 다른 세대면 생략하지 않는다.
	r2 := newRig(t, nil, Marker{ContractVersion: contract.Version, DesiredGeneration: 4})
	_, _ = writeFiles(r2.paths, files)
	if out := r2.apply(t, d); out != OutcomeAcked || strings.Join(r2.d.commands(), ",") != "c1:RELOAD" {
		t.Fatalf("marker 세대가 다르면 RELOAD: %s %v", out, r2.d.commands())
	}
}

func TestApplyPauseModesUseFreshAConnectionAndRecordBestEffortFailures(t *testing.T) {
	r := newRig(t, nil, Marker{})
	if out := r.apply(t, desired(1, contract.ApplyPauseReloadResume, "h1")); out != OutcomeAcked {
		t.Fatalf("pauseReloadResume: %s", out)
	}
	got := r.d.commands()
	if strings.Join(got, ",") != "c1:PAUSE,c2:RELOAD" {
		t.Fatalf("PAUSE 는 새 A 연결, RELOAD 는 B: %v", got)
	}
	r.d.mu.Lock()
	closed := r.d.closed
	r.d.mu.Unlock()
	if closed != 1 {
		t.Fatalf("A 연결은 버린다(closed=%d)", closed)
	}
	r.disp.mu.Lock()
	since := r.disp.pausedSince
	r.disp.mu.Unlock()
	if since != t0 {
		t.Fatalf("PAUSE 발행 시각부터 selfResumeAfter 를 잰다: %v", since)
	}

	// PAUSE 응답이 늦어도(붙든 요청) 기다리지 않고 진행한다.
	r.d.pauseHangs = true
	r.d.reset()
	start := time.Now()
	if out := r.apply(t, desired(2, contract.ApplyPauseReloadKillResume, "h2")); out != OutcomeAcked {
		t.Fatalf("응답 없는 PAUSE 도 부가: %s", out)
	}
	if time.Since(start) > pauseWindow*5 {
		t.Fatal("PAUSE 응답을 기다리지 않는다")
	}
	r.d.pauseHangs = false

	// PAUSE dial 실패는 부가 실패: state 에 남고 Ack 는 된다.
	r.d.dialErr = errors.New("refused")
	r.d.reset()
	r.a.B.drop()
	// B 도 못 열면 RELOAD 실패 → 필수 실패. 그러니 B 는 살려 두기 위해 dial 오류를 PAUSE 뒤에 지운다: 여기서는 dial 자체가 막히므로 필수 실패를 기대한다.
	if out := r.apply(t, desired(3, contract.ApplyPauseReloadResume, "h3")); out != OutcomeFailed {
		t.Fatalf("B 연결도 못 열면 RELOAD 실패: %s", out)
	}
	r.d.dialErr = nil
	if r.acks.ack.AppliedGeneration != 2 {
		t.Fatalf("필수 실패면 기존 Ack 유지: %+v", r.acks.ack)
	}
	r.state.mu.Lock()
	be, ae := r.state.v.BestEffortFailures, r.state.v.ApplyErrors
	r.state.mu.Unlock()
	if !strings.Contains(strings.Join(be, "|"), "PAUSE") || len(ae) == 0 || !strings.Contains(ae[len(ae)-1], "RELOAD") {
		t.Fatalf("state 에 부가·필수 실패가 남는다: %v %v", be, ae)
	}
}

func TestApplyReloadFailureAfterPauseSendsCleanupResumeAndKeepsAck(t *testing.T) {
	r := newRig(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 7}, Marker{})
	r.d.fail["RELOAD"] = errors.New("reload failed")
	if out := r.apply(t, desired(8, contract.ApplyPauseReloadResume, "h1")); out != OutcomeFailed {
		t.Fatalf("RELOAD 실패는 필수 실패: %s", out)
	}
	got := strings.Join(r.d.commands(), ",")
	if got != "c1:PAUSE,c2:RELOAD,c3:RESUME" {
		t.Fatalf("PAUSE 가능성이 있으면 정리 RESUME(B 는 실패 뒤 다시 연다): %s", got)
	}
	if r.acks.ack.AppliedGeneration != 7 || r.acks.puts != 0 {
		t.Fatalf("Ack 는 그대로: %+v", r.acks.ack)
	}
}

func TestApplyKillSweepTargetsOnlyActiveClientsOnOldServers(t *testing.T) {
	r := newRig(t, nil, Marker{})
	r.d.rows["SHOW SERVERS"] = []map[string]string{{"ptr": "0xold", "close_needed": "1", "addr": "10.0.0.1"}, {"ptr": "0xnew", "close_needed": "0", "addr": "10.0.0.2"}}
	r.d.rows["SHOW CLIENTS"] = []map[string]string{
		{"id": "11", "state": "active", "link": "0xold", "database": "app"},
		{"id": "12", "state": "waiting", "link": "0xold", "database": "app"},
		{"id": "13", "state": "active", "link": "0xnew", "database": "app"},
		{"id": "14", "state": "active", "link": "", "database": "pgbouncer"},
		{"id": "15", "state": "active", "link": "0xold", "database": "app"},
	}
	r.d.fail["KILL_CLIENT 11"] = errors.New("gone")
	if out := r.apply(t, desired(1, contract.ApplyReloadKill, "h1")); out != OutcomeAcked {
		t.Fatalf("reloadKill: %s", out)
	}
	got := strings.Join(r.d.commands(), ",")
	if !strings.Contains(got, "RELOAD") || !strings.Contains(got, "KILL_CLIENT 11") || !strings.Contains(got, "KILL_CLIENT 15") || strings.Contains(got, "KILL_CLIENT 12") || strings.Contains(got, "KILL_CLIENT 13") || strings.Contains(got, "KILL_CLIENT 14") {
		t.Fatalf("옛 server 의 active client 만, 한 실패는 다음 대상을 막지 않는다: %s", got)
	}
	// close_needed 가 없으면 SHOW CLIENTS 도 부르지 않는다.
	r.d.rows["SHOW SERVERS"] = []map[string]string{{"ptr": "0xnew", "close_needed": "0"}}
	r.d.reset()
	_ = r.apply(t, desired(2, contract.ApplyReloadKill, "h1"))
	if strings.Contains(strings.Join(r.d.commands(), ","), "SHOW CLIENTS") {
		t.Fatal("끊을 server 가 없으면 client 를 보지 않는다")
	}
}

func TestApplyResumeDependsOnWhetherThisPodAcked(t *testing.T) {
	// 새로 부팅한 Pod: RESUME 없이 Ack.
	r := newRig(t, nil, Marker{})
	if out := r.apply(t, desired(9, contract.ApplyResume, "h1")); out != OutcomeAcked || len(r.d.commands()) != 0 || r.acks.ack.AppliedGeneration != 9 {
		t.Fatalf("새 Pod 의 resume 세대는 RESUME 없이 Ack: %s %v", out, r.d.commands())
	}
	if _, err := os.Stat(r.paths.INI); err == nil {
		t.Fatal("resume 은 파일을 바꾸지 않는다")
	}
	// 실행 중이던 Pod: RESUME 필수.
	r2 := newRig(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 8, SelfResumed: true}, Marker{})
	r2.disp.pauseIssued(t0.Add(-time.Minute))
	if out := r2.apply(t, desired(9, contract.ApplyResume, "h1")); out != OutcomeAcked || strings.Join(r2.d.commands(), ",") != "c1:RESUME" {
		t.Fatalf("실행 중 Pod 의 resume: %s %v", out, r2.d.commands())
	}
	if r2.acks.ack.SelfResumed {
		t.Fatal("새 세대 Ack 는 selfResumed 를 지운다")
	}
	r2.disp.mu.Lock()
	since := r2.disp.pausedSince
	r2.disp.mu.Unlock()
	if !since.IsZero() {
		t.Fatal("RESUME 뒤에는 자가 해제 측정을 지운다")
	}
	r3 := newRig(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 8}, Marker{})
	r3.d.fail["RESUME"] = errors.New("nope")
	if out := r3.apply(t, desired(9, contract.ApplyResume, "h1")); out != OutcomeFailed || r3.acks.ack.AppliedGeneration != 8 {
		t.Fatalf("RESUME 실패는 필수 실패: %s %+v", out, r3.acks.ack)
	}
}

func TestApplyBrokenDesiredKeepsExistingAck(t *testing.T) {
	r := newRig(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 2}, Marker{})
	if out := r.a.Apply(context.Background(), []byte("{broken")); out != OutcomeBroken || r.acks.puts != 0 || len(r.d.commands()) != 0 {
		t.Fatalf("해석 실패: %s", out)
	}
	if out := r.a.Apply(context.Background(), nil); out != OutcomeNoTarget {
		t.Fatalf("게시물 없음: %s", out)
	}
	r.acks.err = errors.New("patch denied")
	if out := r.apply(t, desired(3, contract.ApplyReload, "h1")); out != OutcomeFailed {
		t.Fatalf("Ack 쓰기 실패는 새 tuple 미보고: %s", out)
	}
}

// ─── C 연결 ───────────────────────────────────────────────────────────────────

func TestDisplayWatchdogSelfResumesAfterDeadline(t *testing.T) {
	d := &fakeDialer{fail: map[string]error{}, rows: map[string][]map[string]string{
		"SHOW STATE":   {{"key": "active", "value": "yes"}, {"key": "paused", "value": "yes"}},
		"SHOW TOTALS":  {{"name": "total_xact_count", "value": "10"}, {"name": "avg_xact_count", "value": "1"}},
		"SHOW SERVERS": {{"addr": "10.0.0.1"}, {"addr": "10.0.0.1"}, {"addr": "10.0.0.2"}},
	}}
	now := t0
	var published []string
	store := &recStore{on: func(state, stats string) { published = append(published, state+"|"+stats) }}
	selfResumed := false
	disp := &Display{C: &link{dial: d}, B: &link{dial: d}, Store: store, State: &State{}, Clock: func() time.Time { return now }, Log: nopLog{}, SelfResumeAfter: time.Minute,
		OnSelfResume: func(context.Context) error { selfResumed = true; return nil }}
	ctx := context.Background()
	// 재시작 직후 발견: 발견 시각부터 잰다. 아직 넘지 않았다.
	disp.observe(ctx, now)
	disp.watchdog(ctx, now)
	disp.publish(ctx, now)
	if selfResumed || strings.Contains(strings.Join(d.commands(), ","), "RESUME") {
		t.Fatal("selfResumeAfter 전에는 RESUME 하지 않는다")
	}
	if len(published) != 1 || !strings.Contains(published[0], `"paused":true`) || !strings.Contains(published[0], `"total_xact_count":"10"`) || strings.Contains(published[0], "avg_") || !strings.Contains(published[0], `"10.0.0.1":2`) {
		t.Fatalf("state·stats 표시: %v", published)
	}
	now = t0.Add(61 * time.Second)
	disp.observe(ctx, now)
	disp.watchdog(ctx, now)
	if !selfResumed || !strings.Contains(strings.Join(d.commands(), ","), "RESUME") {
		t.Fatalf("넘기면 B 로 RESUME 하고 selfResumed 를 남긴다: %v", d.commands())
	}
	// 풀린 뒤에는 측정이 없다.
	d.rows["SHOW STATE"] = []map[string]string{{"key": "paused", "value": "no"}}
	disp.observe(ctx, now)
	disp.mu.Lock()
	since, paused := disp.pausedSince, disp.paused
	disp.mu.Unlock()
	if paused || !since.IsZero() {
		t.Fatal("paused=no 면 측정을 지운다")
	}
}

type recStore struct{ on func(state, stats string) }

func (r *recStore) StoreDisplay(_ context.Context, state, stats string) error {
	r.on(state, stats)
	return nil
}

// ─── init · env ───────────────────────────────────────────────────────────────

type fakeKube struct {
	data map[string]string
	ann  map[string]string
}

func (k *fakeKube) WatchConfigMap(ctx context.Context, _, _ string, on func(map[string]string)) error {
	on(k.data)
	<-ctx.Done()
	return nil
}
func (k *fakeKube) GetPodAnnotations(context.Context, string, string) (map[string]string, error) {
	return k.ann, nil
}
func (k *fakeKube) PatchPodAnnotations(_ context.Context, _, _ string, ann map[string]string) error {
	if k.ann == nil {
		k.ann = map[string]string{}
	}
	for a, v := range ann {
		k.ann[a] = v
	}
	return nil
}

func TestRunInitRendersPublishedDesiredOrLeavesZeroMarker(t *testing.T) {
	dir := t.TempDir()
	mdir, udir := filepath.Join(dir, "m"), filepath.Join(dir, "u")
	_ = os.MkdirAll(mdir, 0o755)
	for k, v := range map[string]string{contract.SecretKeyAdminUsername: "admin", contract.SecretKeyAdminPassword: "apw", contract.SecretKeyStatsUsername: "stats", contract.SecretKeyStatsPassword: "spw"} {
		_ = os.WriteFile(filepath.Join(mdir, k), []byte(v+"\n"), 0o600)
	}
	p := Paths{INI: filepath.Join(dir, "pgbouncer.ini"), Userlist: filepath.Join(dir, "userlist.txt"), Marker: filepath.Join(dir, "marker.json"), ManagerSecretDir: mdir, UserSecretDir: udir}
	env := Env{Namespace: "db", PodName: "p", Role: "reader", ConfigMap: "abc-reader", SelfResumeAfter: time.Minute}

	if err := RunInit(context.Background(), env, &fakeKube{}, p, nopLog{}); err != nil {
		t.Fatal(err)
	}
	if m, _ := ReadMarker(p.Marker); m != (Marker{}) {
		t.Fatalf("게시물 없음 → (0,0): %+v", m)
	}
	if _, err := os.Stat(p.INI); err == nil {
		t.Fatal("게시물 없음 → 파일 없음(기본 설정)")
	}
	d := desired(6, contract.ApplyPauseReloadResume, "h1")
	k := &fakeKube{data: map[string]string{contract.CurrentKey: string(encode(t, d))}}
	if err := RunInit(context.Background(), env, k, p, nopLog{}); err != nil {
		t.Fatal(err)
	}
	if m, _ := ReadMarker(p.Marker); m.DesiredGeneration != 6 {
		t.Fatalf("marker 는 렌더 세대: %+v", m)
	}
	ini, _ := os.ReadFile(p.INI)
	ul, _ := os.ReadFile(p.Userlist)
	if !strings.Contains(string(ini), "host=h1") || !strings.Contains(string(ul), "\"admin\" \"apw\"") {
		t.Fatalf("파일: %s %s", ini, ul)
	}
	// user Secret 없음은 정상. 깨진 게시물은 (0,0).
	k.data[contract.CurrentKey] = "nope"
	if err := RunInit(context.Background(), env, k, p, nopLog{}); err != nil {
		t.Fatal(err)
	}
	if m, _ := ReadMarker(p.Marker); m != (Marker{}) {
		t.Fatalf("깨진 게시물 → (0,0): %+v", m)
	}
}

func TestReadEnvRequiresPodContract(t *testing.T) {
	full := map[string]string{contract.EnvNamespace: "db", contract.EnvPodName: "p", contract.EnvRole: "writer", contract.EnvConfigMap: "abc-writer", contract.EnvLogFormat: "json", contract.EnvSelfResumeAfter: "1m0s"}
	e, err := ReadEnv(func(k string) string { return full[k] })
	if err != nil || e.SelfResumeAfter != time.Minute || e.Role != "writer" {
		t.Fatalf("%+v %v", e, err)
	}
	for _, drop := range []string{contract.EnvNamespace, contract.EnvRole, contract.EnvSelfResumeAfter} {
		m := map[string]string{}
		for k, v := range full {
			m[k] = v
		}
		delete(m, drop)
		if _, err := ReadEnv(func(k string) string { return m[k] }); err == nil {
			t.Errorf("%s 가 없으면 기동 오류", drop)
		}
	}
	full[contract.EnvRole] = "primary"
	if _, err := ReadEnv(func(k string) string { return full[k] }); err == nil {
		t.Error("역할 값은 닫혀 있다")
	}
}
