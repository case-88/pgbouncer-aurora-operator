package agent

import (
	"context"
	"errors"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// fakeBouncer 는 unix socket 위의 작은 PgBouncer Admin console 이다. cleartext password 를 적재한 auth file 과 견주고,
// RELOAD 때 auth file 을 다시 읽는다(PgBouncer 가 auth_file 을 RELOAD 때만 다시 읽는 것과 같다). 받은 명령을 적는다.
type fakeBouncer struct {
	dir, authFile string
	port          int

	mu      sync.Mutex
	users   map[string]string // 적재된 auth file
	paused  bool
	version string
	cmds    []string
	conns   map[net.Conn]bool
}

func startBouncer(t *testing.T, authFile string) *fakeBouncer {
	t.Helper()
	dir, err := filepathShort(t)
	if err != nil {
		t.Fatal(err)
	}
	b := &fakeBouncer{dir: dir, authFile: authFile, port: 6432, version: "PgBouncer 1.25.2", conns: map[net.Conn]bool{}}
	b.mu.Lock()
	b.loadLocked()
	b.mu.Unlock()
	l, err := net.Listen("unix", filepath.Join(dir, ".s.PGSQL."+strconv.Itoa(b.port)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close(); b.dropAll() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			b.mu.Lock()
			b.conns[c] = true
			b.mu.Unlock()
			go b.serve(c)
		}
	}()
	return b
}

func (b *fakeBouncer) loadLocked() {
	b.users = map[string]string{}
	data, _ := os.ReadFile(b.authFile)
	for _, line := range strings.Split(string(data), "\n") {
		if name, pw, ok := parseUserlistLine(line); ok {
			b.users[name] = pw
		}
	}
}

func (b *fakeBouncer) serve(c net.Conn) {
	defer func() {
		b.mu.Lock()
		delete(b.conns, c)
		b.mu.Unlock()
		c.Close()
	}()
	be := pgproto3.NewBackend(c, c)
	msg, err := be.ReceiveStartupMessage()
	if err != nil {
		return
	}
	sm, ok := msg.(*pgproto3.StartupMessage)
	if !ok {
		return // CancelRequest
	}
	be.Send(&pgproto3.AuthenticationCleartextPassword{})
	if be.Flush() != nil || be.SetAuthType(pgproto3.AuthTypeCleartextPassword) != nil {
		return
	}
	m, err := be.Receive()
	if err != nil {
		return
	}
	pw, _ := m.(*pgproto3.PasswordMessage)
	b.mu.Lock()
	want, known := b.users[sm.Parameters["user"]]
	b.mu.Unlock()
	if pw == nil || !known || pw.Password != want {
		be.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28P01", Message: "password authentication failed"})
		be.Flush()
		return
	}
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 2}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if be.Flush() != nil {
		return
	}
	for {
		m, err := be.Receive()
		if err != nil {
			return
		}
		switch q := m.(type) {
		case *pgproto3.Query:
			b.answer(be, q.String)
		case *pgproto3.Terminate:
			return
		}
	}
}

func (b *fakeBouncer) answer(be *pgproto3.Backend, sql string) {
	b.mu.Lock()
	b.cmds = append(b.cmds, sql)
	var cols []string
	var rows [][]string
	tag, fail := sql, ""
	switch sql {
	case "SHOW STATE":
		paused := "no"
		if b.paused {
			paused = "yes"
		}
		cols, rows, tag = []string{"key", "value"}, [][]string{{"active", "yes"}, {"paused", paused}}, "SHOW"
	case "SHOW VERSION":
		cols, rows, tag = []string{"version"}, [][]string{{b.version}}, "SHOW"
	case "SHOW TOTALS", "SHOW SERVERS", "SHOW CLIENTS":
		cols, tag = []string{"name"}, "SHOW"
	case "PAUSE":
		b.paused = true
	case "RESUME":
		if !b.paused {
			fail = "pooler is not paused/suspended"
		}
		b.paused = false
	case "RELOAD":
		b.loadLocked()
	default:
		fail = "unknown command"
	}
	b.mu.Unlock()
	if fail != "" {
		be.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: "08P01", Message: fail})
	} else {
		if cols != nil {
			fds := make([]pgproto3.FieldDescription, len(cols))
			for i, c := range cols {
				fds[i] = pgproto3.FieldDescription{Name: []byte(c), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}
			}
			be.Send(&pgproto3.RowDescription{Fields: fds})
			for _, r := range rows {
				vals := make([][]byte, len(r))
				for i, v := range r {
					vals[i] = []byte(v)
				}
				be.Send(&pgproto3.DataRow{Values: vals})
			}
		}
		be.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
	}
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	be.Flush()
}

func (b *fakeBouncer) commands() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.cmds...)
}

func (b *fakeBouncer) isPaused() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.paused
}

func (b *fakeBouncer) setPaused(p bool) {
	b.mu.Lock()
	b.paused = p
	b.mu.Unlock()
}

// dropAll 은 붙어 있는 client 연결을 모두 끊는다(PgBouncer 재시작 등으로 장수 연결이 끊긴 것).
func (b *fakeBouncer) dropAll() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for c := range b.conns {
		c.Close()
	}
}

func (b *fakeBouncer) count(cmd string) int {
	n := 0
	for _, c := range b.commands() {
		if c == cmd {
			n++
		}
	}
	return n
}

// eventually 는 cond 가 참이 될 때까지 기다린다.
func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for: %s", within, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// runKube 는 Run 이 쓰는 Kube 다. Pod annotation 을 들고 있고, failLoads 가 참인 동안 읽기가 실패한다.
type runKube struct {
	mu        sync.Mutex
	ann       map[string]string
	data      map[string]string
	failLoads bool
	loads     int
}

func (k *runKube) WatchConfigMap(ctx context.Context, _ string, _ string, onData func(map[string]string)) error {
	k.mu.Lock()
	data := maps.Clone(k.data)
	k.mu.Unlock()
	onData(data)
	<-ctx.Done()
	return nil
}

func (k *runKube) GetPodAnnotations(context.Context, string, string) (map[string]string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.loads++
	if k.failLoads {
		return nil, errors.New("apiserver unavailable")
	}
	return maps.Clone(k.ann), nil
}

func (k *runKube) PatchPodAnnotations(_ context.Context, _ string, _ string, set map[string]string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.ann == nil {
		k.ann = map[string]string{}
	}
	maps.Copy(k.ann, set)
	return nil
}

func (k *runKube) annotation(key string) string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.ann[key]
}

func (k *runKube) setFailLoads(v bool) {
	k.mu.Lock()
	k.failLoads = v
	k.mu.Unlock()
}

// runPod 는 init 이 끝난 Pod 다. init 렌더(파일·marker)를 깔고 fake PgBouncer 가 그 userlist 로 떠 있다.
type runPod struct {
	paths   Paths
	bouncer *fakeBouncer
	kube    *runKube
	env     Env
	opt     Options
}

func newRunPod(t *testing.T, ack *contract.Ack, latest contract.Desired) *runPod {
	t.Helper()
	p := testPaths(t)
	b := startBouncer(t, p.Userlist)
	latest.Settings = map[string]string{"listen_port": strconv.Itoa(b.port), "unix_socket_dir": b.dir}
	if _, err := renderInit(latest, p); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.loadLocked() // PgBouncer 가 init 의 파일로 떴다
	b.mu.Unlock()
	k := &runKube{data: map[string]string{contract.CurrentKey: string(encode(t, latest))}}
	if ack != nil {
		raw, err := contract.EncodeAck(*ack)
		if err != nil {
			t.Fatal(err)
		}
		k.ann = map[string]string{contract.AnnotationAck: raw}
	}
	return &runPod{
		paths: p, bouncer: b, kube: k,
		env: Env{Namespace: "db", PodName: "p", Group: "writer", Role: "writer", ConfigMap: "example-writer", SelfResumeAfter: time.Minute},
		opt: Options{DialTimeout: time.Second, ReadEvery: 20 * time.Millisecond, PublishEvery: time.Minute},
	}
}

// start 는 Run 을 띄우고 멈추는 함수를 돌려준다. 멈추면 Run 의 반환값을 돌려준다.
func (r *runPod) start(t *testing.T) (stop func() error, done <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan error, 1)
	go func() { ch <- Run(ctx, r.env, r.kube, r.paths, r.opt, time.Now, nopLog{}) }()
	stopped := false
	stop = func() error {
		cancel()
		if stopped {
			return nil
		}
		stopped = true
		select {
		case err := <-ch:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after cancel")
			return nil
		}
	}
	t.Cleanup(func() { stop() })
	return stop, ch
}

// Ack 를 읽지 못하는 동안에도 자가 해제 감시가 돈다. 적용은 Ack 를 읽은 뒤에만 한다.
func TestRunWatchdogRunsBeforeAckIsReadable(t *testing.T) {
	t.Parallel()
	latest := desired(6, contract.ApplyReload)
	r := newRunPod(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 5}, latest)
	r.env.SelfResumeAfter = 100 * time.Millisecond
	r.kube.setFailLoads(true)
	r.bouncer.setPaused(true) // Agent 가 재시작하기 전에 건 pause 가 남아 있다
	_, done := r.start(t)

	eventually(t, 3*time.Second, "self RESUME while the ack annotation is unreadable", func() bool { return !r.bouncer.isPaused() })
	select {
	case err := <-done:
		t.Fatalf("Run must keep running while the ack annotation is unreadable: %v", err)
	default:
	}
	if n := r.bouncer.count("RELOAD"); n != 0 {
		t.Fatalf("applied before the ack was read: RELOAD x%d", n)
	}

	r.kube.setFailLoads(false)
	eventually(t, 5*time.Second, "apply after the ack is read", func() bool {
		a, err := contract.DecodeAck(r.kube.annotation(contract.AnnotationAck))
		return err == nil && a.AppliedGeneration == 6
	})
}

// Ack 를 읽기 전에 한 자가 해제는 Ack 를 읽은 뒤 그 세대의 selfResumed 로 남는다. 세대를 모른다고 버리지 않는다.
func TestRunRecordsSelfResumeFromBeforeAckIsReadable(t *testing.T) {
	t.Parallel()
	r := newRunPod(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 5}, desired(5, contract.ApplyPauseReloadResume))
	r.env.SelfResumeAfter = 100 * time.Millisecond
	r.kube.setFailLoads(true)
	r.bouncer.setPaused(true)
	r.start(t)

	eventually(t, 3*time.Second, "self RESUME while the ack annotation is unreadable", func() bool { return !r.bouncer.isPaused() })
	r.kube.setFailLoads(false)
	eventually(t, 5*time.Second, "selfResumed on the generation read afterwards", func() bool {
		a, err := contract.DecodeAck(r.kube.annotation(contract.AnnotationAck))
		return err == nil && a.AppliedGeneration == 5 && a.SelfResumed
	})
}

// 종료 신호를 받으면 재고 있던 pause 를 남기지 않는다.
func TestRunReleasesPauseOnExit(t *testing.T) {
	t.Parallel()
	r := newRunPod(t, &contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 1}, desired(2, contract.ApplyPauseReloadResume))
	stop, _ := r.start(t)
	eventually(t, 3*time.Second, "pause generation acked", func() bool {
		a, err := contract.DecodeAck(r.kube.annotation(contract.AnnotationAck))
		return err == nil && a.AppliedGeneration == 2
	})
	if !r.bouncer.isPaused() {
		t.Fatal("the pause generation did not pause")
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if r.bouncer.isPaused() {
		t.Fatalf("Run left PgBouncer paused on exit; commands %v", r.bouncer.commands())
	}
}

// writeKubeletSecret 은 kubelet 의 AtomicWriter 처럼 Secret volume 을 쓴다: 새 timestamp 디렉터리에 파일을 쓰고
// `..data` symlink 하나를 바꾼다. 처음이면 key 마다 `..data/<key>` 를 가리키는 symlink 도 만든다.
func writeKubeletSecret(t *testing.T, dir, version string, files map[string]string) {
	t.Helper()
	ts := filepath.Join(dir, "..ts-"+version)
	if err := os.MkdirAll(ts, 0o755); err != nil {
		t.Fatal(err)
	}
	for k, v := range files {
		if err := os.WriteFile(filepath.Join(ts, k), []byte(v), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	tmp := filepath.Join(dir, "..data_tmp")
	if err := os.Symlink("..ts-"+version, tmp); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, "..data")); err != nil {
		t.Fatal(err)
	}
	for k := range files {
		link := filepath.Join(dir, k)
		if _, err := os.Lstat(link); err == nil {
			continue
		}
		if err := os.Symlink(filepath.Join("..data", k), link); err != nil {
			t.Fatal(err)
		}
	}
}

// newRotationPod 는 manager Secret 을 kubelet volume 모양으로 둔 runPod 다. init 은 old-pw 로 렌더했고 PgBouncer 는
// 그 userlist 를 적재했으며 Ack 는 게시된 세대와 같다(Apply 는 skipped). rotate 는 Secret 의 admin password 를 바꾼다.
func newRotationPod(t *testing.T) (r *runPod, rotate func(version, pw string)) {
	t.Helper()
	latest := desired(3, contract.ApplyReload)
	p := testPaths(t)
	manager := filepath.Join(t.TempDir(), "manager")
	if err := os.MkdirAll(manager, 0o755); err != nil {
		t.Fatal(err)
	}
	rotate = func(version, pw string) {
		writeKubeletSecret(t, manager, version, map[string]string{
			contract.SecretKeyAdminUsername: "pgba_admin", contract.SecretKeyAdminPassword: pw,
			contract.SecretKeyStatsUsername: "pgba_stats", contract.SecretKeyStatsPassword: "stats-pw",
		})
	}
	rotate("1", "old-pw")
	p.ManagerSecretDir = manager

	b := startBouncer(t, p.Userlist)
	latest.Settings = map[string]string{"listen_port": strconv.Itoa(b.port), "unix_socket_dir": b.dir}
	if _, err := renderInit(latest, p); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	b.loadLocked()
	b.mu.Unlock()
	raw, _ := contract.EncodeAck(rotationAck)
	return &runPod{paths: p, bouncer: b,
		kube: &runKube{ann: map[string]string{contract.AnnotationAck: raw}, data: map[string]string{contract.CurrentKey: string(encode(t, latest))}},
		env:  Env{Namespace: "db", PodName: "p", Group: "writer", Role: "writer", ConfigMap: "example-writer", SelfResumeAfter: time.Minute},
		opt:  Options{DialTimeout: time.Second, ReadEvery: 20 * time.Millisecond, PublishEvery: time.Minute},
	}, rotate
}

var rotationAck = contract.Ack{ContractVersion: contract.Version, AppliedGeneration: 3}

// manager Secret 의 admin password 를 바꾸면 Agent 가 userlist 를 다시 렌더해 RELOAD 하고, 그 사이 끊긴 장수 연결도
// 다시 붙는다(PgBouncer 는 RELOAD 전까지 옛 password 만 받는다). 두 번째 rotation 도 같다 — RELOAD 뒤 통하는 자격을
// 기억하지 않으면, 장수 연결이 옛 자격으로 살아 있어 Dial 이 없는 동안 기억이 rotation 전 password 에 머물고, 다음
// rotation 에서 연결이 끊기면 Secret 의 자격도 기억한 자격도 거절된다.
func TestRunAppliesManagerPasswordRotation(t *testing.T) {
	t.Parallel()
	r, rotate := newRotationPod(t)
	b := r.bouncer
	r.start(t)
	eventually(t, 3*time.Second, "display connected", func() bool { return b.count("SHOW STATE") > 0 })

	for i, pw := range []string{"new-pw", "newer-pw"} {
		rotate(strconv.Itoa(i+2), pw)
		b.dropAll() // 장수 연결이 끊겼다. 다시 붙으려면 PgBouncer 가 아직 받는 옛 자격이 필요하다
		eventually(t, 6*time.Second, "RELOAD of the userlist rendered with "+pw, func() bool { return b.count("RELOAD") > i })
		d := &SocketDialer{Dir: b.dir, Port: b.port, Timeout: time.Second,
			Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: pw}, nil }}
		a, err := d.Dial(context.Background())
		if err != nil {
			t.Fatalf("PgBouncer does not accept the rotated password %s after the refresh: %v", pw, err)
		}
		a.Close()
	}
	if got := strings.Join(b.commands(), ","); strings.Contains(got, "PAUSE") {
		t.Fatalf("a secret refresh must not pause: %s", got)
	}
	if got, err := contract.DecodeAck(r.kube.annotation(contract.AnnotationAck)); err != nil || got != rotationAck {
		t.Fatalf("a refresh must not touch the ack: %+v %v", got, err)
	}
}

// Agent 가 멈춘 사이(container 재시작) manager password 가 바뀌었다. 다시 뜬 Agent 는 디스크 userlist 의 옛 password 로
// 붙는다. Refresh 가 그 userlist 를 새 password 로 바꾼 뒤에도 RELOAD 를 보낼 연결이 열려야 한다 — 그때 디스크에는 옛
// password 가 없으므로, 앞서 디스크에서 찾아 통한 옛 자격을 기억하고 있어야 한다.
func TestRunAppliesRotationThatHappenedWhileDown(t *testing.T) {
	t.Parallel()
	r, rotate := newRotationPod(t)
	rotate("2", "new-pw") // Agent 가 뜨기 전에 바뀌었다
	r.start(t)
	eventually(t, 3*time.Second, "display connected", func() bool { return r.bouncer.count("SHOW STATE") > 0 })

	rotate("3", "new-pw") // 내용은 같다. `..data` 교체로 Refresh 를 곧바로 깨운다(30초 주기를 기다리지 않게)
	eventually(t, 6*time.Second, "RELOAD of the re-rendered userlist", func() bool { return r.bouncer.count("RELOAD") > 0 })
	d := &SocketDialer{Dir: r.bouncer.dir, Port: r.bouncer.port, Timeout: time.Second,
		Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: "new-pw"}, nil }}
	a, err := d.Dial(context.Background())
	if err != nil {
		t.Fatalf("PgBouncer does not accept the rotated password after the refresh: %v", err)
	}
	a.Close()
}

// 이 프로세스에서 통한 자격을 아직 모를 때(Agent 재시작 직후)도, Secret 의 새 password 가 거절되면 디스크 userlist 의
// password(PgBouncer 가 마지막으로 읽은 파일)로 붙는다. 그렇게 통한 자격도 기억한다 — 디스크가 새 password 로 바뀐 뒤
// RELOAD 전에 여는 연결은 그 기억으로만 열린다.
func TestDialFallsBackToLoadedPassword(t *testing.T) {
	dir := t.TempDir()
	userlist := filepath.Join(dir, "userlist.txt")
	if err := os.WriteFile(userlist, []byte(`"pgba_admin" "old-pw"`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b := startBouncer(t, userlist)
	d := &SocketDialer{Dir: b.dir, Port: b.port, Userlist: userlist, Timeout: time.Second,
		Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: "new-pw"}, nil }}
	a, err := d.Dial(context.Background())
	if err != nil {
		t.Fatalf("dial with the loaded password: %v", err)
	}
	a.Close()

	if err := os.WriteFile(userlist, []byte(`"pgba_admin" "new-pw"`+"\n"), 0o644); err != nil { // 쓰고 RELOAD 전이다
		t.Fatal(err)
	}
	a, err = d.Dial(context.Background())
	if err != nil {
		t.Fatalf("dial after the disk userlist changed but before its RELOAD: %v", err)
	}
	a.Close()
}

// Agent 가 재시작하면 메모리의 "마지막으로 통한 자격" 이 사라진다. 디스크 userlist 가 이미 새 자격으로 바뀌었고 PgBouncer 는
// 아직 RELOAD 하지 않았으면 옛 자격은 Secret 에도 디스크 userlist 에도 없다. 앞선 프로세스가 admin-accepted 에 남긴
// 자격으로 붙는다. admin 사용자 이름까지 바뀌었어도 같다.
func TestDialAfterRestartUsesSavedCredential(t *testing.T) {
	for name, rotated := range map[string]Secrets{
		"password rotated":   {AdminUser: "pgba_admin", AdminPassword: "new-pw"},
		"admin user renamed": {AdminUser: "pgba_admin2", AdminPassword: "new-pw"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			userlist := filepath.Join(dir, "userlist.txt")
			if err := os.WriteFile(userlist, []byte(`"pgba_admin" "old-pw"`+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			b := startBouncer(t, userlist)
			secret := Secrets{AdminUser: "pgba_admin", AdminPassword: "old-pw"}
			// 프로세스마다 새 SocketDialer 다. 메모리의 기억은 이어지지 않는다.
			process := func() *SocketDialer {
				return &SocketDialer{Dir: b.dir, Port: b.port, Userlist: userlist, Timeout: time.Second,
					Secrets: func() (Secrets, error) { return secret, nil }}
			}
			a, err := process().Dial(context.Background())
			if err != nil {
				t.Fatalf("dial before the rotation: %v", err)
			}
			a.Close()
			st, err := os.Stat(filepath.Join(dir, "admin-accepted"))
			if err != nil || st.Mode().Perm() != 0o600 {
				t.Fatalf("the accepted credential was not saved as a 0600 file: %v %v", st, err)
			}

			// Secret 이 바뀌었고 Agent 가 디스크 userlist 를 바꾼 뒤 RELOAD 전에 죽었다. PgBouncer 는 옛 자격만 받는다.
			secret = rotated
			line := quoteUserlist(rotated.AdminUser) + " " + quoteUserlist(rotated.AdminPassword) + "\n"
			if err := os.WriteFile(userlist, []byte(line), 0o644); err != nil {
				t.Fatal(err)
			}
			a, err = process().Dial(context.Background())
			if err != nil {
				t.Fatalf("a restarted agent lost the admin console: %v", err)
			}
			a.Close()
		})
	}
}

// admin-accepted 의 자격까지 거절되면 디스크 userlist 의 자격을 써 본다. Agent 가 디스크를 p2 로 바꾸고 RELOAD 전에
// PgBouncer 가 다시 떠 p2 를 읽었고, 그 뒤 Secret 이 p3 으로 바뀐 채 Agent 가 재시작한 경우다.
func TestDialAfterRestartTriesDiskWhenSavedCredentialIsRejected(t *testing.T) {
	dir := t.TempDir()
	userlist := filepath.Join(dir, "userlist.txt")
	write := func(pw string) {
		t.Helper()
		if err := os.WriteFile(userlist, []byte(`"pgba_admin" "`+pw+`"`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dial := func(b *fakeBouncer, pw string) error {
		t.Helper()
		d := &SocketDialer{Dir: b.dir, Port: b.port, Userlist: userlist, Timeout: time.Second,
			Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: pw}, nil }}
		a, err := d.Dial(context.Background())
		if err == nil {
			a.Close()
		}
		return err
	}
	write("p1")
	if err := dial(startBouncer(t, userlist), "p1"); err != nil {
		t.Fatalf("dial before the rotations: %v", err)
	}
	write("p2")
	restarted := startBouncer(t, userlist) // 다시 뜬 PgBouncer 는 디스크의 p2 만 받는다. admin-accepted 는 p1 이다
	if err := dial(restarted, "p3"); err != nil {
		t.Fatalf("a restarted agent did not try the disk userlist after the saved credential was rejected: %v", err)
	}
	saved, err := os.ReadFile(filepath.Join(dir, "admin-accepted"))
	if err != nil || !strings.Contains(string(saved), `"p2"`) {
		t.Fatalf("the credential that worked was not saved: %q %v", saved, err)
	}
}

// 이 프로세스가 기억한 자격이 거절되고 디스크 userlist 의 자격이 통하면 기억을 그 자격으로 바꾼다. 다음 Dial 이
// 거절될 자격을 다시 시도하지 않게 한다.
func TestDialReplacesRejectedMemoryWithDiskCredential(t *testing.T) {
	dir := t.TempDir()
	userlist := filepath.Join(dir, "userlist.txt")
	if err := os.WriteFile(userlist, []byte(`"pgba_admin" "p2"`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	b := startBouncer(t, userlist)
	d := &SocketDialer{Dir: b.dir, Port: b.port, Userlist: userlist, Timeout: time.Second,
		Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: "p3"}, nil }}
	d.accepted = adminCred{user: "pgba_admin", password: "p1"}
	a, err := d.Dial(context.Background())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	a.Close()
	if want := (adminCred{user: "pgba_admin", password: "p2"}); d.accepted != want {
		t.Fatalf("remembered %+v, want the disk credential", d.accepted)
	}
}

// admin-accepted 를 쓰지 못해도 Dial 은 성공한다. 그 파일은 재시작 뒤의 복구 수단일 뿐이다.
func TestDialSucceedsWhenAcceptedCredentialCannotBeSaved(t *testing.T) {
	dir := t.TempDir()
	userlist := filepath.Join(dir, "userlist.txt")
	if err := os.WriteFile(userlist, []byte(`"pgba_admin" "old-pw"`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "admin-accepted"), 0o755); err != nil { // 그 자리가 디렉터리라 쓰기(rename)가 실패한다
		t.Fatal(err)
	}
	b := startBouncer(t, userlist)
	d := &SocketDialer{Dir: b.dir, Port: b.port, Userlist: userlist, Timeout: time.Second,
		Secrets: func() (Secrets, error) { return Secrets{AdminUser: "pgba_admin", AdminPassword: "old-pw"}, nil }}
	a, err := d.Dial(context.Background())
	if err != nil {
		t.Fatalf("dial failed because the accepted credential could not be saved: %v", err)
	}
	a.Close()
}
