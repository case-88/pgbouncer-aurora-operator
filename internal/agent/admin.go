package agent

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Admin 은 PgBouncer Admin console 연결 하나다. simple query protocol 만 쓴다.
type Admin interface {
	Exec(ctx context.Context, sql string) error
	Query(ctx context.Context, sql string) ([]map[string]string, error)
	Close()
}

// Dialer 는 Admin 연결을 여는 방법이다. 운영에서는 SocketDialer, 테스트에서는 가짜가 들어간다.
type Dialer interface {
	Dial(ctx context.Context) (Admin, error)
}

// SocketDialer 는 PgBouncer Admin console 에 unix socket 으로 manager Secret 의 admin 계정을 들고 붙는다(D-47).
// 자격은 Dial 마다 Secrets() 로 다시 읽는다 — rotation 뒤에 여는 연결이 새 password 를 쓰게 하기 위해서다.
// 다만 PgBouncer 는 Agent 가 새 userlist.txt 를 쓰고 RELOAD 하기 전까지 옛 자격만 받는다. 그 RELOAD 를 보낼 연결을
// 열 수 있도록, 서버가 새 자격을 거절하면 마지막으로 통한 자격으로 한 번 더 연다. 이 프로세스에서 아직 통한 자격이
// 없으면 디스크의 userlist.txt 에서 같은 사용자의 password 를 찾는다 — 쓴 뒤 RELOAD 전이 아니면 PgBouncer 가 마지막으로
// 읽은 파일이다. 그렇게 통한 자격도 기억한다 — Refresh 가 디스크를 새 password 로 바꾼 뒤 RELOAD 를 보낼 연결은
// 그 기억으로만 열린다(디스크에는 더 이상 옛 password 가 없다).
// 기억은 바뀔 때마다 userlist.txt 옆의 admin-accepted 파일에도 남긴다. 디스크를 바꾼 뒤 RELOAD 전에 Agent 가 재시작하면
// 옛 자격은 Secret 에도 디스크 userlist 에도 없고, admin 사용자 이름이 바뀌었으면 디스크 userlist 에서 찾을 이름도 모른다.
// 다시 뜬 프로세스는 그 파일의 자격을 디스크 userlist 보다 먼저 써 본다.
type SocketDialer struct {
	Dir      string // Marker.SocketDir
	Port     int    // Marker.ListenPort
	Secrets  func() (Secrets, error)
	Userlist string        // Paths.Userlist. 통한 자격을 아직 모를 때 옛 password 를 찾는 곳. admin-accepted 도 이 디렉터리에 둔다
	Timeout  time.Duration // Options.DialTimeout
	Log      Logger        // admin-accepted 를 쓰지 못한 이유를 남긴다. nil 이면 남기지 않는다

	mu       sync.Mutex
	accepted adminCred // PgBouncer 가 마지막으로 받아 준 자격. zero 면 아직 모른다
}

// acceptedFile 은 마지막으로 통한 admin 자격을 남기는 파일의 이름이다. userlist.txt 와 같은 디렉터리에 두고 Agent 만 읽고 쓴다.
// 내용은 userlist 한 줄과 같은 형식("이름" "password")이다.
const acceptedFile, acceptedFileMode = "admin-accepted", 0o600

// adminCred 는 Admin console 에 붙는 계정 하나다. 로그·오류에 싣지 않는다.
type adminCred struct{ user, password string }

// Dial 은 CancelRequest 가 나갈 길을 막은 연결을 연다. PgBouncer Admin console 에서 cancel 은 pause 해제다.
// pgconn 은 읽기 오류나 ctx 마감으로 끊긴 질의를 asyncClose 로 닫으면서 스스로 CancelRequest 를 보내고(v5.10.0
// pgconn.go:787), 그 cancel 연결을 config.DialFunc 로 연다(pgconn.go:1104). context watcher 를 바꾸는 것으로는
// 막지 못하므로 DialFunc 가 이 연결의 첫 dial 하나만 허용한다.
func (d *SocketDialer) Dial(ctx context.Context) (Admin, error) {
	s, err := d.Secrets()
	if err != nil {
		return nil, fmt.Errorf("admin dial: read manager secret: %w", err)
	}
	cur := adminCred{user: s.AdminUser, password: s.AdminPassword}
	a, err := d.connect(ctx, cur)
	if err == nil {
		d.remember(cur)
		return a, nil
	}
	if !isPgError(err) {
		return nil, err // 서버가 자격을 본 것이 아니다. 다른 자격으로 다시 열 이유가 없다
	}
	d.mu.Lock()
	mem := d.accepted
	d.mu.Unlock()
	prev := mem
	if prev == (adminCred{}) {
		// 이 프로세스에서 통한 자격이 아직 없다. 앞선 프로세스가 남긴 자격을 먼저 보고, 없거나 방금 거절된 자격과 같으면
		// 디스크 userlist 에서 같은 사용자의 password 를 찾는다.
		prev = d.savedCred()
		if prev == (adminCred{}) || prev == cur {
			prev = diskCred(d.Userlist, cur.user)
		}
	}
	if prev == (adminCred{}) || prev == cur {
		return nil, err
	}
	a, perr := d.connect(ctx, prev)
	if perr != nil && isPgError(perr) {
		// 기억하거나 남겨 둔 자격도 거절됐다. 그 뒤에 PgBouncer 가 다시 떠 디스크 userlist 를 읽었을 수 있다.
		if disk := diskCred(d.Userlist, cur.user); disk != (adminCred{}) && disk != cur && disk != prev {
			prev = disk
			a, perr = d.connect(ctx, prev)
		}
	}
	if perr == nil {
		d.rememberIf(mem, prev)
		return a, nil
	}
	return nil, err
}

// remember 는 PgBouncer 가 받아 준 자격을 기억한다.
func (d *SocketDialer) remember(c adminCred) {
	d.mu.Lock()
	d.accepted = c
	d.saveAcceptedLocked()
	d.mu.Unlock()
}

// rememberIf 는 기억이 was 그대로일 때만 c 를 기억한다. 옛 자격으로 다시 붙은 Dial 이 쓰고, was 는 그 Dial 이 시작할 때
// 읽은 기억이다(없었으면 zero). 기억이 그 사이 바뀌었으면 이 연결을 여는 동안 다른 goroutine 의 RELOAD 가 끝나
// Reloaded 가 새 자격을 적은 것이다. 덮어쓰면 PgBouncer 가 더는 받지 않는 자격으로 기억이 되돌아간다.
func (d *SocketDialer) rememberIf(was, c adminCred) {
	d.mu.Lock()
	if d.accepted == was {
		d.accepted = c
		d.saveAcceptedLocked()
	}
	d.mu.Unlock()
}

// saveAcceptedLocked 는 기억한 자격을 admin-accepted 파일에 남긴다. d.mu 를 쥔 채 부른다 — 기억과 파일이 같은 순서로 바뀐다.
// 내용이 그대로면 쓰지 않는다(writeAtomic). 쓰지 못해도 Dial 은 그대로 성공한다 — 이 파일은 재시작 뒤의 복구 수단일 뿐이다.
func (d *SocketDialer) saveAcceptedLocked() {
	if d.Userlist == "" {
		return
	}
	line := quoteUserlist(d.accepted.user) + " " + quoteUserlist(d.accepted.password) + "\n"
	if _, err := writeAtomic(d.acceptedPath(), []byte(line), acceptedFileMode); err != nil && d.Log != nil {
		d.Log.Error("save the accepted admin credential", err)
	}
}

// savedCred 는 admin-accepted 파일의 자격이다. 파일이 없거나 읽지 못하거나 형식이 아니면 zero 값이다.
func (d *SocketDialer) savedCred() adminCred {
	if d.Userlist == "" {
		return adminCred{}
	}
	b, err := os.ReadFile(d.acceptedPath())
	if err != nil {
		return adminCred{}
	}
	name, password, ok := parseUserlistLine(strings.TrimSuffix(string(b), "\n"))
	if !ok {
		return adminCred{}
	}
	return adminCred{user: name, password: password}
}

func (d *SocketDialer) acceptedPath() string {
	return filepath.Join(filepath.Dir(d.Userlist), acceptedFile)
}

// reloadObserver 는 RELOAD 성공을 알아야 하는 Dialer 다. PgBouncer 가 받는 admin 자격은 RELOAD 로 바뀐다.
type reloadObserver interface{ Reloaded() }

// Reloaded 는 RELOAD 가 성공한 뒤 부른다. PgBouncer 는 방금 디스크 userlist.txt 를 읽었으므로 그 파일의 admin 자격이
// 이제 통하는 자격이다. 장수 연결이 옛 자격으로 살아 있으면 Dial 이 일어나지 않아 기억이 rotation 전 password 에
// 머문다. 그러면 다음 rotation 에서 연결이 끊겼을 때 Secret 의 새 자격도 기억한 자격도 거절된다.
func (d *SocketDialer) Reloaded() {
	s, err := d.Secrets()
	if err != nil {
		return
	}
	if c := diskCred(d.Userlist, s.AdminUser); c != (adminCred{}) {
		d.remember(c)
	}
}

// connect 는 자격 하나로 연결을 연다.
func (d *SocketDialer) connect(ctx context.Context, cred adminCred) (Admin, error) {
	dsn := strings.Join([]string{
		"host=" + dsnQuote(d.Dir),
		"port=" + strconv.Itoa(d.Port),
		"user=" + dsnQuote(cred.user),
		"password=" + dsnQuote(cred.password),
		"dbname=pgbouncer",
		"sslmode=disable",
		"connect_timeout=" + strconv.Itoa(int(max(d.Timeout/time.Second, 1))),
	}, " ")
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		// password 가 들어 있는 문자열이므로 원문 오류를 감싸지 않는다.
		return nil, errors.New("admin dial: invalid connection settings")
	}
	cfg.DialFunc = firstDialOnly(cfg.DialFunc)
	c, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("admin dial: %w", err)
	}
	return pgAdmin{c: c}, nil
}

// diskCred 는 디스크 userlist.txt 에서 user 의 password 를 찾는다. 없거나 읽지 못하면 zero 값이다.
func diskCred(path, user string) adminCred {
	if path == "" || user == "" {
		return adminCred{}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return adminCred{}
	}
	for _, line := range strings.Split(string(b), "\n") {
		if name, password, ok := parseUserlistLine(strings.TrimSuffix(line, "\r")); ok && name == user {
			return adminCred{user: name, password: password}
		}
	}
	return adminCred{}
}

// errCancelDial 은 cancel 용 두 번째 dial 을 거절한 오류다.
var errCancelDial = errors.New("admin connection never opens a cancel request connection")

// firstDialOnly 는 처음 한 번만 dial 하고 그 뒤로는 거절한다. 첫 dial 은 이 연결 자체이고,
// 그 뒤의 dial 은 pgconn 이 CancelRequest 를 보내려는 것뿐이다.
func firstDialOnly(dial pgconn.DialFunc) pgconn.DialFunc {
	var used atomic.Bool
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if used.Swap(true) {
			return nil, errCancelDial
		}
		return dial(ctx, network, addr)
	}
}

// dsnQuote 는 keyword/value 연결 문자열의 값 하나를 작은따옴표로 감싼다.
func dsnQuote(v string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(v) + "'"
}

type pgAdmin struct{ c *pgconn.PgConn }

func (a pgAdmin) Exec(ctx context.Context, sql string) error {
	_, err := a.c.Exec(ctx, sql).ReadAll()
	return err
}

// Query 는 모든 결과의 행을 열 이름 → 텍스트 값 map 으로 돌려준다. Admin console 은 text 형식만 쓴다.
func (a pgAdmin) Query(ctx context.Context, sql string) ([]map[string]string, error) {
	results, err := a.c.Exec(ctx, sql).ReadAll()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for _, r := range results {
		for _, row := range r.Rows {
			m := make(map[string]string, len(r.FieldDescriptions))
			for i, fd := range r.FieldDescriptions {
				if i < len(row) && row[i] != nil {
					m[fd.Name] = string(row[i])
				}
			}
			out = append(out, m)
		}
	}
	return out, nil
}

// Close 는 Terminate 를 보내고 소켓을 닫는다. 오래 걸리지 않게 1초만 준다.
func (a pgAdmin) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = a.c.Close(ctx)
}

// commandTimeout 은 link 명령 하나(do 는 한 덩어리)의 마감이다. PAUSE 를 뺀 Admin 명령은 보통 곧바로 돌아온다.
// 마감이 없으면 멈춘 PgBouncer 앞에서 적용 loop 와 자가 해제 감시가 B 잠금을 사이에 두고 함께 선다.
const commandTimeout = 10 * time.Second

// link 는 B·C 의 장수 연결이다. 명령 하나가 끝날 때까지 다른 goroutine 을 들이지 않는다.
type link struct {
	dial    Dialer
	timeout time.Duration // 연결 성립에만 건다

	mu   sync.Mutex
	conn Admin
}

func newLink(d Dialer, dialTimeout time.Duration) *link { return &link{dial: d, timeout: dialTimeout} }

// exec 는 멱등 명령(RELOAD·RESUME)이다. 오래 쉬던 연결이 끊겨 있었으면 새 연결로 한 번 더 보낸다.
func (l *link) exec(ctx context.Context, sql string) error {
	return l.run(ctx, true, func(ctx context.Context, c Admin) error { return c.Exec(ctx, sql) })
}

// execOnce 는 다시 보내면 뜻이 달라지는 명령(KILL_CLIENT)이다. 실패해도 다시 보내지 않는다.
func (l *link) execOnce(ctx context.Context, sql string) error {
	return l.run(ctx, false, func(ctx context.Context, c Admin) error { return c.Exec(ctx, sql) })
}

// query 는 SHOW 명령이다. 멱등이므로 exec 와 같이 한 번 더 보낼 수 있다.
func (l *link) query(ctx context.Context, sql string) ([]map[string]string, error) {
	var rows []map[string]string
	err := l.run(ctx, true, func(ctx context.Context, c Admin) error {
		var err error
		rows, err = c.Query(ctx, sql)
		return err
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// do 는 잠금을 쥔 채 여러 명령을 한 덩어리로 보낸다(정확한 "이미 해제됨" 뒤 fresh SHOW STATE 같은 경우).
// 덩어리 전체가 멱등이어야 한다. fn 은 받은 ctx(마감이 걸린 것)로 명령을 보낸다.
func (l *link) do(ctx context.Context, fn func(context.Context, Admin) error) error {
	return l.run(ctx, true, fn)
}

// run 은 잠금을 쥔 채 fn 을 commandTimeout 안에 한 번 실행한다. 이미 있던 연결이 끊겨 실패했고(PgBouncer 재시작,
// 서버가 FATAL 로 끝낸 세션) 명령이 멱등이면 새 연결로 곧바로 한 번 더 한다. 방금 연 연결의 실패와 마감 초과는
// 다시 해도 같으므로 하지 않는다.
func (l *link) run(ctx context.Context, idempotent bool, fn func(context.Context, Admin) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	reused := l.conn != nil
	err := l.attemptLocked(ctx, fn)
	if err != nil && idempotent && reused && connLost(err) && !timedOut(err) && ctx.Err() == nil {
		err = l.attemptLocked(ctx, fn)
	}
	return err
}

func (l *link) attemptLocked(ctx context.Context, fn func(context.Context, Admin) error) error {
	c, err := l.ensureLocked(ctx)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := fn(cctx, c); err != nil {
		if connLost(err) {
			l.dropLocked()
		}
		return err
	}
	return nil
}

func (l *link) ensureLocked(ctx context.Context) (Admin, error) {
	if l.conn != nil {
		return l.conn, nil
	}
	dctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	c, err := l.dial.Dial(dctx)
	if err != nil {
		return nil, err
	}
	l.conn = c
	return c, nil
}

func (l *link) dropLocked() {
	if l.conn != nil {
		l.conn.Close()
		l.conn = nil
	}
}

// close 는 Run 이 끝날 때 부른다.
func (l *link) close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropLocked()
}

func isPgError(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe)
}

// connLost 는 그 연결을 더 쓸 수 없는 실패다 — 전송 오류·닫힌 연결·마감 초과, 그리고 FATAL. 서버는 FATAL 을 보낸 뒤
// 연결을 닫는다(pgconn 도 FATAL 을 받으면 소켓을 닫는다). 명령 오류(ERROR)는 연결이 멀쩡하다.
func connLost(err error) bool {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return strings.EqualFold(pe.Severity, "FATAL") || strings.EqualFold(pe.Severity, "PANIC")
	}
	return true
}

// timedOut 은 명령이 마감을 넘긴 실패다. 멈춘 PgBouncer 앞에서 다시 보내면 마감만 두 배가 된다.
func timedOut(err error) bool {
	return pgconn.Timeout(err) || errors.Is(err, context.DeadlineExceeded)
}

// pauseWindow 는 즉시 나는 오류를 잡는 짧은 창이다. 응답을 기다리려는 값이 아니다(이 구현의 로컬 상수).
const pauseWindow = 200 * time.Millisecond

// pauseFireAndForget 은 A 연결을 새로 열어 PAUSE 를 보내고 응답을 기다리지 않는다. 어떤 경로로도 A 를 남기지 않는다.
// A 를 닫는 것은 pause 해제가 아니다 — server 쪽 pause 는 그대로 남는다.
func pauseFireAndForget(ctx context.Context, d Dialer, dialTimeout time.Duration) error {
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	a, err := d.Dial(dctx)
	if err != nil {
		return &dialError{err: err}
	}

	pctx, pcancel := context.WithTimeout(ctx, pauseWindow)
	errCh := make(chan error, 1) // 아무도 받지 않아도 goroutine 이 멈춰 남지 않는다
	go func() { errCh <- a.Exec(pctx, "PAUSE") }()

	var out error
	returned := false
	select {
	case err := <-errCh:
		returned = true
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) && pctx.Err() == nil {
			out = fmt.Errorf("PAUSE: %w", err)
		}
	case <-pctx.Done():
	}
	pcancel() // pgconn 이 밑단 연결에 지난 deadline 을 걸어 Exec 이 곧 돌아온다
	if !returned {
		t := time.NewTimer(time.Second)
		select {
		case <-errCh:
		case <-t.C:
		}
		t.Stop()
	}
	a.Close()
	return out
}

// dialError 는 A 연결을 열지 못한 PAUSE 실패다. 이때 PAUSE 는 나가지 않았으므로 정리 RESUME 이 필요 없다.
type dialError struct{ err error }

func (e *dialError) Error() string { return "PAUSE: dial: " + e.err.Error() }
func (e *dialError) Unwrap() error { return e.err }
