package agent

import (
	"context"
	"errors"
	"fmt"
	"net"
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
type SocketDialer struct {
	Dir     string // Marker.SocketDir
	Port    int    // Marker.ListenPort
	Secrets func() (Secrets, error)
	Timeout time.Duration // Options.DialTimeout
}

// Dial 은 CancelRequest 가 나갈 길을 막은 연결을 연다. PgBouncer Admin console 에서 cancel 은 pause 해제다.
// pgconn 은 읽기 오류나 ctx 마감으로 끊긴 질의를 asyncClose 로 닫으면서 스스로 CancelRequest 를 보내고(v5.10.0
// pgconn.go:787), 그 cancel 연결을 config.DialFunc 로 연다(pgconn.go:1104). context watcher 를 바꾸는 것으로는
// 막지 못하므로 DialFunc 가 이 연결의 첫 dial 하나만 허용한다.
func (d SocketDialer) Dial(ctx context.Context) (Admin, error) {
	s, err := d.Secrets()
	if err != nil {
		return nil, fmt.Errorf("admin dial: read manager secret: %w", err)
	}
	dsn := strings.Join([]string{
		"host=" + dsnQuote(d.Dir),
		"port=" + strconv.Itoa(d.Port),
		"user=" + dsnQuote(s.AdminUser),
		"password=" + dsnQuote(s.AdminPassword),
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

// link 는 B·C 의 장수 연결이다. 명령 하나가 끝날 때까지 다른 goroutine 을 들이지 않는다.
type link struct {
	dial    Dialer
	timeout time.Duration // 연결 성립에만 건다

	mu   sync.Mutex
	conn Admin
}

func newLink(d Dialer, dialTimeout time.Duration) *link { return &link{dial: d, timeout: dialTimeout} }

func (l *link) exec(ctx context.Context, sql string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, err := l.ensureLocked(ctx)
	if err != nil {
		return err
	}
	if err := c.Exec(ctx, sql); err != nil {
		if !isPgError(err) {
			// 전송·timeout 오류면 연결 상태를 믿을 수 없다. 명령 오류는 연결이 멀쩡하다.
			l.dropLocked()
		}
		return err
	}
	return nil
}

func (l *link) query(ctx context.Context, sql string) ([]map[string]string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, err := l.ensureLocked(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := c.Query(ctx, sql)
	if err != nil {
		if !isPgError(err) {
			l.dropLocked()
		}
		return nil, err
	}
	return rows, nil
}

// do 는 잠금을 쥔 채 여러 명령을 한 덩어리로 보낸다(정확한 "이미 해제됨" 뒤 fresh SHOW STATE 같은 경우).
func (l *link) do(ctx context.Context, fn func(Admin) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	c, err := l.ensureLocked(ctx)
	if err != nil {
		return err
	}
	if err := fn(c); err != nil {
		if !isPgError(err) {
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
