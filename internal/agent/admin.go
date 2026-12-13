// §5.14 · internal/agent · PgBouncer Admin 연결 A·B·C
//
// A 는 PAUSE 전용(조작마다 새로 열고 응답을 기다리지 않은 채 context 취소 + TCP close), B 는 RELOAD·KILL_CLIENT·RESUME 의 장수 연결,
// C 는 SHOW STATE·SHOW TOTALS 의 장수 연결이다. Admin console 은 simple query protocol 만 쓴다(prepared statement 없음).
package agent

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Admin 은 Admin console 연결 하나다.
type Admin interface {
	Exec(ctx context.Context, sql string) error
	Query(ctx context.Context, sql string) ([]map[string]string, error)
	Close()
}

// Dialer 는 Admin 연결을 여는 방법이다. 테스트가 바꿔 끼운다.
type Dialer interface {
	Dial(ctx context.Context) (Admin, error)
}

// SocketDialer 는 unix socket 의 pgbouncer database 로 admin 계정으로 연결한다.
type SocketDialer struct {
	Dir      string // unix_socket_dir
	Port     int    // listen_port
	User     string
	Password string
	// Timeout 은 연결 성립 제한(Agent 시간)이다.
	Timeout time.Duration
}

func (d SocketDialer) Dial(ctx context.Context) (Admin, error) {
	if d.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.Timeout)
		defer cancel()
	}
	dsn := "host=" + d.Dir + " port=" + strconv.Itoa(d.Port) + " dbname=pgbouncer user=" + d.User + " password=" + url.QueryEscape(d.Password) + " sslmode=disable"
	c, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		return nil, err
	}
	return pgconnAdmin{c}, nil
}

type pgconnAdmin struct{ c *pgconn.PgConn }

func (a pgconnAdmin) Exec(ctx context.Context, sql string) error {
	_, err := a.c.Exec(ctx, sql).ReadAll()
	return err
}

func (a pgconnAdmin) Query(ctx context.Context, sql string) ([]map[string]string, error) {
	results, err := a.c.Exec(ctx, sql).ReadAll()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for _, r := range results {
		for _, row := range r.Rows {
			m := make(map[string]string, len(row))
			for i, v := range row {
				if i < len(r.FieldDescriptions) {
					m[string(r.FieldDescriptions[i].Name)] = string(v)
				}
			}
			out = append(out, m)
		}
	}
	return out, nil
}

func (a pgconnAdmin) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = a.c.Close(ctx)
}

// link 는 장수 연결(B·C)이다. 실패하면 버리고 다음 호출에서 다시 연다.
type link struct {
	dial Dialer
	mu   sync.Mutex
	conn Admin
}

func (l *link) ensure(ctx context.Context) (Admin, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil {
		return l.conn, nil
	}
	c, err := l.dial.Dial(ctx)
	if err != nil {
		return nil, err
	}
	l.conn = c
	return c, nil
}

func (l *link) drop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conn != nil {
		l.conn.Close()
		l.conn = nil
	}
}

// exec 은 연결을 확보해 한 명령을 보낸다. 오류면 연결을 버린다(다음 명령이 다시 연다).
func (l *link) exec(ctx context.Context, sql string) error {
	c, err := l.ensure(ctx)
	if err != nil {
		return err
	}
	if err := c.Exec(ctx, sql); err != nil {
		l.drop()
		return err
	}
	return nil
}

func (l *link) query(ctx context.Context, sql string) ([]map[string]string, error) {
	c, err := l.ensure(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := c.Query(ctx, sql)
	if err != nil {
		l.drop()
		return nil, err
	}
	return rows, nil
}

// pauseFireAndForget 은 A 연결이다: 새로 열어 PAUSE 를 보내고 응답을 기다리지 않는다. 응답 유무와 무관하게 context 취소와 close 로 버린다.
// 돌려주는 error 는 dial·write 실패뿐이다(부가 적용 실패로 state 에 남긴다). 성공 응답은 Ack 조건이 아니다.
func pauseFireAndForget(ctx context.Context, d Dialer, dialTimeout time.Duration) error {
	dctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	a, err := d.Dial(dctx)
	if err != nil {
		return fmt.Errorf("PAUSE: dial: %w", err)
	}
	// PAUSE 는 활성 요청이 끝날 때까지 응답하지 않을 수 있다. 짧은 창만 주고 취소한다.
	pctx, pcancel := context.WithTimeout(ctx, pauseWindow)
	errCh := make(chan error, 1)
	go func() { errCh <- a.Exec(pctx, "PAUSE") }()
	var out error
	returned := false
	select {
	case err := <-errCh:
		returned = true
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !isCanceled(err) {
			out = fmt.Errorf("PAUSE: %w", err)
		}
	case <-pctx.Done():
	}
	pcancel()
	// 취소가 연결을 닫아 Exec 이 곧 돌아온다. 돌아온 뒤 Close 해 연결을 남기지 않는다(연결은 동시 사용 불가).
	if !returned {
		select {
		case <-errCh:
		case <-time.After(time.Second):
		}
	}
	a.Close()
	return out
}

// pauseWindow 는 PAUSE 응답을 기다려 주는 창이다. 응답은 로그·진단용일 뿐이라 짧다.
const pauseWindow = 200 * time.Millisecond

func isCanceled(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return false
	}
	return errors.Is(err, context.Canceled) || pgconn.Timeout(err)
}
