package pg

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strconv"
	"sync/atomic"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// PgxDialer 는 DialTarget 으로 단일 *pgx.Conn 을 연다. pool 이 아니다 — 연결 수명은 link 가 소유한다.
// TLS 루트 CA 는 pgx 가 읽는 PGSSLROOTCERT 환경 변수로 받는다.
type PgxDialer struct{}

func (PgxDialer) Dial(ctx context.Context, t DialTarget) (Conn, error) {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(t.Username, t.Password),
		Host:   net.JoinHostPort(t.Host, strconv.Itoa(t.Port)),
		Path:   "/" + t.Database,
	}
	q := url.Values{}
	q.Set("sslmode", t.SSLMode)
	q.Set("application_name", "pgbouncer-aurora-manager")
	u.RawQuery = q.Encode()
	cfg, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, err
	}
	var established atomic.Bool
	cfg.DialFunc = noDialAfter(&established, cfg.DialFunc)
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	established.Store(true)
	return pgxConn{c}, nil
}

// errCancelDial 은 연결이 선 뒤의 dial 을 거절한 오류다.
var errCancelDial = errors.New("observation connection never opens a cancel request connection")

// noDialAfter 는 established 가 선 뒤의 dial 을 거절한다. 연결이 선 뒤 pgconn 이 dial 하는 것은 마감·취소로 끊긴
// 질의의 CancelRequest 뿐이다(asyncClose). 관측 질의는 짧은 읽기 전용이라 서버 쪽 취소를 포기해도 되고, 연결은
// 어차피 닫힌다. 거절하지 않으면 끊긴 질의마다 TLS 연결이 하나 더 열리고 그 goroutine 이 최대 15초 남는다.
// 연결을 세우는 동안의 dial(sslmode 의 TLS 대체 시도 등)은 막지 않는다.
func noDialAfter(established *atomic.Bool, dial pgconn.DialFunc) pgconn.DialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		if established.Load() {
			return nil, errCancelDial
		}
		return dial(ctx, network, addr)
	}
}

type pgxConn struct{ c *pgx.Conn }

func (p pgxConn) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return p.c.Query(ctx, sql, args...)
}

func (p pgxConn) IsClosed() bool { return p.c.IsClosed() }

// Close 는 이미 취소한 context 를 넘긴다. 서버에 종료 메시지를 못 보내도 소켓은 닫고, 종료 경계에서 기다리지 않는다.
func (p pgxConn) Close() error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return p.c.Close(ctx)
}
