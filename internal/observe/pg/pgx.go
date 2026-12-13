package pg

import (
	"context"
	"net"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"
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
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return pgxConn{c}, nil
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
