// §5.7 · internal/observe/pg · pgx 어댑터
//
// 실제 연결은 단일 *pgx.Conn 이다. pool 이 아니다. 연결 수명은 link 가 소유하므로 pool 이 수명을 숨기면 안 된다.
package pg

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strconv"

	"github.com/jackc/pgx/v5"
)

// PgxDialer 는 pgx 로 연결을 연다. TLS 루트 CA 는 pgx 가 읽는 PGSSLROOTCERT 환경 변수로 Manager Pod 에 준다(§5.15).
// ctx 의 deadline 이 connect 까지 덮는다(1차: --postgres-timeout 을 driver connect 에도 적용).
type PgxDialer struct{}

// Dial 은 DSN 을 만들어 연다. 비밀번호는 URL 로 escape 되며 어디에도 로그하지 않는다.
func (PgxDialer) Dial(ctx context.Context, t DialTarget) (Conn, error) {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(t.Username, t.Password),
		Host:   net.JoinHostPort(t.Host, strconv.Itoa(t.Port)),
		Path:   "/" + t.Database,
	}
	q := url.Values{}
	if t.SSLMode != "" {
		q.Set("sslmode", t.SSLMode)
	}
	// application_name 은 서버 로그에서 관측 연결을 구분하게 한다.
	q.Set("application_name", "pgbouncer-aurora-manager")
	u.RawQuery = q.Encode()
	cfg, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("pg: parse config for %s: %w", t.Host, err)
	}
	c, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return pgxConn{c}, nil
}

type pgxConn struct{ c *pgx.Conn }

func (p pgxConn) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	rows, err := p.c.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (p pgxConn) IsClosed() bool { return p.c.IsClosed() }

// Close 는 서버에 Terminate 를 보내지 못해도 소켓을 닫는다. 종료 경계에서 기다리지 않도록 이미 끝난 ctx 를 쓴다.
func (p pgxConn) Close() error {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return p.c.Close(ctx)
}
