package agent

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// fakeAdminServer 는 unix socket 위의 최소 PgBouncer Admin console 이다. 인증 없이 받아들이고 질의에 답하지 않는다.
// 받아들인 연결 수를 센다 — 두 번째 연결은 pgconn 의 CancelRequest 다.
func fakeAdminServer(t *testing.T, dir string, port int) *atomic.Int32 {
	t.Helper()
	l, err := net.Listen("unix", filepath.Join(dir, ".s.PGSQL."+strconv.Itoa(port)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	var accepted atomic.Int32
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func(c net.Conn) {
				defer c.Close()
				be := pgproto3.NewBackend(c, c)
				msg, err := be.ReceiveStartupMessage()
				if err != nil {
					return
				}
				if _, ok := msg.(*pgproto3.StartupMessage); !ok {
					return // CancelRequest 등. 세기만 한다
				}
				be.Send(&pgproto3.AuthenticationOk{})
				be.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 2}})
				be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				if err := be.Flush(); err != nil {
					return
				}
				for {
					if _, err := be.Receive(); err != nil {
						return // PAUSE 에 영원히 답하지 않는다
					}
				}
			}(c)
		}
	}()
	return &accepted
}

// 버린 PAUSE 가 pgconn 의 자동 CancelRequest 로 pause 를 풀지 않는다.
func TestAbandonedPauseSendsNoCancel(t *testing.T) {
	dir, err := filepathShort(t)
	if err != nil {
		t.Fatal(err)
	}
	accepted := fakeAdminServer(t, dir, 6432)
	d := SocketDialer{Dir: dir, Port: 6432, Timeout: time.Second,
		Secrets: func() (Secrets, error) { return Secrets{AdminUser: "admin", AdminPassword: "pw"}, nil }}
	a, err := d.Dial(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := a.Exec(ctx, "PAUSE"); err == nil {
		t.Fatal("an unanswered PAUSE must time out")
	}
	a.Close()
	time.Sleep(300 * time.Millisecond) // asyncClose 가 cancel 을 시도할 시간
	if n := accepted.Load(); n != 1 {
		t.Fatalf("connections accepted = %d, want 1 (a second one is a CancelRequest that releases the pause)", n)
	}
}

// filepathShort 는 unix socket 경로 길이 제한(macOS 104바이트) 안의 임시 디렉터리다.
func filepathShort(t *testing.T) (string, error) {
	dir, err := mkdirTempShort()
	if err != nil {
		return "", err
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir, nil
}

func mkdirTempShort() (string, error) { return os.MkdirTemp("/tmp", "pa") }

// link 의 명령마다 마감이 걸린다. 멈춘 PgBouncer 앞에서 적용 loop 와 자가 해제 감시가 영원히 서지 않는다.
func TestLinkCommandDeadline(t *testing.T) {
	left := time.Duration(-1)
	d := &fakeDialer{rec: &recorder{}, exec: func(ctx context.Context, _ int, _ string) error {
		if dl, ok := ctx.Deadline(); ok {
			left = time.Until(dl)
		}
		return nil
	}}
	if err := newLink(d, time.Second).exec(context.Background(), "RELOAD"); err != nil {
		t.Fatal(err)
	}
	if left <= 0 || left > 10*time.Second {
		t.Fatalf("remaining deadline %v, want a deadline of at most 10s", left)
	}
}

// 오래 쉬던 연결이 끊겼으면(FATAL·닫힌 연결) 버리고, 멱등 명령은 새 연결로 한 번 곧바로 다시 보낸다.
func TestLinkReconnectsAfterLostConnection(t *testing.T) {
	ctx := context.Background()
	for name, lost := range map[string]error{
		"FATAL":             &pgconn.PgError{Severity: "FATAL", Message: "terminating connection"},
		"closed connection": errors.New("conn closed"),
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{}
			d := &fakeDialer{rec: rec, exec: func(_ context.Context, conn int, sql string) error {
				if conn == 1 && sql == "RELOAD" {
					return lost
				}
				return nil
			}}
			l := newLink(d, time.Second)
			if err := l.exec(ctx, "RESUME"); err != nil { // 연결 1 을 연다
				t.Fatal(err)
			}
			if err := l.exec(ctx, "RELOAD"); err != nil {
				t.Fatalf("an idempotent command on a lost connection must be resent once: %v", err)
			}
			if err := l.exec(ctx, "RESUME"); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(rec.all(), ","); got != "RESUME@1,RELOAD@1,RELOAD@2,RESUME@2" {
				t.Fatalf("commands = %s", got)
			}
		})
	}
	t.Run("command error keeps the connection and is not resent", func(t *testing.T) {
		rec := &recorder{}
		d := &fakeDialer{rec: rec, exec: func(_ context.Context, _ int, sql string) error {
			if sql == "RELOAD" {
				return &pgconn.PgError{Severity: "ERROR", Message: "config file has errors"}
			}
			return nil
		}}
		l := newLink(d, time.Second)
		l.exec(ctx, "RESUME")
		if err := l.exec(ctx, "RELOAD"); err == nil {
			t.Fatal("RELOAD error swallowed")
		}
		l.exec(ctx, "RESUME")
		if got := strings.Join(rec.all(), ","); got != "RESUME@1,RELOAD@1,RESUME@1" {
			t.Fatalf("commands = %s", got)
		}
	})
	t.Run("a fresh connection's failure is not resent", func(t *testing.T) {
		rec := &recorder{}
		d := &fakeDialer{rec: rec, exec: func(context.Context, int, string) error { return errors.New("conn closed") }}
		if err := newLink(d, time.Second).exec(ctx, "RELOAD"); err == nil {
			t.Fatal("error swallowed")
		}
		if got := strings.Join(rec.all(), ","); got != "RELOAD@1" {
			t.Fatalf("commands = %s", got)
		}
	})
	t.Run("KILL_CLIENT is not resent", func(t *testing.T) {
		rec := &recorder{}
		d := &fakeDialer{rec: rec,
			rows: func(sql string) []map[string]string {
				switch sql {
				case "SHOW SERVERS":
					return []map[string]string{{"ptr": "s1", "close_needed": "1"}}
				case "SHOW CLIENTS":
					return []map[string]string{{"id": "7", "state": "active", "link": "s1", "database": "app"}}
				}
				return nil
			},
			exec: func(_ context.Context, _ int, sql string) error {
				if strings.HasPrefix(sql, "KILL_CLIENT") {
					return errors.New("conn closed")
				}
				return nil
			}}
		if err := sweep(ctx, newLink(d, time.Second)); err == nil {
			t.Fatal("KILL_CLIENT error swallowed")
		}
		if n := strings.Count(strings.Join(rec.all(), ","), "KILL_CLIENT"); n != 1 {
			t.Fatalf("KILL_CLIENT sent %d times", n)
		}
	})
}

// 옛 자격으로 다시 붙은 Dial 은, 그 사이 RELOAD 가 끝나 Reloaded 가 적어 둔 새 자격을 옛 자격으로 되돌리지 않는다.
// Dial 안에서 connect 와 기억 사이에 끼어들 자리가 없으므로 기억 규칙을 직접 본다.
func TestFallbackDialDoesNotOverwriteReloadedCredential(t *testing.T) {
	old := adminCred{user: "pgba_admin", password: "old-pw"}
	loaded := adminCred{user: "pgba_admin", password: "new-pw"}
	d := &SocketDialer{}
	d.rememberIf(adminCred{}, old)
	if d.accepted != old {
		t.Fatal("a credential found on disk and accepted must be remembered when none is known yet")
	}
	d.remember(loaded) // RELOAD 가 끝나 Reloaded 가 디스크의 새 자격을 적었다
	d.rememberIf(adminCred{}, old)
	if d.accepted != loaded {
		t.Fatal("a fallback dial put back a credential PgBouncer no longer accepts")
	}
}
