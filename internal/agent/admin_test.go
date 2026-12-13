package agent

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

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
