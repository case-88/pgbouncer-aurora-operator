package pg

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// silentServer 는 인증까지만 답하고 질의에는 답하지 않는 PostgreSQL 이다. 받은 연결과 CancelRequest 를 센다.
type silentServer struct {
	ln      net.Listener
	mu      sync.Mutex
	conns   int
	cancels int
}

func newSilentServer(t *testing.T) *silentServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &silentServer{ln: ln}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns++
			s.mu.Unlock()
			go s.serve(c)
		}
	}()
	return s
}

func (s *silentServer) serve(c net.Conn) {
	defer c.Close()
	b := pgproto3.NewBackend(c, c)
	msg, err := b.ReceiveStartupMessage()
	if err != nil {
		return
	}
	switch msg.(type) {
	case *pgproto3.SSLRequest: // TLS 를 거절한다. sslmode=prefer 면 pgx 가 평문으로 새로 dial 한다
		_, _ = c.Write([]byte{'N'})
		return
	case *pgproto3.CancelRequest:
		s.mu.Lock()
		s.cancels++
		s.mu.Unlock()
		return
	}
	b.Send(&pgproto3.AuthenticationOk{})
	b.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"})
	b.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	b.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	b.Send(&pgproto3.BackendKeyData{ProcessID: 7, SecretKey: []byte{1, 2, 3, 4}})
	b.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := b.Flush(); err != nil {
		return
	}
	for { // 질의를 읽기만 하고 답하지 않는다
		if _, err := b.Receive(); err != nil {
			return
		}
	}
}

func (s *silentServer) counts() (conns, cancels int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns, s.cancels
}

// 마감을 넘긴 질의 뒤에도 PgxDialer 의 연결은 CancelRequest 용 연결을 새로 열지 않는다.
// 연결을 세우는 동안의 dial 은 막지 않는다 — prefer 는 TLS 거절 뒤 평문으로 두 번째 dial 을 한다.
func TestPgxDeadlineOpensNoCancelConnection(t *testing.T) {
	for _, tc := range []struct {
		sslMode string
		dials   int // 연결을 세우는 동안의 dial 수
	}{{"disable", 1}, {"prefer", 2}} {
		t.Run(tc.sslMode, func(t *testing.T) {
			s := newSilentServer(t)
			port := s.ln.Addr().(*net.TCPAddr).Port
			c, err := PgxDialer{}.Dial(context.Background(), DialTarget{Host: "127.0.0.1", Port: port, Database: "postgres",
				SSLMode: tc.sslMode, Username: "u", Password: "p"})
			if err != nil {
				t.Fatal(err)
			}
			deadlineQuery(t, c)
			conns, cancels := s.counts()
			t.Logf("connections=%d cancelRequests=%d", conns, cancels)
			if conns != tc.dials || cancels != 0 {
				t.Fatalf("deadline opened extra connections: connections=%d cancelRequests=%d", conns, cancels)
			}
		})
	}
}

// deadlineQuery 는 답이 오지 않는 질의를 마감으로 끊고, pgconn 이 끊긴 연결의 정리를 끝낼 때까지 기다린다.
func deadlineQuery(t *testing.T, c Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if rs, err := c.Query(ctx, ProbeSQL); err == nil {
		rs.Close()
		if rs.Err() == nil {
			t.Fatal("a query the server never answers must fail at the deadline")
		}
	}
	select {
	case <-c.(pgxConn).c.PgConn().CleanupDone():
	case <-time.After(5 * time.Second):
		t.Fatal("connection cleanup did not finish")
	}
}
