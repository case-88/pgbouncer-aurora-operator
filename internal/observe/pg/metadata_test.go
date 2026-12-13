package pg

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

type metaSink struct {
	mu    sync.Mutex
	begun []time.Time
	puts  []observation.Metadata
}

func (s *metaSink) Begin(at time.Time) { s.mu.Lock(); s.begun = append(s.begun, at); s.mu.Unlock() }
func (s *metaSink) Put(m observation.Metadata) {
	s.mu.Lock()
	s.puts = append(s.puts, m)
	s.mu.Unlock()
}

// metaConn 은 SQL 접두어로 지원 확인과 상태 쿼리에 따로 답한다.
func metaConn(supported bool, status string, fail error) *fakeConn {
	return &fakeConn{query: func(_ context.Context, sql string) (Rows, error) {
		if strings.HasPrefix(sql, "SELECT to_regproc") {
			return &fakeRows{rows: [][]any{{supported}}}, nil
		}
		if fail != nil {
			return nil, fail
		}
		if status == "" {
			return &fakeRows{}, nil
		}
		return &fakeRows{rows: [][]any{{"green.cluster", int32(5432), status}}}, nil
	}}
}

func runMetaRound(t *testing.T, src, tgt *fakeConn) observation.Metadata {
	t.Helper()
	spec := observation.MetadataSpec{Function: "rds_tools.show_topology", Every: time.Second,
		Source: observation.Endpoint{Host: "blue"}}
	if tgt != nil {
		spec.Target = &observation.Endpoint{Host: "green"}
	}
	d := &fakeDialer{dial: func(_ context.Context, tg DialTarget) (Conn, error) {
		if tg.Host == "green" {
			return tgt, nil
		}
		return src, nil
	}}
	sink := &metaSink{}
	w := NewMetadataWorker(spec, "postgres", "require", observation.Credentials{}, testDeps(clocktest.New(t0), d), sink)
	w.round(context.Background())
	if len(sink.puts) != 1 || len(sink.begun) != 1 {
		t.Fatalf("begin=%d puts=%d", len(sink.begun), len(sink.puts))
	}
	return sink.puts[0]
}

func TestMetadataRound(t *testing.T) {
	m := runMetaRound(t, metaConn(true, "AVAILABLE", nil), metaConn(true, "SWITCHOVER_IN_PROGRESS", nil))
	t.Logf("checked=%v from=%s status=%s support=%s/%s", m.Checked, m.From, m.Status, m.Support[observation.LaneSource], m.Support[observation.LaneTarget])
	if !m.Checked || m.From != observation.LaneTarget || m.Status != observation.SwitchInProgress || !m.Present || m.TargetPort != 5432 {
		t.Fatalf("both supported: %+v", m)
	}

	m = runMetaRound(t, metaConn(true, "AVAILABLE", nil), metaConn(true, "", errors.New("read-only")))
	t.Logf("fallback: checked=%v from=%s status=%s err=%q", m.Checked, m.From, m.Status, m.Err)
	if !m.Checked || m.From != observation.LaneSource || m.Err != "" {
		t.Fatalf("target failed: %+v", m)
	}

	m = runMetaRound(t, metaConn(false, "", nil), nil)
	t.Logf("unsupported: checked=%v err=%q support=%s/%s", m.Checked, m.Err, m.Support[observation.LaneSource], m.Support[observation.LaneTarget])
	if m.Checked || m.Err != "" || m.Support[observation.LaneSource] != observation.SupportNo || m.Support[observation.LaneTarget] != observation.SupportNotAttached {
		t.Fatalf("unsupported: %+v", m)
	}

	m = runMetaRound(t, metaConn(true, "", nil), nil)
	if !m.Checked || m.Present || m.From != observation.LaneSource {
		t.Fatalf("answered without a target row must be Checked=true Present=false: %+v", m)
	}

	m = runMetaRound(t, metaConn(true, "", errors.New("a")), metaConn(true, "", errors.New("b")))
	if m.Checked || m.Err == "" {
		t.Fatalf("both failed: %+v", m)
	}
}
