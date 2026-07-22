package observe

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

type fakeProbeRow struct {
	identity string
	err      error
}

func (r fakeProbeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*(dest[0].(*bool)) = false
	*(dest[1].(*string)) = "off"
	*(dest[2].(*string)) = r.identity
	*(dest[3].(*string)) = "192.0.2.1"
	*(dest[4].(*int32)) = 5432
	return nil
}

type fakeProbeConn struct {
	identity string
	queryErr error
	queries  int
	closed   bool
}

func (c *fakeProbeConn) QueryRow(context.Context, string, ...any) pgx.Row {
	c.queries++
	return fakeProbeRow{identity: c.identity, err: c.queryErr}
}

func (c *fakeProbeConn) Close(context.Context) error {
	c.closed = true
	return nil
}

type dialResult struct {
	conn *fakeProbeConn
	err  error
}

type scriptedDialer struct {
	t       *testing.T
	results []dialResult
	dials   int
}

func (d *scriptedDialer) dial(context.Context, string) (probeConn, error) {
	if d.dials >= len(d.results) {
		d.t.Fatalf("unexpected dial #%d", d.dials+1)
	}
	result := d.results[d.dials]
	d.dials++
	if result.err != nil {
		return nil, result.err
	}
	return result.conn, nil
}

func poolTestCR() *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"}}
}

func poolChecks(dialer *scriptedDialer, now *time.Time) HostChecks {
	return HostChecks{
		Pool: NewProbePool(),
		dial: dialer.dial,
		now:  func() time.Time { return *now },
	}
}

func poolProbe(m HostChecks, member, endpoint string) HostCheck {
	return m.checkOne(context.Background(), poolTestCR(), member, endpoint, 5432, "user", "pass", time.Second)
}

func TestMonitorPoolReusesConnection(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	for probe := range 3 {
		if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
			t.Fatalf("probe %d not reachable: %s", probe+1, check.Err)
		}
	}
	if dialer.dials != 1 || conn.queries != 3 || conn.closed {
		t.Fatalf("dials=%d queries=%d closed=%v, want one dial serving three probes", dialer.dials, conn.queries, conn.closed)
	}
}

func TestMonitorPoolReconnectsAfterReuseLimit(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)
	m.ReuseCount = 2

	for range 3 {
		if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
			t.Fatalf("probe not reachable: %s", check.Err)
		}
	}
	if dialer.dials != 2 || first.queries != 2 || !first.closed || second.queries != 1 {
		t.Fatalf("dials=%d first{queries=%d closed=%v} second{queries=%d}, want reconnect on third probe",
			dialer.dials, first.queries, first.closed, second.queries)
	}
}

func TestMonitorPoolReconnectsAfterLifetime(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)
	m.MaxLifetime = time.Minute

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("first probe not reachable: %s", check.Err)
	}
	now = now.Add(2 * time.Minute)
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("aged probe not reachable: %s", check.Err)
	}
	if dialer.dials != 2 || !first.closed {
		t.Fatalf("dials=%d firstClosed=%v, want lifetime expiry to reconnect", dialer.dials, first.closed)
	}
}

func TestMonitorPoolKeysWiresByEndpoint(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)

	// The same member probed through two coordinates (its IP and its DNS
	// name) uses two independent wires: neither probe closes the other, so
	// a dual-coordinate member never churns connections between rounds.
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("dns probe not reachable: %s", check.Err)
	}
	if check := poolProbe(m, "db-1", "10.0.0.9"); !check.Reachable {
		t.Fatalf("ip probe not reachable: %s", check.Err)
	}
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("second dns probe not reachable: %s", check.Err)
	}
	if dialer.dials != 2 || first.closed || second.closed || first.queries != 2 {
		t.Fatalf("dials=%d closed={%v,%v} dnsQueries=%d, want one live wire per endpoint",
			dialer.dials, first.closed, second.closed, first.queries)
	}
}

func TestMonitorPoolSharedEndpointAcrossLanes(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	// Source and target lanes probing the same label share nothing unless
	// the endpoint matches; the same endpoint reuses one wire regardless of
	// the label that asked.
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("source-lane probe not reachable: %s", check.Err)
	}
	if check := m.checkOne(context.Background(), poolTestCR(), "db-1", "db-1.example", 5432, "user", "pass", time.Second); !check.Reachable {
		t.Fatalf("target-lane probe not reachable: %s", check.Err)
	}
	if dialer.dials != 1 || conn.queries != 2 {
		t.Fatalf("dials=%d queries=%d, want the same endpoint to share one wire", dialer.dials, conn.queries)
	}
}

func TestMonitorPoolRetriesBrokenConnOnce(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("first probe not reachable: %s", check.Err)
	}
	first.queryErr = errors.New("connection reset")
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("broken-wire probe not recovered: %s", check.Err)
	}
	if dialer.dials != 2 || !first.closed || second.queries != 1 {
		t.Fatalf("dials=%d firstClosed=%v secondQueries=%d, want immediate redial and requery",
			dialer.dials, first.closed, second.queries)
	}
}

func TestMonitorPoolDialFailureIsMonitorFailure(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	third := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{
		{conn: first}, {err: errors.New("dial refused")}, {conn: third},
	}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("first probe not reachable: %s", check.Err)
	}
	first.queryErr = errors.New("connection reset")
	if check := poolProbe(m, "db-1", "db-1.example"); check.Reachable || !strings.Contains(check.Err, "dial refused") {
		t.Fatalf("failed redial must be one monitor failure, got %+v", check)
	}
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("next probe must dial fresh: %s", check.Err)
	}
	if dialer.dials != 3 {
		t.Fatalf("dials=%d, want fresh dial per recovery attempt", dialer.dials)
	}
}

func TestMonitorPoolFreshDialQueryFailureNoRetry(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1", queryErr: errors.New("boom")}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); check.Reachable || !strings.Contains(check.Err, "probe query") {
		t.Fatalf("fresh-conn query failure must be one monitor failure, got %+v", check)
	}
	if dialer.dials != 1 || !conn.closed {
		t.Fatalf("dials=%d closed=%v, want single attempt and a dropped wire", dialer.dials, conn.closed)
	}
}

func TestMonitorPoolIdentityMismatchDropsWire(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	stale := &fakeProbeConn{identity: "db-2"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: stale}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("first probe not reachable: %s", check.Err)
	}
	first.identity = "db-2"
	if check := poolProbe(m, "db-1", "db-1.example"); check.Reachable || !strings.Contains(check.Err, "identity") {
		t.Fatalf("persistent mismatch must fail the probe, got %+v", check)
	}
	if dialer.dials != 2 || !first.closed || !stale.closed {
		t.Fatalf("dials=%d closed={%v,%v}, want mismatching wires retried once then dropped",
			dialer.dials, first.closed, stale.closed)
	}
}

func TestMonitorPoolPruneClosesLeavers(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("probe not reachable: %s", check.Err)
	}
	m.Pool.prune(crKey(poolTestCR()), map[ProbeTarget]bool{{Endpoint: "db-2.example", Port: 5432}: true})
	if !conn.closed {
		t.Fatal("a wire outside the retained set must close")
	}
	if len(m.Pool.conns) != 0 {
		t.Fatalf("stale entries remain: %d", len(m.Pool.conns))
	}

	kept := &fakeProbeConn{identity: "db-1"}
	dialer.results = append(dialer.results, dialResult{conn: kept})
	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("redial not reachable: %s", check.Err)
	}
	m.Pool.prune(crKey(poolTestCR()), map[ProbeTarget]bool{{Endpoint: "db-1.example", Port: 5432}: true})
	if kept.closed {
		t.Fatal("a retained wire must survive the prune")
	}
}

func TestMonitorPoolForgetClosesEverything(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("probe not reachable: %s", check.Err)
	}
	m.Pool.metadataAt = map[string]time.Time{crKey(poolTestCR()): now}
	m.ForgetProbes("ns", "cr")
	if !conn.closed || len(m.Pool.conns) != 0 || len(m.Pool.metadataAt) != 0 {
		t.Fatalf("forget must close wires and drop pacing: closed=%v conns=%d pacing=%d",
			conn.closed, len(m.Pool.conns), len(m.Pool.metadataAt))
	}
}

func TestMonitorPoolIsolatesCRs(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)

	if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
		t.Fatalf("probe not reachable: %s", check.Err)
	}
	m.Pool.prune("other/cr", map[ProbeTarget]bool{})
	if conn.closed {
		t.Fatal("pruning another CR must not close this CR's wires")
	}
}

func TestMonitorNilPoolDialsEveryProbe(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := HostChecks{dial: dialer.dial, now: func() time.Time { return now }}

	for range 2 {
		if check := poolProbe(m, "db-1", "db-1.example"); !check.Reachable {
			t.Fatalf("probe not reachable: %s", check.Err)
		}
	}
	if dialer.dials != 2 || !first.closed || !second.closed {
		t.Fatalf("dials=%d closed={%v,%v}, want a fresh dial per probe without a pool",
			dialer.dials, first.closed, second.closed)
	}
}
