package observe

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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

func (c *fakeProbeConn) QueryRow(context.Context, string, ...any) rowScanner {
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
	return &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr", UID: "uid-cr"},
		Spec:       v1alpha1.PgBouncerAuroraSpec{Secrets: v1alpha1.SecretsSpec{Manager: "manager"}},
	}
}

func poolChecks(dialer *scriptedDialer, now *time.Time) HostChecks {
	scheme := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "manager"},
		Data: map[string][]byte{
			SecretKeyDiscoveryUsername: []byte("user"),
			SecretKeyDiscoveryPassword: []byte("pass"),
		},
	}).Build()
	pool := NewProbePool(0, 0)
	pool.dial = dialer.dial
	pool.now = func() time.Time { return *now }
	return HostChecks{
		Client: kube,
		Pool:   pool,
	}
}

func poolProbe(m HostChecks, member, endpoint string) HostCheck {
	raw := m.checkTargetRaw(context.Background(), poolTestCR(), endpoint, 5432, "user", "pass", time.Second)
	return projectHostCheck(member, raw)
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
	m.Pool.reuseCount = 2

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
	m.Pool.maxLifetime = time.Minute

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
	if check := m.checkTargetRaw(context.Background(), poolTestCR(), "db-1.example", 5432, "user", "pass", time.Second); !check.Reachable {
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

	if check := m.Check(context.Background(), poolTestCR(), map[string]string{"db-1": "db-1.example"}, 5432).Hosts["db-1"]; !check.Reachable {
		t.Fatalf("first probe not reachable: %s", check.Err)
	}
	first.identity = "db-2"
	if check := m.Check(context.Background(), poolTestCR(), map[string]string{"db-1": "db-1.example"}, 5432).Hosts["db-1"]; check.Reachable || !strings.Contains(check.Err, "identity") {
		t.Fatalf("persistent mismatch must fail the probe, got %+v", check)
	}
	if dialer.dials != 2 || !first.closed || !stale.closed {
		t.Fatalf("dials=%d closed={%v,%v}, want mismatching wires retried once then dropped",
			dialer.dials, first.closed, stale.closed)
	}
}

// Raw collection preserves the answering identity; compatibility projection owns mismatch policy.
func TestRawMonitorPreservesIdentityBeforeProjection(t *testing.T) {
	now := time.Now()
	conn := &fakeProbeConn{identity: "db-2"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: conn}}}
	m := poolChecks(dialer, &now)
	raw := m.checkTargetRaw(context.Background(), poolTestCR(), "db-1.example", 5432, "user", "pass", time.Second)
	if !raw.Reachable || raw.Identity != "db-2" || raw.Err != "" {
		t.Fatalf("raw mismatch fact was erased: %+v", raw)
	}
	projected := projectHostCheck("db-1", raw)
	if projected.Reachable || !strings.Contains(projected.Err, "identity mismatch") {
		t.Fatalf("compatibility projection accepted mismatch: %+v", projected)
	}
}

// A reused wire identity change gets one fresh confirmation without semantic filtering.
func TestRawMonitorRedialsChangedWireAndPreservesNewIdentity(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-2"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)
	cr := poolTestCR()
	if check := m.checkTargetRaw(context.Background(), cr, "db.example", 5432, "user", "pass", time.Second); !check.Reachable {
		t.Fatalf("first raw probe failed: %+v", check)
	}
	first.identity = "db-2"
	check := m.checkTargetRaw(context.Background(), cr, "db.example", 5432, "user", "pass", time.Second)
	if !check.Reachable || check.Identity != "db-2" || dialer.dials != 2 || !first.closed || second.closed {
		t.Fatalf("changed raw wire = %+v dials=%d closed={%v,%v}", check, dialer.dials, first.closed, second.closed)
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
	m.Pool.prune(poolTestCR().UID, map[ProbeTarget]bool{{Endpoint: "db-2.example", Port: 5432}: true})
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
	m.Pool.prune(poolTestCR().UID, map[ProbeTarget]bool{{Endpoint: "db-1.example", Port: 5432}: true})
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
	m.ForgetProbes("ns", "cr")
	if !conn.closed || len(m.Pool.conns) != 0 {
		t.Fatalf("forget must close monitor wires: closed=%v conns=%d",
			conn.closed, len(m.Pool.conns))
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
	m.Pool.prune("other-uid", map[ProbeTarget]bool{})
	if conn.closed {
		t.Fatal("pruning another CR must not close this CR's wires")
	}
}

// A same-name replacement CR must never inherit the deleted UID's pooled wire.
func TestCoordinatorDoesNotReuseResultAcrossUID(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	m := poolChecks(dialer, &now)
	oldCR := poolTestCR()
	oldCR.UID = "uid-old"
	newCR := poolTestCR()
	newCR.UID = "uid-new"

	if check := m.checkTargetRaw(context.Background(), oldCR, "db-1.example", 5432, "user", "pass", time.Second); !check.Reachable {
		t.Fatalf("old CR probe not reachable: %s", check.Err)
	}
	if check := m.checkTargetRaw(context.Background(), newCR, "db-1.example", 5432, "user", "pass", time.Second); !check.Reachable {
		t.Fatalf("replacement CR probe not reachable: %s", check.Err)
	}
	if dialer.dials != 2 || first.queries != 1 {
		t.Fatalf("replacement UID reused the old wire: dials=%d oldQueries=%d", dialer.dials, first.queries)
	}
}

// Coordinator UID replacement and Forget close the exact pooled wires they own.
func TestCoordinatorHostExecutorForgetsUIDWires(t *testing.T) {
	now := time.Now()
	first := &fakeProbeConn{identity: "db-1"}
	second := &fakeProbeConn{identity: "db-1"}
	dialer := &scriptedDialer{t: t, results: []dialResult{{conn: first}, {conn: second}}}
	hosts := poolChecks(dialer, &now)
	coordinator := NewObservationCoordinator(CoordinatorOptions{DirectWorkers: 1, MonitorTimeout: time.Second, Hosts: &hosts})
	startCoordinatorTest(t, coordinator)
	key := DirectSubscriptionKey{Lane: "source", Member: "db-1", Coordinate: "instance"}
	plan := ObservationPlan{Revision: 1, Direct: []DirectSubscription{{
		Key: key, Endpoint: "db-1.example", Port: 5432, ExpectedIdentity: "db-1", Cadence: time.Hour, Revision: 1,
	}}}
	oldCR := poolTestCR()
	oldCR.UID = "uid-old"
	coordinator.Sync(oldCR, plan)
	waitCoordinatorCapture(t, coordinator, oldCR.UID, func(capture ObservationCapture) bool {
		return capture.DirectLevels.Samples[key].Check.Reachable
	})

	newCR := poolTestCR()
	newCR.UID = "uid-new"
	coordinator.Sync(newCR, plan)
	waitCoordinatorCapture(t, coordinator, newCR.UID, func(capture ObservationCapture) bool {
		return capture.DirectLevels.Samples[key].Check.Reachable
	})
	if !first.closed || dialer.dials != 2 {
		t.Fatalf("UID replacement retained the old wire: closed=%v dials=%d", first.closed, dialer.dials)
	}
	coordinator.Forget(newCR.UID)
	if !second.closed || len(hosts.Pool.conns) != 0 {
		t.Fatalf("Forget retained coordinator wires: closed=%v conns=%d", second.closed, len(hosts.Pool.conns))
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

// e2eMetadataConn answers both the member probe queries and the metadata
// function queries, so the full production path can run over fakes.
type e2eMetadataConn struct {
	identity string
	status   string
	capable  *bool
	empty    bool
	closed   bool
}

type e2eScanRow struct {
	values []any
	err    error
}

func (r e2eScanRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.values) {
		return errors.New("unexpected scan shape")
	}
	for i, value := range r.values {
		switch d := dest[i].(type) {
		case *bool:
			d2 := value.(bool)
			*d = d2
		case *string:
			*d = value.(string)
		case *int32:
			*d = value.(int32)
		case **string:
			s := value.(string)
			*d = &s
		case **int32:
			p := value.(int32)
			*d = &p
		default:
			return errors.New("unsupported dest")
		}
	}
	return nil
}

func (c *e2eMetadataConn) QueryRow(_ context.Context, sql string, _ ...any) rowScanner {
	switch {
	case strings.Contains(sql, "to_regproc"):
		capable := true
		if c.capable != nil {
			capable = *c.capable
		}
		return e2eScanRow{values: []any{capable}}
	case strings.Contains(sql, "get_blue_green_fast_switchover_metadata"):
		if c.empty {
			return e2eScanRow{err: pgx.ErrNoRows}
		}
		return e2eScanRow{values: []any{"green.cluster-example", int32(5432), c.status}}
	default:
		return e2eScanRow{values: []any{false, "off", c.identity, "192.0.2.1", int32(5432)}}
	}
}

func (c *e2eMetadataConn) Close(context.Context) error { c.closed = true; return nil }

// TestObserveDeliversMetadataFuncEndToEnd pins the exact path that broke in
// the metadata delivery incident: SQLDiscovery.CheckMetadataFunc ->
// SourceMonitor -> copyMonitorObservation -> Snapshot.Monitor.
func TestObserveDeliversMetadataFuncEndToEnd(t *testing.T) {
	scheme := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("crd scheme: %v", err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "manager"},
		Data: map[string][]byte{
			SecretKeyDiscoveryUsername: []byte("user"),
			SecretKeyDiscoveryPassword: []byte("pass"),
		},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Secrets: v1alpha1.SecretsSpec{Manager: "manager"},
			Discovery: v1alpha1.DiscoverySpec{
				ClusterName:    "pg",
				EndpointDomain: "cozy.example",
				Port:           5432,
			},
		},
		Status: v1alpha1.PgBouncerAuroraStatus{Topology: v1alpha1.TopologyStatus{Writer: "db-1"}},
	}
	now := time.Unix(1752300000, 0)
	pool := NewProbePool(0, 0)
	pool.dial = func(context.Context, string) (probeConn, error) {
		return &e2eMetadataConn{identity: "db-1", status: "SWITCHOVER_IN_PROGRESS"}, nil
	}
	pool.now = func() time.Time { return now }
	hosts := HostChecks{
		Client: client,
		Pool:   pool,
	}
	observer := Observer{
		Client:              client,
		SQL:                 &SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now},
		Hosts:               hosts,
		ObservationTriggers: &oneShotObservationTrigger{trigger: ObservationTrigger{MonitorDue: true}},
		Now:                 func() time.Time { return now },
	}

	snapshot, err := observer.Observe(context.Background(), cr)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	for lane, check := range map[string]*MetadataFuncCheck{
		"SourceMonitor": snapshot.SourceMonitor.MetadataFunc,
		"Monitor":       snapshot.Monitor.MetadataFunc,
	} {
		if check == nil || !check.Checked || check.Status != "SWITCHOVER_IN_PROGRESS" ||
			check.TargetEndpoint != "green.cluster-example" || check.TargetPort != 5432 {
			t.Fatalf("%s must carry the produced metadata answer: %+v", lane, check)
		}
	}

	// The pacing gate holds inside the interval: the next pass produces nil
	// and must not erase anything downstream by itself.
	observer.ObservationTriggers = &oneShotObservationTrigger{trigger: ObservationTrigger{MonitorDue: true}}
	second, err := observer.Observe(context.Background(), cr)
	if err != nil {
		t.Fatalf("second observe: %v", err)
	}
	if second.Monitor.MetadataFunc != nil {
		t.Fatalf("inside the cadence the producer must return nil, got %+v", second.Monitor.MetadataFunc)
	}
}

// TestMetadataFuncFallsBackToGreenWriter fixes source authority: both endpoints
// start together, but only a source error selects Green. Empty and Unsupported
// remain final source answers; durable Unsupported makes later attempts Green-only.
func TestMetadataFuncFallsBackToGreenWriter(t *testing.T) {
	scheme := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("crd scheme: %v", err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "manager"},
		Data: map[string][]byte{
			SecretKeyDiscoveryUsername: []byte("user"),
			SecretKeyDiscoveryPassword: []byte("pass"),
		},
	}
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	baseCR := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Secrets: v1alpha1.SecretsSpec{Manager: "manager"},
			Discovery: v1alpha1.DiscoverySpec{
				ClusterName:    "pg",
				EndpointDomain: "cozy.example",
				Port:           5432,
			},
		},
		Status: v1alpha1.PgBouncerAuroraStatus{
			BlueGreen: v1alpha1.BlueGreenStatus{
				DeploymentIdentifier: "bgd-1",
				TargetDiscovery: &v1alpha1.BlueGreenTargetDiscoveryStatus{
					DeploymentIdentifier: "bgd-1",
					Writer:               "green-writer",
					Endpoints:            map[string]string{"green-writer": "green-writer.cozy.example"},
					Port:                 5432,
				},
			},
		},
	}
	const (
		sourceEndpoint = "pg.cluster-cozy.example"
		greenEndpoint  = "green-writer.cozy.example"
	)

	t.Run("dial error falls back", func(t *testing.T) {
		var mu sync.Mutex
		dials := map[string]int{}
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				mu.Lock()
				dials["source"]++
				mu.Unlock()
				return nil, errors.New("source refused")
			}
			mu.Lock()
			dials["green"]++
			mu.Unlock()
			return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), baseCR.DeepCopy())
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err != "" || check.Status != "SWITCHOVER_IN_PROGRESS" ||
			!check.GreenRetry || check.SourceErr == "" || sourceDials != 1 || greenDials != 1 {
			t.Fatalf("fallback result=%+v dials=%v", check, dials)
		}
	})

	t.Run("query error falls back", func(t *testing.T) {
		var mu sync.Mutex
		dials := map[string]int{}
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				mu.Lock()
				dials["source"]++
				mu.Unlock()
				return &fakeProbeConn{queryErr: errors.New("source query failed")}, nil
			}
			mu.Lock()
			dials["green"]++
			mu.Unlock()
			return &e2eMetadataConn{status: "SWITCHOVER_COMPLETED"}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), baseCR.DeepCopy())
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err != "" || check.Status != "SWITCHOVER_COMPLETED" ||
			!check.GreenRetry || check.SourceErr == "" || sourceDials != 1 || greenDials != 1 {
			t.Fatalf("fallback result=%+v dials=%v", check, dials)
		}
	})

	t.Run("unsupported source keeps authority", func(t *testing.T) {
		unsupported := false
		var mu sync.Mutex
		dials := map[string]int{}
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				mu.Lock()
				dials["source"]++
				mu.Unlock()
				return &e2eMetadataConn{capable: &unsupported}, nil
			}
			mu.Lock()
			dials["green"]++
			mu.Unlock()
			return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), baseCR.DeepCopy())
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err != "" || check.Capable || check.Status != "" ||
			check.SourceSupported == nil || *check.SourceSupported ||
			check.GreenRetry || check.SourceErr != "" || sourceDials != 1 || greenDials != 1 {
			t.Fatalf("source result=%+v dials=%v", check, dials)
		}
	})

	t.Run("empty source keeps authority", func(t *testing.T) {
		var mu sync.Mutex
		dials := map[string]int{}
		greenStarted := make(chan struct{})
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			endpoint := "green"
			result := &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				endpoint = "source"
				result = &e2eMetadataConn{empty: true}
				<-greenStarted
			} else {
				close(greenStarted)
			}
			mu.Lock()
			dials[endpoint]++
			mu.Unlock()
			return result, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), baseCR.DeepCopy())
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err != "" || !check.Capable ||
			check.SourceSupported == nil || !*check.SourceSupported ||
			check.GreenRetry || check.Status != "" || sourceDials != 1 || greenDials != 1 {
			t.Fatalf("valid empty answer=%+v dials=%v", check, dials)
		}
	})

	t.Run("durable source unsupported starts on Green", func(t *testing.T) {
		unsupported := false
		cr := baseCR.DeepCopy()
		cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-1",
			SourceSupported:      &unsupported,
		}
		var dials []string
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			dials = append(dials, dsn)
			return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), cr)
		if check == nil || check.Err != "" || !check.GreenRetry ||
			check.SourceSupported == nil || *check.SourceSupported ||
			len(dials) != 1 || !strings.Contains(dials[0], "host="+greenEndpoint+" ") {
			t.Fatalf("direct Green result=%+v dials=%v", check, dials)
		}
	})

	t.Run("legacy unsupported starts on Green", func(t *testing.T) {
		unsupported := false
		cr := baseCR.DeepCopy()
		cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-1",
			Supported:            &unsupported,
		}
		var dials []string
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			dials = append(dials, dsn)
			return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), cr)
		if check == nil || check.Err != "" || len(dials) != 1 ||
			!strings.Contains(dials[0], "host="+greenEndpoint+" ") {
			t.Fatalf("legacy direct Green result=%+v dials=%v", check, dials)
		}
	})

	t.Run("another deployment rechecks source", func(t *testing.T) {
		unsupported := false
		cr := baseCR.DeepCopy()
		cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
			DeploymentIdentifier: "bgd-old",
			SourceSupported:      &unsupported,
		}
		var mu sync.Mutex
		dials := map[string]int{}
		greenStarted := make(chan struct{})
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			endpoint := "green"
			status := "SWITCHOVER_IN_POST_PROCESSING"
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				endpoint = "source"
				status = "SWITCHOVER_IN_PROGRESS"
				<-greenStarted
			} else {
				close(greenStarted)
			}
			mu.Lock()
			dials[endpoint]++
			mu.Unlock()
			return &e2eMetadataConn{status: status}, nil
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), cr)
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err != "" || check.Status != "SWITCHOVER_IN_PROGRESS" ||
			check.GreenRetry || sourceDials != 1 || greenDials != 1 {
			t.Fatalf("new deployment result=%+v dials=%v", check, dials)
		}
	})

	t.Run("both errors return one final error", func(t *testing.T) {
		var mu sync.Mutex
		dials := map[string]int{}
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
			if strings.Contains(dsn, "host="+sourceEndpoint+" ") {
				mu.Lock()
				dials["source"]++
				mu.Unlock()
				return nil, errors.New("source dial failed")
			}
			mu.Lock()
			dials["green"]++
			mu.Unlock()
			return nil, errors.New("Green dial failed")
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), baseCR.DeepCopy())
		mu.Lock()
		sourceDials, greenDials := dials["source"], dials["green"]
		mu.Unlock()
		if check == nil || check.Err == "" || !check.GreenRetry || check.SourceErr == "" ||
			sourceDials != 1 || greenDials != 1 ||
			!strings.Contains(check.Err, "source") || !strings.Contains(check.Err, "Green writer") {
			t.Fatalf("final result=%+v dials=%v", check, dials)
		}
	})

	t.Run("stale deployment does not retry", func(t *testing.T) {
		cr := baseCR.DeepCopy()
		cr.Status.BlueGreen.TargetDiscovery.DeploymentIdentifier = "bgd-old"
		var dials int
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, _ string) (probeConn, error) {
			dials++
			return nil, errors.New("source dial failed")
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), cr)
		if check != nil || dials != 1 {
			t.Fatalf("a stale target must not be retried or project the source error: result=%+v dials=%d", check, dials)
		}
	})

	t.Run("same source coordinate does not retry", func(t *testing.T) {
		cr := baseCR.DeepCopy()
		cr.Status.BlueGreen.TargetDiscovery.Endpoints["green-writer"] = sourceEndpoint
		var dials int
		pool := NewProbePool(0, 0)
		pool.dial = func(_ context.Context, _ string) (probeConn, error) {
			dials++
			return nil, errors.New("source dial failed")
		}
		discovery := SQLDiscovery{Client: client, metadataDial: pool.dial, metadataNow: pool.now}
		check := discovery.CheckMetadataFunc(context.Background(), cr)
		if check != nil || dials != 1 {
			t.Fatalf("the source coordinate must not be retried or project its error: result=%+v dials=%d", check, dials)
		}
	})
}

func metadataDiscoveryTestWorld(t *testing.T, pool *ProbePool, withGreen bool) (*SQLDiscovery, *v1alpha1.PgBouncerAurora) {
	t.Helper()
	scheme := k8sruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("crd scheme: %v", err)
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "manager"},
		Data: map[string][]byte{
			SecretKeyDiscoveryUsername: []byte("user"),
			SecretKeyDiscoveryPassword: []byte("pass"),
		},
	}
	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(secret).Build()
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "cr"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Secrets: v1alpha1.SecretsSpec{Manager: "manager"},
			Discovery: v1alpha1.DiscoverySpec{
				ClusterName:    "pg",
				EndpointDomain: "cozy.example",
				Port:           5432,
			},
		},
		Status: v1alpha1.PgBouncerAuroraStatus{
			BlueGreen: v1alpha1.BlueGreenStatus{DeploymentIdentifier: "bgd-1"},
		},
	}
	if withGreen {
		cr.Status.BlueGreen.TargetDiscovery = &v1alpha1.BlueGreenTargetDiscoveryStatus{
			DeploymentIdentifier: "bgd-1",
			Writer:               "green-writer",
			Endpoints:            map[string]string{"green-writer": "green-writer.cozy.example"},
			Port:                 5432,
		}
	}
	return &SQLDiscovery{
		Client:                       kube,
		MetadataTimeout:              50 * time.Millisecond,
		MetadataFuncPreparedInterval: time.Second,
		metadataDial:                 pool.dial,
		metadataNow:                  pool.now,
	}, cr
}

func TestMetadataFuncDialsFreshForEveryDueCheck(t *testing.T) {
	now := time.Unix(1752300000, 0)
	first := &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}
	second := &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}
	var dials int
	pool := NewProbePool(10, time.Hour)
	pool.now = func() time.Time { return now }
	pool.dial = func(context.Context, string) (probeConn, error) {
		dials++
		if dials == 1 {
			return first, nil
		}
		return second, nil
	}
	discovery, cr := metadataDiscoveryTestWorld(t, pool, false)

	if check := discovery.CheckMetadataFunc(context.Background(), cr); check == nil || check.Err != "" {
		t.Fatalf("first check: %+v", check)
	}
	now = now.Add(2 * time.Second)
	if check := discovery.CheckMetadataFunc(context.Background(), cr); check == nil || check.Err != "" {
		t.Fatalf("second check: %+v", check)
	}
	if dials != 2 || !first.closed || !second.closed {
		t.Fatalf("dials=%d closed={%v,%v}, want one fresh closed connection per due check",
			dials, first.closed, second.closed)
	}
}

// A source error without a same-deployment Green target produces no final
// answer; control must preserve the prior lifecycle instead of logging Error.
func TestMetadataFuncSourceErrorWithoutGreenTargetAbstains(t *testing.T) {
	pool := NewProbePool(0, 0)
	pool.dial = func(context.Context, string) (probeConn, error) {
		return nil, errors.New("source dial failed")
	}
	discovery, cr := metadataDiscoveryTestWorld(t, pool, false)

	if check := discovery.CheckMetadataFunc(context.Background(), cr); check != nil {
		t.Fatalf("a source-only transport error must not become a final metadata answer: %+v", check)
	}
}

func TestMetadataFuncForgetDropsCadence(t *testing.T) {
	discovery := &SQLDiscovery{
		metadataAt: map[string]time.Time{
			"ns/keep": time.Unix(1, 0),
			"ns/drop": time.Unix(2, 0),
		},
	}
	discovery.ForgetMetadataFunc("ns", "drop")
	if _, found := discovery.metadataAt["ns/drop"]; found || len(discovery.metadataAt) != 1 {
		t.Fatalf("deleted CR pacing remains: %+v", discovery.metadataAt)
	}
}

func TestMetadataFuncStartsSourceAndGreenTogether(t *testing.T) {
	sourceStarted := make(chan struct{})
	greenStarted := make(chan struct{})
	releaseSource := make(chan struct{})
	pool := NewProbePool(0, 0)
	pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
		switch {
		case strings.Contains(dsn, "host=pg.cluster-cozy.example "):
			close(sourceStarted)
			<-releaseSource
			return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
		case strings.Contains(dsn, "host=green-writer.cozy.example "):
			close(greenStarted)
			return &e2eMetadataConn{status: "SWITCHOVER_IN_POST_PROCESSING"}, nil
		default:
			return nil, errors.New("unexpected endpoint")
		}
	}
	discovery, cr := metadataDiscoveryTestWorld(t, pool, true)
	done := make(chan *MetadataFuncCheck, 1)
	go func() { done <- discovery.CheckMetadataFunc(context.Background(), cr) }()

	<-sourceStarted
	select {
	case <-greenStarted:
		close(releaseSource)
		check := <-done
		if check == nil || check.Status != "SWITCHOVER_IN_PROGRESS" || check.GreenRetry {
			t.Fatalf("source must keep authority when both endpoints answer: %+v", check)
		}
	case <-time.After(100 * time.Millisecond):
		close(releaseSource)
		<-done
		t.Fatal("Green metadata check started only after the source completed")
	}
}

func TestMetadataFuncEndpointsShareOneDeadline(t *testing.T) {
	var mu sync.Mutex
	deadlines := map[string]time.Time{}
	pool := NewProbePool(0, 0)
	pool.dial = func(ctx context.Context, dsn string) (probeConn, error) {
		endpoint := "source"
		if strings.Contains(dsn, "host=green-writer.cozy.example ") {
			endpoint = "green"
		}
		deadline, ok := ctx.Deadline()
		if !ok {
			return nil, errors.New("missing metadata deadline")
		}
		mu.Lock()
		deadlines[endpoint] = deadline
		mu.Unlock()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	discovery, cr := metadataDiscoveryTestWorld(t, pool, true)
	discovery.MetadataTimeout = 40 * time.Millisecond

	check := discovery.CheckMetadataFunc(context.Background(), cr)
	if check == nil || check.Err == "" {
		t.Fatalf("both endpoint timeouts must be returned as one failure: %+v", check)
	}
	mu.Lock()
	sourceDeadline, sourceOK := deadlines["source"]
	greenDeadline, greenOK := deadlines["green"]
	mu.Unlock()
	if !sourceOK || !greenOK {
		t.Fatalf("both endpoint deadlines must be observed: %+v", deadlines)
	}
	if delta := sourceDeadline.Sub(greenDeadline); delta < -time.Millisecond || delta > time.Millisecond {
		t.Fatalf("source and Green used separate timeout windows: source=%s green=%s delta=%s",
			sourceDeadline, greenDeadline, delta)
	}
}

// The coordinator binds the real one-attempt metadata adapter, not the paced wrapper.
func TestCoordinatorUsesActualMetadataAdapter(t *testing.T) {
	pool := NewProbePool(0, 0)
	pool.dial = func(_ context.Context, dsn string) (probeConn, error) {
		if !strings.Contains(dsn, "host=green-writer.cozy.example ") {
			return nil, errors.New("unexpected metadata endpoint")
		}
		return &e2eMetadataConn{status: "SWITCHOVER_IN_PROGRESS"}, nil
	}
	discovery, cr := metadataDiscoveryTestWorld(t, pool, true)
	cr.UID = "uid-metadata-adapter"
	unsupported := false
	cr.Status.BlueGreen.MetadataFunc = &v1alpha1.BlueGreenMetadataFuncStatus{
		DeploymentIdentifier: "bgd-1",
		SourceSupported:      &unsupported,
	}
	coordinator := NewObservationCoordinator(CoordinatorOptions{SQL: discovery, SQLWorkers: 1})
	startCoordinatorTest(t, coordinator)
	coordinator.Sync(cr, ObservationPlan{Revision: 1, MetadataFunc: true})
	capture := waitCoordinatorCapture(t, coordinator, cr.UID, func(capture ObservationCapture) bool {
		return capture.MetadataFunc != nil
	})
	if capture.MetadataFunc.Status != "SWITCHOVER_IN_PROGRESS" || !capture.MetadataFunc.GreenRetry ||
		capture.MetadataFunc.SourceSupported == nil || *capture.MetadataFunc.SourceSupported {
		t.Fatalf("actual metadata adapter result = %+v", capture.MetadataFunc)
	}
}
