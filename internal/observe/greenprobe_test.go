package observe

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

func greenRows(inRecovery, readOnly bool, addr string, port int32) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"pg_is_in_recovery", "transaction_read_only", "host", "inet_server_port"}).
		AddRow(inRecovery, readOnly, addr, port)
}

func TestProbeGreenPreSwitchWriterIsReachableButNotReadWrite(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	// Pre-switch green writer: not in recovery, but still read-only. roleProbe
	// would reject this; the green probe must accept it as reachable-not-yet-rw.
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(greenRows(false, true, "10.0.0.42", 5432))

	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"g-0.example": db}}}
	got := monitor.ProbeGreen(context.Background(), resource, []domain.InstanceObservation{{Name: "g-0", Endpoint: "g-0.example", Port: 5432}})

	probe := got["g-0"]
	if !probe.Reachable || probe.ReadWrite {
		t.Fatalf("pre-switch green writer must be reachable but not read-write: %+v", probe)
	}
	if probe.Address != "10.0.0.42" || probe.Port != 5432 {
		t.Fatalf("server coordinate must be captured: %+v", probe)
	}
}

func TestProbeGreenPostSwitchWriterIsReadWrite(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("select pg_is_in_recovery").WillReturnRows(greenRows(false, false, "10.0.0.43", 6543))

	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"g-0.example": db}}}
	got := monitor.ProbeGreen(context.Background(), resource, []domain.InstanceObservation{{Name: "g-0", Endpoint: "g-0.example", Port: 5432}})

	probe := got["g-0"]
	if !probe.Reachable || !probe.ReadWrite {
		t.Fatalf("post-switch green writer must be reachable and read-write: %+v", probe)
	}
	if probe.Port != 6543 {
		t.Fatalf("inet_server_port must be captured: %+v", probe)
	}
}

func TestProbeGreenUnreachableInstanceKeptAsDown(t *testing.T) {
	resource, c := monitorTestResource(t)
	// No DB mapped for this host -> Open returns nil -> unreachable, not dropped.
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{}}}
	got := monitor.ProbeGreen(context.Background(), resource, []domain.InstanceObservation{{Name: "g-9", Endpoint: "g-9.example", Port: 5432}})

	if probe, ok := got["g-9"]; !ok || probe.Reachable {
		t.Fatalf("unreachable green instance must be present and marked down: %+v (ok=%v)", probe, ok)
	}
}

func TestProbeGreenNoInstancesReturnsEmpty(t *testing.T) {
	resource, c := monitorTestResource(t)
	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{}}
	if got := monitor.ProbeGreen(context.Background(), resource, nil); len(got) != 0 {
		t.Fatalf("no instances must yield no results, got %+v", got)
	}
}
