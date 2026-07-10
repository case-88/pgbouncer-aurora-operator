package observe

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

func switchoverRows(targetStatus string) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"role", "status", "endpoint", "port"}).
		AddRow(SwitchoverRoleSource, "AVAILABLE", "pg-poc.cluster-x.rds", int32(32133)).
		AddRow(SwitchoverRoleTarget, targetStatus, "pg-poc-green.cluster-x.rds", int32(32133))
}

func TestProbeSwitchoverMetadataParsesRows(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	mock.ExpectQuery("to_regproc").WillReturnRows(sqlmock.NewRows([]string{"?column?"}).AddRow(true))
	mock.ExpectQuery("get_blue_green_fast_switchover_metadata").WillReturnRows(switchoverRows("AVAILABLE"))

	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"blue.example": db}}}
	probe, err := monitor.ProbeSwitchoverMetadata(context.Background(), resource, "blue.example", 5432)
	if err != nil {
		t.Fatalf("probe error: %v", err)
	}
	if !probe.Capable {
		t.Fatalf("function present must report capable")
	}
	if len(probe.Rows) != 2 {
		t.Fatalf("expected source+target rows, got %d", len(probe.Rows))
	}
	if SwitchoverStarted(probe.Rows) {
		t.Fatalf("AVAILABLE must not read as started: %+v", probe.Rows)
	}
}

func TestProbeSwitchoverMetadataAbsentFunctionReportsNotCapable(t *testing.T) {
	resource, c := monitorTestResource(t)
	db, mock := newMockDB(t)
	defer func() { _ = db.Close() }()
	// to_regproc returns NULL -> the "is not null" check is false.
	mock.ExpectQuery("to_regproc").WillReturnRows(sqlmock.NewRows([]string{"?column?"}).AddRow(false))

	monitor := ProbeMonitor{Client: c, DBFactory: &mapDBFactory{dbs: map[string]*sql.DB{"blue.example": db}}}
	probe, err := monitor.ProbeSwitchoverMetadata(context.Background(), resource, "blue.example", 5432)
	if err != nil {
		t.Fatalf("probe error: %v", err)
	}
	if probe.Capable {
		t.Fatalf("absent function must report not capable so source 1 leads")
	}
	if len(probe.Rows) != 0 {
		t.Fatalf("no rows when the function is absent: %+v", probe.Rows)
	}
}

func TestSwitchoverStartedAndFailed(t *testing.T) {
	inProgress := []SwitchoverMetadata{
		{Role: SwitchoverRoleSource, Status: "AVAILABLE"},
		{Role: SwitchoverRoleTarget, Status: SwitchoverStatusInProgress},
	}
	if !SwitchoverStarted(inProgress) {
		t.Fatal("TARGET SWITCHOVER_IN_PROGRESS must read as started")
	}
	if SwitchoverFailed(inProgress) {
		t.Fatal("in-progress is not failed")
	}

	completed := []SwitchoverMetadata{{Role: SwitchoverRoleTarget, Status: SwitchoverStatusCompleted}}
	if !SwitchoverStarted(completed) {
		t.Fatal("a late read seeing COMPLETED must still count as started")
	}

	failed := []SwitchoverMetadata{{Role: SwitchoverRoleTarget, Status: SwitchoverStatusFailed}}
	if SwitchoverStarted(failed) || !SwitchoverFailed(failed) {
		t.Fatalf("FAILED must read as failed, not started: %+v", failed)
	}

	// A SOURCE row alone (no TARGET) must not confirm anything.
	sourceOnly := []SwitchoverMetadata{{Role: SwitchoverRoleSource, Status: SwitchoverStatusInProgress}}
	if SwitchoverStarted(sourceOnly) {
		t.Fatal("SOURCE-role status must be ignored by the detector")
	}
	if hasTargetRow(sourceOnly) {
		t.Fatal("SOURCE-only response must not be considered a usable source0 result")
	}
}
