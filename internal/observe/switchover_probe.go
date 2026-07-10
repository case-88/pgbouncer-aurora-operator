package observe

import (
	"context"
	"database/sql"
	"strings"

	"github.com/go-logr/logr"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
)

// SwitchoverSignal is the interpreted source-0 result: whether the metadata
// function was queried, whether it answered usefully, and what the TARGET row
// reported. OK=false during the prepared window means the null-arg approach is
// not working here and source 1 should lead.
type SwitchoverSignal struct {
	Queried bool
	// Capable is false when the fast-switchover function does not exist on this
	// server; source 1 then leads.
	Capable    bool
	OK         bool
	Started    bool
	InProgress bool
	Completed  bool
	Failed     bool
}

// ProbeSwitchoverStatus runs source 0 — the fast-switchover metadata function
// on the blue writer endpoint — during the prepared window. A query failure or
// zero rows leaves OK=false, the operator's signal that the null-arg approach is
// not usable here and source 1 (blue write-lock) must lead; source 0 keeps
// being checked regardless.
func (o *Observer) ProbeSwitchoverStatus(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, log logr.Logger) SwitchoverSignal {
	if o.BlueGreenCache == nil || o.Monitor == nil {
		return SwitchoverSignal{}
	}
	state, ok := o.BlueGreenCache.Get(strings.TrimSpace(resource.Spec.Discovery.ClusterName))
	if !ok || !state.UsableForDecision() {
		return SwitchoverSignal{}
	}
	writer := domain.SingleDiscoveredWriter(discovery.Instances)
	var endpoint string
	var port int32
	for _, instance := range discovery.Instances {
		if instance.Name == writer {
			endpoint, port = instance.Endpoint, instance.Port
			break
		}
	}
	if endpoint == "" {
		return SwitchoverSignal{}
	}
	probe, err := o.Monitor.ProbeSwitchoverMetadata(ctx, resource, endpoint, port)
	sig := SwitchoverSignal{Queried: true}
	if err != nil {
		logging.Debug(log, logging.Event{
			Summary: "source0 fast-switchover probe errored; source1 leads",
			Attrs:   []any{"error", err},
		})
		return sig
	}
	sig.Capable = probe.Capable
	if !probe.Capable {
		// Older Aurora PG without the function: this is a clean capability gap,
		// not an alpha problem — source 1 leads.
		logging.Debug(log, logging.Event{
			Summary: "source0 fast-switchover function absent; source1 leads",
			Detail:  "this server lacks the fast-switchover metadata function (older Aurora PG), so source1 leads the decision",
		})
		return sig
	}
	if len(probe.Rows) == 0 {
		logging.Debug(log, logging.Event{
			Summary: "source0 fast-switchover returned no rows; source1 leads",
		})
		return sig
	}
	if !hasTargetRow(probe.Rows) {
		logging.Debug(log, logging.Event{
			Summary: "source0 fast-switchover returned no target row; source1 leads",
			Detail:  "the fast-switchover result has no TARGET (green) row, so source1 leads the decision",
		})
		return sig
	}
	sig.OK = true
	sig.Started = SwitchoverStarted(probe.Rows)
	sig.InProgress = SwitchoverInProgress(probe.Rows)
	sig.Completed = SwitchoverCompleted(probe.Rows)
	sig.Failed = SwitchoverFailed(probe.Rows)
	return sig
}

// Blue/green fast-switchover roles returned by the metadata function.
const (
	SwitchoverRoleSource = "BLUE_GREEN_DEPLOYMENT_SOURCE"
	SwitchoverRoleTarget = "BLUE_GREEN_DEPLOYMENT_TARGET"
)

// Blue/green switchover status values (shared with the RDS describe API).
const (
	SwitchoverStatusInProgress = "SWITCHOVER_IN_PROGRESS"
	SwitchoverStatusCompleted  = "SWITCHOVER_COMPLETED"
	SwitchoverStatusFailed     = "SWITCHOVER_FAILED"
)

// SwitchoverFunctionName is the fully-qualified fast-switchover metadata
// function. Its presence is a capability check: some Aurora PG minor versions
// ship it and some do not, and AWS can add it in a patch, so the code branches
// on whether the function exists rather than on a hard-coded version list.
const SwitchoverFunctionName = "pg_catalog.get_blue_green_fast_switchover_metadata"

// SwitchoverMetadata is one row of get_blue_green_fast_switchover_metadata,
// reduced to the fields the switch detector reads.
type SwitchoverMetadata struct {
	Role     string
	Endpoint string
	Port     int32
	Status   string
}

// SwitchoverProbe is the source-0 read. Capable is false when the metadata
// function does not exist on this server (older Aurora PG) — the operator then
// leads with source 1. When Capable is true, Rows carries the function output.
type SwitchoverProbe struct {
	Capable bool
	Rows    []SwitchoverMetadata
}

// ProbeSwitchoverMetadata first checks whether the fast-switchover function
// exists (to_regproc is NULL when it does not, without raising), and only then
// runs it with a NULL argument. The NULL call needs no AWS JDBC wrapper
// client-version string, so no impersonation is involved. This is source 0: the
// TARGET row's status flips to SWITCHOVER_IN_PROGRESS at the start of a
// switchover, the earliest DB-level signal available.
func (m ProbeMonitor) ProbeSwitchoverMetadata(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpoint string, port int32) (SwitchoverProbe, error) {
	creds, err := m.credentials(ctx, resource)
	if err != nil {
		return SwitchoverProbe{}, err
	}
	probeCtx, cancel := context.WithTimeout(ctx, monitorProbeTimeout(resource))
	defer cancel()

	db, err := m.resolveDBFactory().Open(probeCtx, postgres.ConnInfo{
		Host:     endpoint,
		Port:     defaultPort(port, resource.Spec.Discovery.Port),
		Database: defaultString(resource.Spec.Discovery.Database, "postgres"),
		Username: creds.Username,
		Password: creds.Password,
		SSLMode:  resource.Spec.Discovery.SSLMode,
	})
	if err != nil {
		return SwitchoverProbe{}, err
	}
	if db == nil {
		return SwitchoverProbe{}, sql.ErrConnDone
	}
	defer func() { _ = db.Close() }()

	var capable bool
	if err := db.QueryRowContext(probeCtx,
		"select to_regproc($1) is not null", SwitchoverFunctionName).Scan(&capable); err != nil {
		return SwitchoverProbe{}, err
	}
	if !capable {
		return SwitchoverProbe{Capable: false}, nil
	}

	rows, err := db.QueryContext(probeCtx,
		"select role, status, endpoint, port from "+SwitchoverFunctionName+"(null)")
	if err != nil {
		return SwitchoverProbe{Capable: true}, err
	}
	defer func() { _ = rows.Close() }()

	out := SwitchoverProbe{Capable: true}
	for rows.Next() {
		var role, status string
		var rowEndpoint sql.NullString
		var rowPort sql.NullInt32
		if err := rows.Scan(&role, &status, &rowEndpoint, &rowPort); err != nil {
			return SwitchoverProbe{Capable: true}, err
		}
		out.Rows = append(out.Rows, SwitchoverMetadata{
			Role:     role,
			Status:   status,
			Endpoint: rowEndpoint.String,
			Port:     rowPort.Int32,
		})
	}
	return out, rows.Err()
}

// SwitchoverStarted reports whether the TARGET (green) row shows the switchover
// underway or already done. COMPLETED counts as started so a late first read
// still confirms. Rows for other blue/green pairs are ignored by role.
func SwitchoverStarted(rows []SwitchoverMetadata) bool {
	return targetStatusIs(rows, SwitchoverStatusInProgress) || targetStatusIs(rows, SwitchoverStatusCompleted)
}

// SwitchoverInProgress reports whether the TARGET row is mid-switch (not yet
// completed or failed) — the signal that the window must not lapse yet.
func SwitchoverInProgress(rows []SwitchoverMetadata) bool {
	return targetStatusIs(rows, SwitchoverStatusInProgress)
}

// SwitchoverCompleted reports whether the TARGET row finished switching.
func SwitchoverCompleted(rows []SwitchoverMetadata) bool {
	return targetStatusIs(rows, SwitchoverStatusCompleted)
}

func targetStatusIs(rows []SwitchoverMetadata, status string) bool {
	for _, row := range rows {
		if row.Role == SwitchoverRoleTarget && row.Status == status {
			return true
		}
	}
	return false
}

func hasTargetRow(rows []SwitchoverMetadata) bool {
	for _, row := range rows {
		if row.Role == SwitchoverRoleTarget {
			return true
		}
	}
	return false
}

// SwitchoverFailed reports whether the TARGET row shows the switchover failed.
func SwitchoverFailed(rows []SwitchoverMetadata) bool {
	for _, row := range rows {
		if row.Role == SwitchoverRoleTarget && row.Status == SwitchoverStatusFailed {
			return true
		}
	}
	return false
}
