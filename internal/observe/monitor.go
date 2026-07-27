// Direct backend checks per observed instance: reachable, read-only,
// recovery, server identity, latency. Health facts only — whether a host
// stays in a list is control's call.
package observe

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// DefaultMaxWorkers gives the shared direct, critical-only direct, and fresh
// SQL executors their independent capacity under broad fan-out.
const DefaultMaxWorkers = 128

// HostChecks executes one coordinator-owned direct backend probe.
type HostChecks struct {
	Client client.Client
	// Timeout bounds one per-host check — an operator flag
	// (--monitor-timeout), common to every CR; zero means the default.
	Timeout time.Duration
	// Pool keeps probe connections alive across observation passes. A nil
	// pool dials fresh for every probe.
	Pool *ProbePool
	// dial and now are test seams for the nil-pool path.
	dial func(ctx context.Context, dsn string) (probeConn, error)
	now  func() time.Time
}

// checkTargetRaw probes one physical endpoint without applying semantic identity policy.
func (m HostChecks) checkTargetRaw(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) HostCheck {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	dsn := discoveryDSN(cr, endpoint, port, username, password, timeout)
	started := m.clock()
	if m.Pool != nil {
		started = m.Pool.clock()
	}

	if m.Pool == nil {
		conn, err := m.connect(dialCtx, dsn)
		if err != nil {
			return HostCheck{Err: err.Error()}
		}
		defer conn.Close(context.Background())
		return probeHost(dialCtx, conn, started)
	}

	entry := m.Pool.entry(cr.UID, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, endpoint, port)
	entry.mu.Lock()
	defer entry.mu.Unlock()

	priorIdentity := entry.identity
	reused := entry.conn != nil &&
		entry.uses < m.Pool.reuseLimit() && started.Sub(entry.connectedAt) < m.Pool.connLifetime()
	if !reused {
		entry.close()
		if err := m.Pool.redial(dialCtx, entry, dsn); err != nil {
			return HostCheck{Err: err.Error()}
		}
	}
	check := probeHost(dialCtx, entry.conn, started)
	if !check.Reachable && reused {
		// A reused wire may be stale — broken, or silently re-pointed at
		// another instance. One fresh dial decides whether the member or
		// the wire failed.
		entry.close()
		if err := m.Pool.redial(dialCtx, entry, dsn); err != nil {
			return HostCheck{Err: err.Error()}
		}
		check = probeHost(dialCtx, entry.conn, started)
	}
	if check.Reachable && reused && priorIdentity != "" && check.Identity != priorIdentity {
		// A reused DNS wire may still point at the old Aurora instance. One
		// fresh dial distinguishes a stale socket from an endpoint move.
		entry.close()
		if err := m.Pool.redial(dialCtx, entry, dsn); err != nil {
			return HostCheck{Err: err.Error()}
		}
		check = probeHost(dialCtx, entry.conn, started)
	}
	if check.Reachable {
		entry.uses++
		entry.identity = check.Identity
	} else {
		// Only a successful observation keeps a pooled wire.
		entry.close()
	}
	return check
}

func probeHost(ctx context.Context, conn probeConn, started time.Time) HostCheck {
	var inRecovery bool
	var readOnly string
	var identity string
	var address string
	var serverPort int32
	err := conn.QueryRow(ctx,
		"SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), aurora_db_instance_identifier(), coalesce(host(inet_server_addr()), ''), inet_server_port()",
	).Scan(&inRecovery, &readOnly, &identity, &address, &serverPort)
	latency := time.Since(started)
	return hostCheckFromProbe(inRecovery, readOnly, identity, address, serverPort, latency, err)
}

// hostCheckFromProbe preserves every successful raw role and identity fact.
func hostCheckFromProbe(inRecovery bool, readOnly, identity, address string, serverPort int32, latency time.Duration, queryErr error) HostCheck {
	if queryErr != nil {
		return HostCheck{Err: fmt.Sprintf("probe query: %v", queryErr)}
	}
	return HostCheck{
		Reachable:     true,
		InRecovery:    inRecovery,
		ReadOnly:      strings.EqualFold(readOnly, "on"),
		Identity:      identity,
		Address:       address,
		Port:          serverPort,
		LatencyMillis: latency.Milliseconds(),
	}
}

// projectHostCheck applies the old semantic identity failure to a raw fact.
func projectHostCheck(expectedIdentity string, raw HostCheck) HostCheck {
	if !raw.Reachable || expectedIdentity == "" || raw.Identity == expectedIdentity {
		return raw
	}
	raw.Reachable = false
	raw.Err = fmt.Sprintf("probe identity mismatch: expected %s, got %s", expectedIdentity, raw.Identity)
	return raw
}
