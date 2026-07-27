// Direct backend checks per observed instance: reachable, read-only,
// recovery, server identity, latency. Health facts only — whether a host
// stays in a list is control's call.
package observe

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// DefaultMonitorWorkersPerCR bounds one CR's direct-monitor lane. The global
// reconcile worker limit bounds how many such lanes run at once.
const DefaultMonitorWorkersPerCR = 10

// HostChecks is the real HostMonitor: it dials every given endpoint
// concurrently and records per-host facts.
type HostChecks struct {
	Client client.Client
	// Timeout bounds one per-host check — an operator flag
	// (--monitor-timeout), common to every CR; zero means the default.
	Timeout time.Duration
	// Workers bounds direct checks inside one CR's monitor lane. Zero keeps
	// DefaultMonitorWorkersPerCR; the manager's --workers separately bounds
	// the number of CR lanes that can run together.
	Workers int
	// Pool keeps probe connections alive across observation passes. A nil
	// pool dials fresh for every probe.
	Pool *ProbePool
	// dial and now are test seams for the nil-pool path.
	dial func(ctx context.Context, dsn string) (probeConn, error)
	now  func() time.Time
}

// Check dials each instance endpoint once. A failed dial is a fact
// (Reachable=false plus the error), never an aborted observation. Check is a
// pure probe: pool pruning and the metadata check belong to Observe's
// assembly point, because one Check call sees only its own round's targets.
func (m HostChecks) Check(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation {
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	if len(endpoints) == 0 {
		return out
	}

	username, password, err := managerCredentials(m.Client, ctx, cr)
	if err != nil {
		for name := range endpoints {
			out.Hosts[name] = HostCheck{Err: err.Error()}
		}
		return out
	}

	timeout := m.Timeout
	if timeout <= 0 {
		timeout = 3 * time.Second
	}

	workers := monitorWorkerCount(m.Workers, len(endpoints))
	tasks := make(chan monitorTask)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range tasks {
				raw := m.checkTargetRaw(ctx, cr, task.endpoint, port, username, password, timeout)
				expected := expectedIdentityFor(task.name)
				check := projectHostCheck(expected, raw)
				if raw.Reachable && !check.Reachable && m.Pool != nil {
					entry := m.Pool.entry(cr.UID, types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, task.endpoint, port)
					entry.mu.Lock()
					entry.close()
					entry.mu.Unlock()
				}
				mu.Lock()
				out.Hosts[task.name] = check
				mu.Unlock()
			}
		}()
	}
	for name, endpoint := range endpoints {
		tasks <- monitorTask{name: name, endpoint: endpoint}
	}
	close(tasks)
	wg.Wait()
	return out
}

type monitorTask struct {
	name     string
	endpoint string
}

// expectedIdentityFor maps a monitor target key to its identity expectation.
// "cluster:" keys probe an Aurora cluster DNS name whose answering instance
// is the observation itself, so they carry no expectation.
func expectedIdentityFor(name string) string {
	if strings.HasPrefix(name, "cluster:") {
		return ""
	}
	return name
}

func monitorWorkerCount(configured, targets int) int {
	if targets <= 0 {
		return 0
	}
	if configured <= 0 {
		configured = DefaultMonitorWorkersPerCR
	}
	if configured > targets {
		return targets
	}
	return configured
}

// PruneProbes applies the pass-wide retained set Observe assembled. A nil
// pool has nothing to prune.
func (m HostChecks) PruneProbes(cr *v1alpha1.PgBouncerAurora, retained map[ProbeTarget]bool) {
	if m.Pool == nil {
		return
	}
	m.Pool.prune(cr.UID, retained)
}

// ForgetProbes is the CR-deletion boundary: the runtime calls it on NotFound
// so a deleted CR's wires and pacing record do not outlive it.
func (m HostChecks) ForgetProbes(namespace, name string) {
	if m.Pool == nil {
		return
	}
	key := types.NamespacedName{Namespace: namespace, Name: name}
	m.Pool.mu.Lock()
	uids := make([]types.UID, 0, 1)
	for uid, owner := range m.Pool.owners {
		if owner == key {
			uids = append(uids, uid)
		}
	}
	m.Pool.mu.Unlock()
	for _, uid := range uids {
		m.Pool.Forget(uid)
	}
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
