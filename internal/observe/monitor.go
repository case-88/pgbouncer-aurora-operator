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

	"github.com/jackc/pgx/v5"
	corev1 "k8s.io/api/core/v1"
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
}

// Check dials each instance endpoint once. A failed dial is a fact
// (Reachable=false plus the error), never an aborted observation.
func (m HostChecks) Check(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation {
	out := MonitorObservation{Ran: true, Hosts: map[string]HostCheck{}}
	if len(endpoints) == 0 {
		return out
	}

	username, password, err := m.credentials(ctx, cr)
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
				check := m.checkOne(ctx, cr, task.name, task.endpoint, port, username, password, timeout)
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

func (m HostChecks) checkOne(ctx context.Context, cr *v1alpha1.PgBouncerAurora, expectedIdentity, endpoint string, port int32, username, password string, timeout time.Duration) HostCheck {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	started := time.Now()
	conn, err := pgx.Connect(dialCtx, discoveryDSN(cr, endpoint, port, username, password, timeout))
	if err != nil {
		return HostCheck{Err: err.Error()}
	}
	defer conn.Close(context.Background())

	var inRecovery bool
	var readOnly string
	var identity string
	var address string
	var serverPort int32
	err = conn.QueryRow(dialCtx,
		"SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), aurora_db_instance_identifier(), coalesce(host(inet_server_addr()), ''), inet_server_port()",
	).Scan(&inRecovery, &readOnly, &identity, &address, &serverPort)
	latency := time.Since(started)
	return hostCheckFromProbe(expectedIdentity, inRecovery, readOnly, identity, address, serverPort, latency, err)
}

// hostCheckFromProbe accepts a monitor fact only when the entire role/identity
// query succeeded and the answering Aurora instance is the member requested by
// control. A TCP connection alone is not health or role evidence.
func hostCheckFromProbe(expectedIdentity string, inRecovery bool, readOnly, identity, address string, serverPort int32, latency time.Duration, queryErr error) HostCheck {
	if queryErr != nil {
		return HostCheck{Err: fmt.Sprintf("probe query: %v", queryErr)}
	}
	if identity != expectedIdentity {
		return HostCheck{Err: fmt.Sprintf("probe identity mismatch: expected %s, got %s", expectedIdentity, identity)}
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

func (m HostChecks) credentials(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (string, string, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Spec.Secrets.Manager}
	if err := m.Client.Get(ctx, key, secret); err != nil {
		return "", "", fmt.Errorf("manager secret %s: %w", key.Name, err)
	}
	username := strings.TrimSpace(string(secret.Data[SecretKeyDiscoveryUsername]))
	password := string(secret.Data[SecretKeyDiscoveryPassword])
	if username == "" {
		return "", "", fmt.Errorf("manager secret %s: %s is empty", key.Name, SecretKeyDiscoveryUsername)
	}
	return username, password, nil
}
