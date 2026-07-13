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

// HostChecks is the real HostMonitor: it dials every given endpoint
// concurrently and records per-host facts.
type HostChecks struct {
	Client client.Client
	// Timeout bounds one per-host check — an operator flag
	// (--monitor-timeout), common to every CR; zero means the default.
	Timeout time.Duration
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

	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, endpoint := range endpoints {
		wg.Add(1)
		go func(name, endpoint string) {
			defer wg.Done()
			check := m.checkOne(ctx, cr, endpoint, port, username, password, timeout)
			mu.Lock()
			out.Hosts[name] = check
			mu.Unlock()
		}(name, endpoint)
	}
	wg.Wait()
	return out
}

func (m HostChecks) checkOne(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoint string, port int32, username, password string, timeout time.Duration) HostCheck {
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
	err = conn.QueryRow(dialCtx,
		"SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), aurora_db_instance_identifier(), coalesce(host(inet_server_addr()), '')",
	).Scan(&inRecovery, &readOnly, &identity, &address)
	if err != nil {
		return HostCheck{Reachable: true, Err: fmt.Sprintf("probe query: %v", err)}
	}
	return HostCheck{
		Reachable:     true,
		InRecovery:    inRecovery,
		ReadOnly:      strings.EqualFold(readOnly, "on"),
		Identity:      identity,
		Address:       address,
		LatencyMillis: time.Since(started).Milliseconds(),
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
