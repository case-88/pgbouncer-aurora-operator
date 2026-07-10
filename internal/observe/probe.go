package observe

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/postgres"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

// Monitor is the backend-health observation surface: the raw probe (Check), the
// tolerant blue/green green-side probe (ProbeGreen), and the Aurora
// fast-switchover metadata read (ProbeSwitchoverMetadata). ProbeMonitor is the
// production implementation; the interface lets the reconcile pump, the
// scheduler, and tests share one seam.
type Monitor interface {
	Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error)
	ProbeGreen(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe
	ProbeSwitchoverMetadata(ctx context.Context, resource *v1alpha1.PgBouncerAurora, endpoint string, port int32) (SwitchoverProbe, error)
}

// Observer reads the world for one CR: Aurora topology (Discovery), backend
// health and the blue/green probes (Monitor), pod readiness (Client), and the
// blue/green deployment cache. Every method is pure observation — it looks and
// reports, it never mutates a workload or Service. The reconcile pump sequences
// these reads into one snapshot; the Observer owns the primitives.
type Observer struct {
	Client              client.Client
	Discovery           Discovery
	Monitor             Monitor
	BlueGreenCache      *BlueGreenCache
	MetadataCompletions *RDSMetadataCompletions
}

const (
	defaultDiscoveryInterval = 3 * time.Second
	defaultMonitorInterval   = 10 * time.Second
	FailoverRefreshInterval  = 100 * time.Millisecond
	minCheckInterval         = time.Second
)

// DiscoveryInterval and MonitorInterval report the configured (bounded) observe
// cadence for the CR. The reconcile pump uses them to compute its requeue delay
// and the scheduler to pace its ticks.
func DiscoveryInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Discovery.Interval.Duration, defaultDiscoveryInterval)
}

func MonitorInterval(resource *v1alpha1.PgBouncerAurora) time.Duration {
	return boundedCheckInterval(resource.Spec.Monitor.Interval.Duration, defaultMonitorInterval)
}

func boundedCheckInterval(value time.Duration, fallback time.Duration) time.Duration {
	if value <= 0 {
		value = fallback
	}
	if value < minCheckInterval {
		return minCheckInterval
	}
	return value
}

// MonitorDue reports whether the health monitor is due to probe this tick.
func MonitorDue(resource *v1alpha1.PgBouncerAurora, now metav1.Time) bool {
	return resource.Generation != resource.Status.ObservedGeneration ||
		resource.Status.LastMonitorTime == nil ||
		len(resource.Status.Instances) == 0 ||
		now.Sub(resource.Status.LastMonitorTime.Time) >= effectiveMonitorInterval(resource, now)
}

// effectiveMonitorInterval collapses the monitor cadence to the fast refresh
// interval while a failover or blue/green window is open, so recovering and
// green backends can be judged quickly.
func effectiveMonitorInterval(resource *v1alpha1.PgBouncerAurora, now metav1.Time) time.Duration {
	if domain.FastModeWindowActive(resource, now) {
		return FailoverRefreshInterval
	}
	return MonitorInterval(resource)
}

// PodReadinessChanged reports whether any instance's ready-pod count drifted
// from the count recorded in status — a change that can flip traffic
// eligibility even when the monitor is not otherwise due.
func (o *Observer) PodReadinessChanged(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (bool, error) {
	readyCounts, err := o.ReadyPodCounts(ctx, resource)
	if err != nil {
		return false, err
	}
	for _, status := range resource.Status.Instances {
		if status.InstanceName == "" {
			continue
		}
		if readyCounts[status.InstanceName] != status.ReadyReplicas {
			return true, nil
		}
		delete(readyCounts, status.InstanceName)
	}
	return len(readyCounts) > 0, nil
}

// ReadyPodCounts consumes the single readiness source (ReadyPodsByInstance)
// rather than re-listing pods: readiness is owned here, and callers only need
// the per-instance counts as the int32 the status/failover paths use.
func (o *Observer) ReadyPodCounts(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (map[string]int32, error) {
	counts, err := ReadyPodsByInstance(ctx, o.Client, resource)
	if err != nil {
		return nil, err
	}
	readyCounts := make(map[string]int32, len(counts))
	for name, n := range counts {
		if name != "" {
			readyCounts[name] = int32(n)
		}
	}
	return readyCounts, nil
}

type ProbeMonitor struct {
	Client       client.Client
	DBFactory    postgres.DBFactory
	WorkersPerCR int
	JobTimeout   time.Duration
}

const defaultWorkersPerCR = 10

// resolveDBFactory returns the configured factory or a live SQL factory default,
// so every probe path (health Check, green probe, switchover probe) is safe when
// DBFactory is nil instead of only Check.
func (m ProbeMonitor) resolveDBFactory() postgres.DBFactory {
	if m.DBFactory == nil {
		return postgres.SQLDBFactory{}
	}
	return m.DBFactory
}

func (m ProbeMonitor) Check(ctx context.Context, resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	instances = enabledInstances(resource, instances)
	jobCtx, cancel := context.WithTimeout(ctx, m.jobTimeout(resource, len(instances)))
	defer cancel()
	readyByInstance, err := m.readyPodsByInstance(jobCtx, resource)
	if err != nil {
		return nil, err
	}
	factory := m.resolveDBFactory()
	out := make(map[string]domain.HealthStatus, len(instances))
	readyInstances := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		readyReplicas := int32(readyByInstance[instance.Name])
		if readyByInstance[instance.Name] == 0 {
			out[instance.Name] = domain.HealthStatus{Healthy: false, FailureKind: domain.FailureKindPodNotReady, Reason: "pod not ready", ReadyReplicas: readyReplicas, PodsReady: false}
			continue
		}
		readyInstances = append(readyInstances, instance)
	}
	if len(readyInstances) == 0 {
		return out, nil
	}
	creds, err := m.credentials(jobCtx, resource)
	if err != nil {
		return nil, err
	}
	limit := m.workersPerCR(len(readyInstances))
	jobs := make(chan domain.InstanceObservation)
	results := make(chan probeResult, len(readyInstances))
	var wg sync.WaitGroup
	for i := 0; i < limit; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for instance := range jobs {
				status := m.checkInstance(jobCtx, resource, factory, creds, instance)
				if err := jobCtx.Err(); err != nil {
					results <- probeResult{name: instance.Name, err: fmt.Errorf("monitor job canceled: %w", err)}
					return
				}
				if monitorStatusIsConfigurationFailure(status) {
					results <- probeResult{name: instance.Name, err: fmt.Errorf("%s: %s", instance.Name, status.Reason)}
					return
				}
				status.ReadyReplicas = int32(readyByInstance[instance.Name])
				status.PodsReady = status.ReadyReplicas >= domain.DesiredReplicas(resource.Spec.PgBouncer, instance.Name)
				select {
				case results <- probeResult{name: instance.Name, status: status}:
				case <-jobCtx.Done():
					return
				}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, instance := range readyInstances {
			select {
			case jobs <- instance:
			case <-jobCtx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(results)
	}()
	remaining := make(map[string]domain.InstanceObservation, len(readyInstances))
	for _, instance := range readyInstances {
		remaining[instance.Name] = instance
	}
	for len(remaining) > 0 {
		select {
		case result, ok := <-results:
			if !ok {
				if len(remaining) > 0 {
					return nil, fmt.Errorf("monitor job finished before %d probe result(s) were collected", len(remaining))
				}
				return out, nil
			}
			if result.err != nil {
				return nil, result.err
			}
			out[result.name] = result.status
			delete(remaining, result.name)
		case <-jobCtx.Done():
			return nil, fmt.Errorf("monitor job canceled: %w", jobCtx.Err())
		}
	}
	return out, nil
}

func enabledInstances(resource *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) []domain.InstanceObservation {
	if resource == nil || len(instances) == 0 {
		return instances
	}
	out := make([]domain.InstanceObservation, 0, len(instances))
	for _, instance := range instances {
		if domain.InstanceDisabled(resource.Spec.PgBouncer, instance.Name) {
			continue
		}
		out = append(out, instance)
	}
	return out
}

type probeResult struct {
	name   string
	status domain.HealthStatus
	err    error
}

func (m ProbeMonitor) jobTimeout(resource *v1alpha1.PgBouncerAurora, instanceCount int) time.Duration {
	if m.JobTimeout > 0 {
		return m.JobTimeout
	}
	timeout := monitorProbeTimeout(resource)
	concurrency := m.workersPerCR(instanceCount)
	batches := 1
	if instanceCount > 0 && concurrency > 0 {
		batches = (instanceCount + concurrency - 1) / concurrency
	}
	return clampDuration(time.Duration(batches)*timeout+2*time.Second, 8*time.Second, 30*time.Second)
}

func (m ProbeMonitor) workersPerCR(readyCount int) int {
	limit := m.WorkersPerCR
	if limit <= 0 {
		limit = defaultWorkersPerCR
	}
	if readyCount > 0 && limit > readyCount {
		return readyCount
	}
	return limit
}

func monitorProbeTimeout(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if resource != nil && resource.Spec.Monitor.Timeout.Duration > 0 {
		return resource.Spec.Monitor.Timeout.Duration
	}
	return 3 * time.Second
}

func clampDuration(value, minValue, maxValue time.Duration) time.Duration {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func (m ProbeMonitor) readyPodsByInstance(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (map[string]int, error) {
	return ReadyPodsByInstance(ctx, m.Client, resource)
}

// ReadyPodsByInstance is the single source of pod-readiness truth: it lists the
// CR's managed pods and counts the Ready ones per instance. Both the monitor
// probe and the controller's readiness checks consume this — readiness is not
// computed anywhere else.
func ReadyPodsByInstance(ctx context.Context, cl client.Client, resource *v1alpha1.PgBouncerAurora) (map[string]int, error) {
	pods := &corev1.PodList{}
	if err := cl.List(ctx, pods, client.InNamespace(resource.Namespace), client.MatchingLabels{
		render.LabelManagedBy: render.ManagedByValue,
		render.LabelCluster:   render.ClusterLabelValue(resource.Name),
	}); err != nil {
		return nil, err
	}
	out := map[string]int{}
	for _, pod := range pods.Items {
		if isPodReady(&pod) {
			out[pod.Labels[render.LabelInstance]]++
		}
	}
	return out, nil
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func (m ProbeMonitor) credentials(ctx context.Context, resource *v1alpha1.PgBouncerAurora) (postgres.Credentials, error) {
	if m.Client == nil {
		return postgres.Credentials{}, fmt.Errorf("kubernetes client is nil")
	}
	manager, err := managerSecretFor(ctx, m.Client, resource)
	if err != nil {
		return postgres.Credentials{}, err
	}
	return postgres.Credentials{Username: manager.MonitorUsername, Password: manager.MonitorPassword}, nil
}

func (m ProbeMonitor) checkInstance(ctx context.Context, resource *v1alpha1.PgBouncerAurora, factory postgres.DBFactory, creds postgres.Credentials, instance domain.InstanceObservation) domain.HealthStatus {
	var probeCtx context.Context
	var cancel context.CancelFunc
	probeCtx, cancel = context.WithTimeout(ctx, monitorProbeTimeout(resource))
	defer cancel()

	readOnly, err := directProbe(probeCtx, resource, factory, creds, instance)
	if err != nil {
		failureKind := probeFailureKind(err)
		if monitorProbeConfigurationError(err) {
			return domain.HealthStatus{Healthy: false, FailureKind: failureKind, Reason: "monitor configuration failed: " + postgres.RedactCredentialValue(err.Error(), creds.Password)}
		}
		return domain.HealthStatus{Healthy: false, FailureKind: failureKind, Reason: "direct db probe failed: " + postgres.RedactCredentialValue(err.Error(), creds.Password)}
	}
	return domain.HealthStatus{Healthy: true, Reason: "healthy", ReadOnly: readOnly, ReadOnlyKnown: true}
}

func probeFailureKind(err error) string {
	if err == nil {
		return ""
	}
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "role mismatch") || strings.Contains(message, "role sanity mismatch") {
		return domain.FailureKindRoleMismatch
	}
	for _, pattern := range []string{
		"failed to connect",
		"connection refused",
		"connection reset",
		"context deadline exceeded",
		"i/o timeout",
		"dial",
		"no such host",
		"timeout",
	} {
		if strings.Contains(message, pattern) {
			return domain.FailureKindConnectFailed
		}
	}
	return domain.FailureKindQueryFailed
}

func monitorStatusIsConfigurationFailure(status domain.HealthStatus) bool {
	return strings.HasPrefix(status.Reason, "monitor configuration failed:")
}

func monitorProbeConfigurationError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, pattern := range []string{
		"password authentication failed",
		"authentication failed",
		"no pg_hba.conf entry",
		"certificate",
		"tls",
		"ssl",
	} {
		if strings.Contains(message, pattern) {
			return true
		}
	}
	return false
}

// directProbe verifies the instance role matches discovery and returns its
// transaction_read_only value for the caller to record.
func directProbe(ctx context.Context, resource *v1alpha1.PgBouncerAurora, factory postgres.DBFactory, creds postgres.Credentials, instance domain.InstanceObservation) (bool, error) {
	db, err := factory.Open(ctx, postgres.ConnInfo{
		Host:     instance.Endpoint,
		Port:     defaultPort(instance.Port, resource.Spec.Discovery.Port),
		Database: defaultString(resource.Spec.Discovery.Database, "postgres"),
		Username: creds.Username,
		Password: creds.Password,
		SSLMode:  resource.Spec.Discovery.SSLMode,
	})
	if err != nil {
		return false, err
	}
	defer func() { _ = db.Close() }()
	role, readOnly, err := roleProbe(ctx, db)
	if err != nil {
		return false, err
	}
	if role != instance.Role {
		return false, fmt.Errorf("role mismatch: discovery=%s monitor=%s", instance.Role, role)
	}
	return readOnly, nil
}

// roleProbe returns the instance role and its transaction_read_only value.
// Role is decided by pg_is_in_recovery alone: it names the WAL emitter, which
// is the writer, as an invariant. read_only is reported separately and does NOT
// override the role — a writer with read_only=true is legal (a blue/green
// cutover disables writes on the source before it completes). The one genuine
// sanity error is a reader (in recovery) that claims to be writable.
func roleProbe(ctx context.Context, db *sql.DB) (domain.Role, bool, error) {
	var inRecovery bool
	var transactionReadOnly bool
	if err := db.QueryRowContext(ctx, "select pg_is_in_recovery(), current_setting('transaction_read_only')::boolean").Scan(&inRecovery, &transactionReadOnly); err != nil {
		return "", false, err
	}
	if inRecovery {
		if !transactionReadOnly {
			return "", false, fmt.Errorf("role sanity mismatch: pg_is_in_recovery=true transaction_read_only=false")
		}
		return domain.RoleReader, true, nil
	}
	return domain.RoleWriter, transactionReadOnly, nil
}

func defaultPort(values ...int32) int32 {
	for _, value := range values {
		if value > 0 {
			return value
		}
	}
	return 5432
}

func defaultString(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
