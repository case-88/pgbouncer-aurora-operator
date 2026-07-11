package runtime

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Scheduler is a plain cron: it ticks, decides which CRs are due (or in a
// failover fast lane), and enqueues a reconcile. It runs no discovery/monitor
// work and writes no status — the reconcile pump owns all of that.
type Scheduler struct {
	Client              client.Client
	APIReader           client.Reader
	Events              chan<- event.GenericEvent
	UpgradeEvents       chan<- event.GenericEvent
	Namespace           string
	WatchName           string
	Tick                time.Duration
	Log                 logr.Logger
	Ownership           *OwnershipManager
	MetadataCompletions *observe.RDSMetadataCompletions
	AgentImage          string
	AgentUpgradeRuns    *AgentUpgradeRuns

	FastModeWindows         *FastModeWindowRegistry
	claimIntervalWarningMu  sync.Mutex
	claimIntervalWarningKey map[types.NamespacedName]string
}

// AgentUpgradeRuns transfers startup/schedule decisions from Scheduler to the
// reconcile pump. Kubernetes object events never mark this registry, so normal
// topology, health, and contract reconciles cannot start or advance a rollout.
type AgentUpgradeRuns struct {
	mu  sync.Mutex
	due map[types.NamespacedName]time.Time
}

func NewAgentUpgradeRuns() *AgentUpgradeRuns {
	return &AgentUpgradeRuns{due: map[types.NamespacedName]time.Time{}}
}

func (r *AgentUpgradeRuns) Mark(key types.NamespacedName) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.due == nil {
		r.due = map[types.NamespacedName]time.Time{}
	}
	r.due[key] = time.Time{}
}

func (r *AgentUpgradeRuns) ScheduleAfter(key types.NamespacedName, delay time.Duration) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.due == nil {
		r.due = map[types.NamespacedName]time.Time{}
	}
	dueAt := time.Now().Add(delay)
	if current, ok := r.due[key]; !ok || current.IsZero() || dueAt.Before(current) {
		r.due[key] = dueAt
	}
}

func (r *AgentUpgradeRuns) Consume(key types.NamespacedName, now time.Time) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	dueAt, ok := r.due[key]
	if !ok || !dueAt.IsZero() && now.Before(dueAt) {
		return false
	}
	delete(r.due, key)
	return true
}

func (r *AgentUpgradeRuns) Pending(key types.NamespacedName) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	dueAt, ok := r.due[key]
	return ok && (dueAt.IsZero() || !time.Now().Before(dueAt))
}

func (r *AgentUpgradeRuns) Forget(key types.NamespacedName) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.due, key)
}

func (s *Scheduler) Start(ctx context.Context) error {
	tick := s.tick()
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	failoverTicker := time.NewTicker(observe.FailoverRefreshInterval)
	defer failoverTicker.Stop()
	if s.Log.GetSink() == nil {
		s.Log = ctrl.Log.WithName("runtime.schedule")
	}
	logging.Info(s.Log.WithValues("namespace", s.Namespace), logging.Event{
		Summary: "scheduler started",
		Attrs: []any{
			"watchName", s.WatchName,
			"tick", tick.String(),
			"failoverTick", observe.FailoverRefreshInterval.String(),
		},
	})
	s.logManagedResources(ctx)
	s.enqueueScheduledReconciles(ctx, true)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.enqueueDueReconciles(ctx)
		case <-failoverTicker.C:
			s.enqueueFailoverWindow(ctx)
		}
	}
}

func (s *Scheduler) enqueueDue(ctx context.Context) {
	s.enqueueDueReconciles(ctx)
}

func (s *Scheduler) logManagedResources(ctx context.Context) {
	if s.Client == nil || strings.TrimSpace(s.Namespace) == "" {
		return
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := s.Client.List(ctx, list, client.InNamespace(s.Namespace)); err != nil {
		logging.Error(s.Log, logging.Event{
			Summary: "scheduler startup list failed",
			Detail:  "Failed to list managed CRs in this namespace at startup",
			Err:     err,
		})
		return
	}
	crs := make([]string, 0, len(list.Items))
	now := metav1.Now()
	discoveryDueCount := 0
	monitorDueCount := 0
	for i := range list.Items {
		resource := &list.Items[i]
		if !schedulerMatchesWatchName(s.WatchName, resource.Name) {
			continue
		}
		crs = append(crs, resource.Name)
		if observe.DiscoveryDue(resource, now) {
			discoveryDueCount++
		}
		if observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0 {
			monitorDueCount++
		}
	}
	sort.Strings(crs)
	logging.Info(s.Log.WithValues("namespace", s.Namespace), logging.Event{
		Summary: "managed CR scheduling started",
		Detail:  "Registered watched CRs for scheduling and tallied how many are due for discovery/monitor",
		Attrs: []any{
			"watchName", s.WatchName,
			"count", len(crs),
			"crs", crs,
			"discoveryDue", discoveryDueCount,
			"monitorDue", monitorDueCount,
		},
	})
}

func (s *Scheduler) enqueueDueReconciles(ctx context.Context) {
	s.enqueueScheduledReconciles(ctx, false)
}

func (s *Scheduler) enqueueScheduledReconciles(ctx context.Context, startup bool) {
	if s.Client == nil || strings.TrimSpace(s.Namespace) == "" {
		return
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := s.Client.List(ctx, list, client.InNamespace(s.Namespace)); err != nil {
		logging.Error(s.Log, logging.Event{
			Summary: "scheduler list failed",
			Detail:  "Failed to list CRs for reconcile enqueue; skipping this tick",
			Err:     err,
		})
		return
	}
	now := metav1.Now()
	for i := range list.Items {
		resource := &list.Items[i]
		if !schedulerMatchesWatchName(s.WatchName, resource.Name) {
			continue
		}
		s.warnIfClaimIntervalExceedsTTL(resource)
		key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
		if startup {
			s.AgentUpgradeRuns.Mark(key)
		}
		if domain.FastModeWindowActive(resource, now) {
			s.activateFastModeWindow(key, fastModeWindowExpiry(resource))
			continue
		}
		// A reconcile registers a newly detected window before it persists status.
		// Do not let this scheduler pass close that in-flight window because it read
		// the previous CR version from the API.
		if s.fastModeRegistry().IsActive(key, now.Time) {
			continue
		}
		s.deactivateFastModeWindow(key)
		if agentUpgradeScheduleDue(resource, s.effectiveAgentImage(resource), now.Time) {
			s.AgentUpgradeRuns.Mark(key)
		}
		upgradeDue := s.AgentUpgradeRuns.Pending(key)
		if upgradeDue {
			s.enqueueUpgradeReconcile(ctx, key)
		}
		// One reconcile covers both discovery and monitor: the pump re-gates each
		// internally (DiscoveryFor by DiscoveryMetadataDue, healthFor by MonitorDue).
		if observe.DiscoveryMetadataDue(resource, s.MetadataCompletions, now) ||
			(observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0) {
			s.enqueueReconcile(ctx, key)
		}
	}
}

func (s *Scheduler) effectiveAgentImage(resource *v1alpha1.PgBouncerAurora) string {
	if resource != nil && strings.TrimSpace(resource.Spec.Agent.Image) != "" {
		return strings.TrimSpace(resource.Spec.Agent.Image)
	}
	return strings.TrimSpace(s.AgentImage)
}

// agentUpgradeScheduleDue is evaluated only by Scheduler. Agent upgrades start
// at process startup or at an explicitly configured Smart cron occurrence.
// Spec image/policy changes alone do not create an immediate rollout.
func agentUpgradeScheduleDue(resource *v1alpha1.PgBouncerAurora, targetImage string, now time.Time) bool {
	if resource == nil {
		return false
	}
	policy := control.EffectiveAgentUpgradePolicy(resource.Spec.Agent.UpgradePolicy)
	status := resource.Status.AgentUpgrade
	if policy != v1alpha1.AgentUpgradeSmart {
		return false
	}

	window := evaluateAgentUpgradeWindow(policy, resource.Spec.Agent.UpgradeWindow, now)
	if status.Phase == v1alpha1.AgentUpgradePhaseInvalidWindow {
		return window.Err == nil || window.Err.Error() != status.Message
	}
	if window.Configured && window.Open &&
		(status.NextWindowTime == nil || !now.Before(status.NextWindowTime.Time)) {
		return true
	}
	switch status.Phase {
	case v1alpha1.AgentUpgradePhasePending:
		return window.Err != nil
	case v1alpha1.AgentUpgradePhaseWaitingForWindow:
		if window.Err != nil || status.NextWindowTime == nil {
			return true
		}
		return !status.NextWindowTime.Time.Equal(window.Next)
	default:
		return false
	}
}

func agentUpgradeTopologyIdle(resource *v1alpha1.PgBouncerAurora, decision control.Decision, now time.Time) bool {
	return !domain.FastModeWindowActive(resource, metav1.NewTime(now)) &&
		!decision.BlueGreen.Suspected &&
		!decision.BlueGreen.Confirmed
}

func (s *Scheduler) enqueueFailoverWindow(ctx context.Context) {
	for _, key := range s.fastModeWindowSnapshot() {
		resource := &v1alpha1.PgBouncerAurora{}
		if err := s.getResource(ctx, key, resource); err != nil {
			if client.IgnoreNotFound(err) != nil {
				logging.Error(s.Log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
					Summary: "failover fast lane get failed",
					Detail:  "Failed to get the target CR during a failover fast-lane tick",
					Err:     err,
				})
			}
			s.deactivateFastModeWindow(key)
			continue
		}
		now := metav1.Now()
		persistedActive := domain.FastModeWindowActive(resource, now)
		inMemoryActive := s.fastModeRegistry().IsActive(key, now.Time)
		if !schedulerMatchesWatchName(s.WatchName, resource.Name) || (!persistedActive && !inMemoryActive) {
			s.deactivateFastModeWindow(key)
			continue
		}
		if persistedActive {
			s.activateFastModeWindow(key, fastModeWindowExpiry(resource))
		}
		s.warnIfClaimIntervalExceedsTTL(resource)
		// Fast lane: sub-second reconciles while the window is open (the pump's own
		// requeue floors far slower). One reconcile covers discovery and monitor.
		if observe.DiscoveryDue(resource, now) ||
			(observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0) {
			s.enqueueReconcile(ctx, key)
		}
	}
}

func (s *Scheduler) activateFastModeWindow(key types.NamespacedName, expiresAt *metav1.Time) {
	s.fastModeRegistry().Activate(key, expiresAt)
}

func (s *Scheduler) deactivateFastModeWindow(key types.NamespacedName) {
	s.fastModeRegistry().Deactivate(key)
}

func (s *Scheduler) fastModeWindowSnapshot() []types.NamespacedName {
	return s.fastModeRegistry().Snapshot(time.Now())
}

// failoverWindowSnapshot keeps the old test seam while the registry now also
// carries blue/green fast-mode windows.
func (s *Scheduler) failoverWindowSnapshot() []types.NamespacedName {
	return s.fastModeWindowSnapshot()
}

func (s *Scheduler) fastModeRegistry() *FastModeWindowRegistry {
	if s.FastModeWindows == nil {
		s.FastModeWindows = NewFastModeWindowRegistry(s.Log)
	}
	return s.FastModeWindows
}

func (s *Scheduler) enqueueReconcile(ctx context.Context, key types.NamespacedName) {
	if s.Events == nil {
		return
	}
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	select {
	case s.Events <- event.GenericEvent{Object: resource}:
	case <-ctx.Done():
	default:
		logging.Error(s.Log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
			Summary: "reconcile event queue full",
			Detail:  "Reconcile event queue is full; dropped this CR's reconcile trigger",
			Err:     fmt.Errorf("reconcile event queue is full"),
		})
	}
}

func (s *Scheduler) enqueueUpgradeReconcile(ctx context.Context, key types.NamespacedName) {
	if s.UpgradeEvents == nil {
		return
	}
	resource := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}
	select {
	case s.UpgradeEvents <- event.GenericEvent{Object: resource}:
	case <-ctx.Done():
	default:
		logging.Error(s.Log.WithValues("namespace", key.Namespace, "cr", key.Name), logging.Event{
			Summary: "agent upgrade event queue full",
			Detail:  "Agent upgrade event queue is full; dropped this scheduled upgrade trigger",
			Err:     fmt.Errorf("agent upgrade event queue is full"),
		})
	}
}

func (s *Scheduler) getResource(ctx context.Context, key types.NamespacedName, resource *v1alpha1.PgBouncerAurora) error {
	if s.APIReader != nil {
		return s.APIReader.Get(ctx, key, resource)
	}
	return s.Client.Get(ctx, key, resource)
}

func (s *Scheduler) warnIfClaimIntervalExceedsTTL(resource *v1alpha1.PgBouncerAurora) {
	if s.Ownership == nil || !s.Ownership.Enabled() || resource == nil {
		return
	}
	ttl := NormalizeOperatorClaimDuration(s.Ownership.LeaseDuration)
	threshold := ttl / 2
	if threshold <= 0 {
		return
	}
	discoveryEvery := observe.DiscoveryInterval(resource)
	monitorEvery := observe.MonitorInterval(resource)
	effectiveRenewEvery := discoveryEvery
	if len(resource.Status.LastKnownTopology.Instances) > 0 && monitorEvery < effectiveRenewEvery {
		effectiveRenewEvery = monitorEvery
	}
	if effectiveRenewEvery <= threshold {
		return
	}
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	signature := fmt.Sprintf("%s/%s/%s/%s", ttl, discoveryEvery, monitorEvery, effectiveRenewEvery)
	s.claimIntervalWarningMu.Lock()
	if s.claimIntervalWarningKey == nil {
		s.claimIntervalWarningKey = map[types.NamespacedName]string{}
	}
	if s.claimIntervalWarningKey[key] == signature {
		s.claimIntervalWarningMu.Unlock()
		return
	}
	s.claimIntervalWarningKey[key] = signature
	s.claimIntervalWarningMu.Unlock()
	logging.Error(s.Log.WithValues("namespace", resource.Namespace, "cr", resource.Name), logging.Event{
		Summary: "operator claim renewal at risk",
		Detail:  "Discovery/monitor interval exceeds half the claim TTL, so the claim may be lost to another operator before the next scheduled renewal",
		Attrs: []any{
			"claimTTL", ttl.String(),
			"halfTTL", threshold.String(),
			"effectiveRenewInterval", effectiveRenewEvery.String(),
			"discoveryInterval", discoveryEvery.String(),
			"monitorInterval", monitorEvery.String(),
		},
		Err: fmt.Errorf("operator claim interval exceeds half TTL"),
	})
}

func (s *Scheduler) tick() time.Duration {
	if s.Tick > 0 {
		return s.Tick
	}
	return time.Second
}

// fastModeWindowExpiry returns the later expiry of the open special windows
// so the fast tick keeps running until the last one closes.
func fastModeWindowExpiry(resource *v1alpha1.PgBouncerAurora) *metav1.Time {
	failover := resource.Status.FailoverWindow.ExpiresAt
	blueGreen := resource.Status.BlueGreenWindow.ExpiresAt
	if failover == nil {
		return blueGreen
	}
	if blueGreen == nil || failover.After(blueGreen.Time) {
		return failover
	}
	return blueGreen
}

func schedulerMatchesWatchName(watchName string, name string) bool {
	return matchesWatchNames(watchName, name)
}

func matchesWatchNames(watchNames string, name string) bool {
	watchNames = strings.TrimSpace(watchNames)
	if watchNames == "" || watchNames == "*" {
		return true
	}
	for _, part := range strings.Split(watchNames, ",") {
		watchName := strings.TrimSpace(part)
		if watchName == "*" || watchName == name {
			return true
		}
	}
	return false
}
