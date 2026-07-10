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
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Scheduler is a plain cron: it ticks, decides which CRs are due (or in a
// failover fast lane), and enqueues a reconcile. It runs no discovery/monitor
// work and writes no status — the reconcile pump owns all of that.
type Scheduler struct {
	Client              client.Client
	APIReader           client.Reader
	Events              chan<- event.GenericEvent
	Namespace           string
	WatchName           string
	Tick                time.Duration
	Log                 logr.Logger
	Ownership           *OwnershipManager
	MetadataCompletions *observe.RDSMetadataCompletions

	failoverWindowMu        sync.Mutex
	failoverWindowKeys      map[types.NamespacedName]time.Time
	claimIntervalWarningMu  sync.Mutex
	claimIntervalWarningKey map[types.NamespacedName]string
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
	s.Log.Info("scheduler started",
		"namespace", s.Namespace,
		"watchName", s.WatchName,
		"tick", tick.String(),
		"failoverTick", observe.FailoverRefreshInterval.String(),
	)
	s.logManagedResources(ctx)
	s.enqueueDueReconciles(ctx)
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
		s.Log.Error(err, "scheduler startup list failed")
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
	s.Log.Info("managed CR scheduling started",
		"namespace", s.Namespace,
		"watchName", s.WatchName,
		"count", len(crs),
		"crs", crs,
		"discoveryDue", discoveryDueCount,
		"monitorDue", monitorDueCount,
	)
}

func (s *Scheduler) enqueueDueReconciles(ctx context.Context) {
	if s.Client == nil || strings.TrimSpace(s.Namespace) == "" {
		return
	}
	list := &v1alpha1.PgBouncerAuroraList{}
	if err := s.Client.List(ctx, list, client.InNamespace(s.Namespace)); err != nil {
		s.Log.Error(err, "scheduler list failed")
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
		if domain.FastModeWindowActive(resource, now) {
			s.activateFailoverWindow(key, fastModeWindowExpiry(resource))
			continue
		}
		s.deactivateFailoverWindow(key)
		// One reconcile covers both discovery and monitor: the pump re-gates each
		// internally (DiscoveryFor by DiscoveryMetadataDue, healthFor by MonitorDue).
		if observe.DiscoveryMetadataDue(resource, s.MetadataCompletions, now) ||
			(observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0) {
			s.enqueueReconcile(ctx, key)
		}
	}
}

func (s *Scheduler) enqueueFailoverWindow(ctx context.Context) {
	for _, key := range s.failoverWindowSnapshot() {
		resource := &v1alpha1.PgBouncerAurora{}
		if err := s.getResource(ctx, key, resource); err != nil {
			if client.IgnoreNotFound(err) != nil {
				s.Log.Error(err, "failover fast lane get failed", "namespace", key.Namespace, "cr", key.Name)
			}
			s.deactivateFailoverWindow(key)
			continue
		}
		now := metav1.Now()
		if !schedulerMatchesWatchName(s.WatchName, resource.Name) || !domain.FastModeWindowActive(resource, now) {
			s.deactivateFailoverWindow(key)
			continue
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

func (s *Scheduler) activateFailoverWindow(key types.NamespacedName, expiresAt *metav1.Time) {
	if expiresAt == nil {
		return
	}
	s.failoverWindowMu.Lock()
	defer s.failoverWindowMu.Unlock()
	if s.failoverWindowKeys == nil {
		s.failoverWindowKeys = map[types.NamespacedName]time.Time{}
	}
	previous, existed := s.failoverWindowKeys[key]
	s.failoverWindowKeys[key] = expiresAt.Time
	if !existed && s.Log.GetSink() != nil {
		s.Log.Info("failover window opened: fast refresh until "+expiresAt.UTC().Format("15:04:05Z"),
			"namespace", key.Namespace,
			"cr", key.Name,
		)
		return
	}
	if existed && !previous.Equal(expiresAt.Time) && s.Log.GetSink() != nil {
		s.Log.V(1).Info("failover window deadline updated",
			"namespace", key.Namespace,
			"cr", key.Name,
			"expiresAt", expiresAt.Format(time.RFC3339Nano),
		)
	}
}

func (s *Scheduler) deactivateFailoverWindow(key types.NamespacedName) {
	s.failoverWindowMu.Lock()
	defer s.failoverWindowMu.Unlock()
	if len(s.failoverWindowKeys) == 0 {
		return
	}
	if _, existed := s.failoverWindowKeys[key]; !existed {
		return
	}
	delete(s.failoverWindowKeys, key)
	if s.Log.GetSink() != nil {
		s.Log.Info("failover window closed: normal refresh resumed",
			"namespace", key.Namespace,
			"cr", key.Name,
		)
	}
}

func (s *Scheduler) failoverWindowSnapshot() []types.NamespacedName {
	s.failoverWindowMu.Lock()
	defer s.failoverWindowMu.Unlock()
	if len(s.failoverWindowKeys) == 0 {
		return nil
	}
	now := time.Now()
	keys := make([]types.NamespacedName, 0, len(s.failoverWindowKeys))
	for key, expiresAt := range s.failoverWindowKeys {
		if !expiresAt.After(now) {
			delete(s.failoverWindowKeys, key)
			continue
		}
		keys = append(keys, key)
	}
	return keys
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
		s.Log.Error(fmt.Errorf("reconcile event queue is full"), "reconcile event queue full", "namespace", key.Namespace, "cr", key.Name)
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
	s.Log.Error(fmt.Errorf("operator claim interval exceeds half TTL"), "operator claim may be taken over before the next scheduled renewal",
		"namespace", resource.Namespace,
		"cr", resource.Name,
		"claimTTL", ttl.String(),
		"halfTTL", threshold.String(),
		"effectiveRenewInterval", effectiveRenewEvery.String(),
		"discoveryInterval", discoveryEvery.String(),
		"monitorInterval", monitorEvery.String(),
	)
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
