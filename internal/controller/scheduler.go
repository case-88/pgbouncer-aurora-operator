package controller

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
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

type Scheduler struct {
	Client              client.Client
	APIReader           client.Reader
	Discovery           observe.Discovery
	Monitor             observe.Monitor
	Events              chan<- event.GenericEvent
	RDSMetadataRequests chan<- RDSMetadataRefreshRequest
	Namespace           string
	WatchName           string
	Tick                time.Duration
	Log                 logr.Logger
	Ownership           *OwnershipManager
	MetadataCompletions *observe.RDSMetadataCompletions

	inFlightMu              sync.Mutex
	inFlight                map[string]struct{}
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
		s.Log = ctrl.Log.WithName("scheduler")
	}
	s.inFlight = map[string]struct{}{}
	s.Log.Info("scheduler started",
		"namespace", s.Namespace,
		"watchName", s.WatchName,
		"tick", tick.String(),
		"failoverTick", observe.FailoverRefreshInterval.String(),
	)
	s.logManagedResources(ctx)
	s.enqueueDueJobs(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.enqueueDueJobs(ctx)
		case <-failoverTicker.C:
			s.enqueueFailoverWindow(ctx)
		}
	}
}

func (s *Scheduler) enqueueDue(ctx context.Context) {
	s.enqueueDueJobs(ctx)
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

func (s *Scheduler) enqueueDueJobs(ctx context.Context) {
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
		if observe.DiscoveryMetadataDue(resource, s.MetadataCompletions, now) {
			s.enqueueJob(ctx, "discovery", key, s.runDiscoveryJob)
		}
		if observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0 {
			s.enqueueJob(ctx, "monitor", key, s.runMonitorJob)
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
		if observe.DiscoveryDue(resource, now) {
			s.enqueueJob(ctx, "discovery", key, s.runDiscoveryJob)
		}
		if observe.MonitorDue(resource, now) && len(resource.Status.LastKnownTopology.Instances) > 0 {
			s.enqueueJob(ctx, "monitor", key, s.runMonitorJob)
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

func (s *Scheduler) syncFailoverWindowKey(ctx context.Context, key types.NamespacedName) {
	resource := &v1alpha1.PgBouncerAurora{}
	if err := s.getResource(ctx, key, resource); err != nil {
		s.deactivateFailoverWindow(key)
		return
	}
	if domain.FailoverWindowActive(resource, metav1.Now()) {
		s.activateFailoverWindow(key, resource.Status.FailoverWindow.ExpiresAt)
		return
	}
	s.deactivateFailoverWindow(key)
}

func (s *Scheduler) enqueueJob(ctx context.Context, kind string, key types.NamespacedName, run func(context.Context, types.NamespacedName)) {
	if !s.markInFlight(kind, key) {
		return
	}
	ctrl.Log.WithName(kind).V(1).Info("scheduled", "namespace", key.Namespace, "cr", key.Name)
	go func() {
		defer s.clearInFlight(kind, key)
		if ctx.Err() != nil {
			return
		}
		run(ctx, key)
	}()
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

func (s *Scheduler) runDiscoveryJob(ctx context.Context, key types.NamespacedName) {
	log := ctrl.Log.WithName("discovery").WithValues("namespace", key.Namespace, "cr", key.Name)
	startedAt := time.Now()
	if s.Discovery == nil {
		log.Info("discovery skipped: provider not configured")
		return
	}
	resource := &v1alpha1.PgBouncerAurora{}
	if err := s.getResource(ctx, key, resource); err != nil {
		if client.IgnoreNotFound(err) != nil {
			log.Error(err, "discovery get failed")
		}
		return
	}
	if !schedulerMatchesWatchName(s.WatchName, resource.Name) || !observe.DiscoveryMetadataDue(resource, s.MetadataCompletions, metav1.Now()) {
		return
	}
	now := metav1.Now()
	claimed, err := s.claimOrSkip(ctx, resource, now, log)
	if err != nil {
		log.Error(err, "discovery claim check failed")
		return
	}
	if !claimed {
		return
	}
	discovery, _, discoveryFailed, err := s.observer().DiscoveryFor(logr.NewContext(ctx, log), resource, now)
	if err != nil {
		discovery = domain.DiscoveryResult{Trusted: false, Reason: fmt.Sprintf("discovery errored: %v", err)}
		discoveryFailed = true
	}
	missing := topology.MissingInstancesFor(resource, discovery, true, now)
	if err := s.updateDiscoveryStatus(ctx, resource, discovery, missing, discoveryFailed, now); err != nil {
		log.Error(err, "discovery status update failed")
		return
	}
	s.syncFailoverWindowKey(ctx, key)
	if discoveryFailed {
		logDiscoveryFailure(log, resource, discovery, discoveryFailed)
	}
	if discovery.Trusted && topologyChanged(discovery.Instances, resource.Status.LastKnownTopology.Instances) {
		writer := domain.CountDiscoveredRole(discovery.Instances, domain.RoleWriter)
		reader := domain.CountDiscoveredRole(discovery.Instances, domain.RoleReader)
		log.Info(discoveryTopologyMessage(discovery.Instances, resource.Status.LastKnownTopology.Instances, writer, reader),
			"instances", len(discovery.Instances),
			"writer", writer,
			"reader", reader,
		)
		requestRDSMetadataRefresh(s.RDSMetadataRequests, resource, discovery, resource.Status.LastKnownTopology.Instances, log)
	}
	log.V(1).Info("discovery completed",
		"duration", logging.FormatSeconds(time.Since(startedAt)),
		"trusted", discovery.Trusted,
		"failed", discoveryFailed,
		"reason", logging.Truncate(discovery.Reason),
		"instances", len(discovery.Instances),
		"writer", domain.CountDiscoveredRole(discovery.Instances, domain.RoleWriter),
		"reader", domain.CountDiscoveredRole(discovery.Instances, domain.RoleReader),
	)
	s.enqueueReconcile(ctx, key)
}

func (s *Scheduler) runMonitorJob(ctx context.Context, key types.NamespacedName) {
	log := ctrl.Log.WithName("monitor").WithValues("namespace", key.Namespace, "cr", key.Name)
	startedAt := time.Now()
	if s.Monitor == nil {
		log.V(1).Info("monitor skipped: provider not configured")
		return
	}
	resource := &v1alpha1.PgBouncerAurora{}
	if err := s.getResource(ctx, key, resource); err != nil {
		if client.IgnoreNotFound(err) != nil {
			log.Error(err, "monitor get failed")
		}
		return
	}
	if !schedulerMatchesWatchName(s.WatchName, resource.Name) || !observe.MonitorDue(resource, metav1.Now()) {
		return
	}
	discovery := observe.CachedDiscovery(resource)
	if !discovery.Trusted {
		return
	}
	now := metav1.Now()
	claimed, err := s.claimOrSkip(ctx, resource, now, log)
	if err != nil {
		log.Error(err, "monitor claim check failed")
		return
	}
	if !claimed {
		return
	}
	health, err := s.Monitor.Check(ctx, resource, monitorDiscoveryInstances(resource, discovery, now))
	monitorErr := ""
	if err != nil {
		health = observe.HealthFromStatus(resource.Status.Instances)
		monitorErr = err.Error()
	}
	plan := topology.Plan(topology.Input{
		Resource:         resource,
		DiscoveryTrusted: discovery.Trusted,
		Discovered:       discovery.Instances,
		Health:           health,
		CachedHealth:     err != nil,
		MissingInstances: domain.CloneMissingInstances(resource.Status.MissingInstances),
		RDSMetadataFresh: discovery.RDSMetadataFresh,
		RDSMetadata:      discovery.RDSMetadata,
		Now:              now,
	})
	if err := s.updateMonitorStatus(ctx, log, resource, discovery, plan, monitorErr, now); err != nil {
		log.Error(err, "monitor status update failed")
		return
	}
	s.syncFailoverWindowKey(ctx, key)
	rawHealthy := observe.CountHealthy(health)
	rawUnhealthy := observe.CountUnhealthy(health)
	effectiveHealthy := observe.CountPlanHealthy(plan.Instances)
	effectiveUnhealthy := observe.CountPlanUnhealthy(plan.Instances)
	if monitorErr != "" {
		// A probe failure falls back to cached health and self-heals on the
		// next tick, so it is a trace, not an Error.
		log.V(1).Info("monitor probe failed; using cached health",
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(health),
			"reason", logging.Truncate(monitorErr),
		)
	}
	if monitorErr == "" && rawUnhealthy > 0 {
		log.V(1).Info("monitor probed unhealthy backends",
			"probedHealthy", rawHealthy,
			"probedUnhealthy", rawUnhealthy,
			"instances", len(health),
		)
	}
	log.V(1).Info("monitor completed",
		"duration", logging.FormatSeconds(time.Since(startedAt)),
		"reason", logging.Truncate(monitorErr),
		"probedHealthy", rawHealthy,
		"probedUnhealthy", rawUnhealthy,
		"healthy", effectiveHealthy,
		"unhealthy", effectiveUnhealthy,
		"instances", len(health),
	)
	s.enqueueReconcile(ctx, key)
}

// mutateStatusWithRetry is the shared write skeleton for the scheduled jobs'
// partial status projections: re-read fresh, verify claim ownership, apply the
// caller's mutation (which returns false to skip, e.g. on a staleness guard),
// and only issue the update when the status actually changed. Each job still
// owns which slice of status it writes.
func (s *Scheduler) mutateStatusWithRetry(ctx context.Context, key types.NamespacedName, now metav1.Time, mutate func(fresh *v1alpha1.PgBouncerAurora) bool) (bool, error) {
	updated := false
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		updated = false
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := s.getResource(ctx, key, fresh); err != nil {
			return err
		}
		if err := s.ensureClaimOwner(ctx, fresh, now); err != nil {
			if IsNotClaimOwner(err) {
				return nil
			}
			return err
		}
		beforeStatus := domain.HashObject(fresh.Status)
		if !mutate(fresh) {
			return nil
		}
		if beforeStatus == domain.HashObject(fresh.Status) {
			return nil
		}
		updated = true
		return s.Client.Status().Update(ctx, fresh)
	})
	return updated, err
}

func (s *Scheduler) updateDiscoveryStatus(ctx context.Context, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, missing []v1alpha1.MissingInstanceStatus, discoveryFailed bool, now metav1.Time) error {
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	_, err := s.mutateStatusWithRetry(ctx, key, now, func(fresh *v1alpha1.PgBouncerAurora) bool {
		// A newer discovery pass already recorded its result; do not go backwards.
		if fresh.Status.LastDiscoveryTime != nil && fresh.Status.LastDiscoveryTime.After(now.Time) {
			return false
		}
		fresh.Status.LastDiscoveryTime = &now
		if discoveryFailed {
			fresh.Status.ConsecutiveDiscoveryFailures++
		} else {
			fresh.Status.ConsecutiveDiscoveryFailures = 0
		}
		if discovery.Trusted {
			fresh.Status.LastKnownTopology.Instances = topologyStatus(discovery.Instances)
			fresh.Status.MissingInstances = missing
			fresh.Status.TopologyHash = domain.HashObject(fresh.Status.LastKnownTopology.Instances)
		}
		fresh.Status.FailoverWindow = topology.FailoverWindowStatus(fresh.Status.FailoverWindow, fresh, discovery, topology.Output{}, now)
		fresh.Status.Conditions = discoveryOnlyConditions(fresh.Status.Conditions, discovery, discoveryFailed, now)
		return true
	})
	return err
}

func (s *Scheduler) updateMonitorStatus(ctx context.Context, log logr.Logger, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, plan topology.Output, monitorErr string, now metav1.Time) error {
	key := types.NamespacedName{Name: resource.Name, Namespace: resource.Namespace}
	monitorTopologyHash := domain.HashObject(topologyStatus(discovery.Instances))
	var healthDiff healthLogDiff
	var fallbackMessage string
	updated, err := s.mutateStatusWithRetry(ctx, key, now, func(fresh *v1alpha1.PgBouncerAurora) bool {
		// A newer monitor pass already recorded its result; do not go backwards.
		if fresh.Status.LastMonitorTime != nil && fresh.Status.LastMonitorTime.After(now.Time) {
			return false
		}
		// Health was probed against a different topology than the one recorded in
		// status; discard it rather than mixing snapshots.
		if fresh.Status.TopologyHash != "" && monitorTopologyHash != "" && fresh.Status.TopologyHash != monitorTopologyHash {
			return false
		}
		// Diff against the status being replaced so the transition is logged by
		// whichever write actually records it, exactly once.
		healthDiff = healthDiffForLog(fresh.Status.Instances, plan.Instances)
		fallbackBefore := fresh.Status.ServiceSummary.Reader.FallbackFromWriter
		previousConditions := fresh.Status.Conditions
		fresh.Status.LastMonitorTime = &now
		fresh.Status.Instances = instanceStatus(plan.Instances)
		fresh.Status.ServiceSummary = serviceSummaryStatus(fresh, plan)
		fallbackMessage = fallbackTransitionMessage(fallbackBefore, fresh.Status.ServiceSummary.Reader.FallbackFromWriter, plan)
		fresh.Status.FailoverWindow = topology.FailoverWindowStatus(fresh.Status.FailoverWindow, fresh, discovery, plan, now)
		fresh.Status.Conditions = conditionsFor(fresh, previousConditions, discovery, plan, monitorErr, now)
		return true
	})
	if err == nil && updated {
		logHealthTransitions(log, plan.Instances, healthDiff)
		if fallbackMessage != "" {
			log.Info(fallbackMessage)
		}
	}
	return err
}

// observer builds the observation facade over the scheduler's discovery
// dependency, so the scheduled discovery job reuses the same freshness gate and
// failure-threshold logic as the reconcile pump instead of reimplementing it.
func (s *Scheduler) observer() *observe.Observer {
	return &observe.Observer{
		Client:              s.Client,
		Discovery:           s.Discovery,
		Monitor:             s.Monitor,
		MetadataCompletions: s.MetadataCompletions,
	}
}

func (s *Scheduler) getResource(ctx context.Context, key types.NamespacedName, resource *v1alpha1.PgBouncerAurora) error {
	if s.APIReader != nil {
		return s.APIReader.Get(ctx, key, resource)
	}
	return s.Client.Get(ctx, key, resource)
}

func (s *Scheduler) claimOrSkip(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time, log logr.Logger) (bool, error) {
	return claimOrSkipWithLog(ctx, s.Ownership, resource, now, log, "scheduled job skipped: resource claimed by another operator")
}

func (s *Scheduler) ensureClaimOwner(ctx context.Context, resource *v1alpha1.PgBouncerAurora, now metav1.Time) error {
	if s.Ownership == nil || !s.Ownership.Enabled() {
		return nil
	}
	return s.Ownership.EnsureOwner(ctx, resource, now)
}

func (s *Scheduler) markInFlight(kind string, key types.NamespacedName) bool {
	s.inFlightMu.Lock()
	defer s.inFlightMu.Unlock()
	if s.inFlight == nil {
		s.inFlight = map[string]struct{}{}
	}
	id := inFlightID(kind, key)
	if _, ok := s.inFlight[id]; ok {
		return false
	}
	s.inFlight[id] = struct{}{}
	return true
}

func (s *Scheduler) clearInFlight(kind string, key types.NamespacedName) {
	s.inFlightMu.Lock()
	defer s.inFlightMu.Unlock()
	delete(s.inFlight, inFlightID(kind, key))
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

func inFlightID(kind string, key types.NamespacedName) string {
	return kind + ":" + key.String()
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

func discoveryOnlyConditions(previous []metav1.Condition, discovery domain.DiscoveryResult, discoveryFailed bool, now metav1.Time) []metav1.Condition {
	status := metav1.ConditionFalse
	reason := "DiscoveryUntrusted"
	if discovery.Trusted {
		status = metav1.ConditionTrue
		reason = "DiscoveryTrusted"
	}
	if discoveryFailed && !discovery.Trusted {
		reason = "DiscoveryFailed"
	}
	out := append([]metav1.Condition{}, previous...)
	condition := conditionWithTransition(previous, "DiscoveryTrusted", status, reason, discovery.Reason, now)
	replaced := false
	for i := range out {
		if out[i].Type == condition.Type {
			out[i] = condition
			replaced = true
			break
		}
	}
	if !replaced {
		out = append(out, condition)
	}
	return out
}
