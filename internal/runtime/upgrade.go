// Cron and startup authorization for agent upgrade campaigns.
package runtime

import (
	"context"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

type upgradeLifecycle uint8

const (
	upgradeLifecycleInitializing upgradeLifecycle = iota
	upgradeLifecycleRunning
)

// upgradeSchedule caches cron parsing and the next occurrence. A nil schedule
// records an invalid expression so a one-second scheduler tick never retries
// parsing it; changing the expression creates a new entry.
type upgradeSchedule struct {
	expression string
	schedule   cron.Schedule
	next       time.Time
}

// initializeUpgradeLifecycle moves the leader process from Initializing to
// Running after checking every initial CR once. A CR without upgradeWindow
// receives Startup campaign authority; a windowed CR receives StartupCheck
// only, so it can report image drift/contract safety without changing an
// existing Deployment before its first cron occurrence. CRs added later do
// not get a synthetic startup.
func (s *Scheduler) initializeUpgradeLifecycle(ctx context.Context, crs []v1alpha1.PgBouncerAurora, _ time.Time) {
	s.mu.Lock()
	if s.lifecycle != upgradeLifecycleInitializing {
		s.mu.Unlock()
		return
	}
	if len(crs) == 0 {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	manager := s.observeManagerSelf(ctx)
	if !manager.CanAuthorizeUpgrade() {
		// Keep Initializing so the next fixed tick retries only this local
		// self-readiness check. No CR event can turn into an authorization.
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifecycle != upgradeLifecycleInitializing {
		return
	}
	if s.upgradeTriggers == nil {
		s.upgradeTriggers = map[types.NamespacedName]observe.UpgradeTrigger{}
	}
	for i := range crs {
		cr := &crs[i]
		kind := observe.UpgradeTriggerStartup
		if strings.TrimSpace(cr.Spec.Agent.UpgradeWindow) != "" {
			kind = observe.UpgradeTriggerStartupCheck
		}
		s.putUpgradeTriggerLocked(types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}, observe.UpgradeTrigger{
			Kind:    kind,
			Manager: manager,
		})
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
			Source:  logging.SourceUpgrade,
			Summary: "startup authorization recorded",
			Detail:  "The leader granted this CR its one startup authorization; a windowed CR gets a check only and waits for cron.",
			Attrs:   []any{"kind", string(kind)},
			Debug:   true,
		}})
	}
	s.lifecycle = upgradeLifecycleRunning
	logging.Emit(log.FromContext(ctx), []logging.Event{{
		Source:  logging.SourceUpgrade,
		Summary: "lifecycle running",
		Detail:  "Every initial CR received its startup authorization; only cron occurrences authorize campaigns from here.",
		Attrs:   []any{"initialCRs", len(crs)},
	}})
}

func (s *Scheduler) observeManagerSelf(ctx context.Context) observe.ManagerSelfObservation {
	if s.ManagerSelf == nil {
		return observe.ManagerSelfObservation{Observed: true, Err: "manager self observer is not configured"}
	}
	return s.ManagerSelf.ObserveSelf(ctx)
}

// enqueueCronUpgradeTriggers records one Cron authorization for each elapsed
// schedule occurrence. Registration starts from schedule.Next(now), so a
// newly seen CR never replays the current cron minute. A late tick coalesces
// missed occurrences into one authorization rather than replaying a burst.
func (s *Scheduler) enqueueCronUpgradeTriggers(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) {
	due := s.calculateCronUpgradeTriggers(ctx, crs, now)
	if len(due) == 0 {
		return
	}
	s.authorizeCronUpgradeTriggers(ctx, due, now)
}

// calculateCronUpgradeTriggers parses and advances the per-CR cron cursor.
// It returns due CRs without creating a runtime trigger or enqueue event.
func (s *Scheduler) calculateCronUpgradeTriggers(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) []v1alpha1.PgBouncerAurora {
	s.mu.Lock()
	if s.lifecycle != upgradeLifecycleRunning {
		s.mu.Unlock()
		return nil
	}
	if s.upgradeSchedules == nil {
		s.upgradeSchedules = map[types.NamespacedName]upgradeSchedule{}
	}
	if s.upgradeTriggers == nil {
		s.upgradeTriggers = map[types.NamespacedName]observe.UpgradeTrigger{}
	}

	seen := make(map[types.NamespacedName]bool, len(crs))
	due := make([]v1alpha1.PgBouncerAurora, 0)
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		seen[key] = true
		expression := strings.TrimSpace(cr.Spec.Agent.UpgradeWindow)
		if cr.Spec.Agent.UpgradePolicy == v1alpha1.AgentUpgradeNone || expression == "" {
			delete(s.upgradeSchedules, key)
			continue
		}

		entry, exists := s.upgradeSchedules[key]
		if !exists || entry.expression != expression {
			schedule, err := cron.ParseStandard(expression)
			if err != nil {
				// Admission accepts a string; runtime parsing failure must never
				// turn into an implicit rollout. Cache the failure until spec
				// changes instead of doing work every tick.
				s.upgradeSchedules[key] = upgradeSchedule{expression: expression}
				logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
					Source:  logging.SourceUpgrade,
					Summary: "schedule invalid",
					Detail:  "The upgradeWindow expression did not parse; no cron authorization will fire until the spec changes.",
					Attrs:   []any{"window", expression},
					Err:     err,
				}})
				continue
			}
			nextFire := schedule.Next(now)
			s.upgradeSchedules[key] = upgradeSchedule{
				expression: expression,
				schedule:   schedule,
				next:       nextFire,
			}
			logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
				Source:  logging.SourceUpgrade,
				Summary: "schedule registered",
				Detail:  "The upgradeWindow cron parsed; campaign authorizations fire on its occurrences.",
				Attrs:   []any{"window", expression, "nextFire", nextFire.Format(time.RFC3339)},
			}})
			continue
		}
		if entry.schedule == nil || now.Before(entry.next) {
			continue
		}
		due = append(due, *cr.DeepCopy())
		entry.next = entry.schedule.Next(now)
		s.upgradeSchedules[key] = entry
	}
	for key := range s.upgradeSchedules {
		if !seen[key] {
			delete(s.upgradeSchedules, key)
			delete(s.upgradeTriggers, key)
		}
	}
	s.mu.Unlock()
	return due
}

// authorizeCronUpgradeTriggers turns due occurrences into one-shot runtime
// authority after the leader self-readiness gate passes.
func (s *Scheduler) authorizeCronUpgradeTriggers(ctx context.Context, due []v1alpha1.PgBouncerAurora, now time.Time) {
	manager := s.observeManagerSelf(ctx)
	if !manager.CanAuthorizeUpgrade() {
		// The occurrence is deliberately not replayed later from an ordinary
		// reconcile. The next cron occurrence gets a fresh authorization.
		return
	}
	events := s.channel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifecycle != upgradeLifecycleRunning {
		return
	}
	if s.lastEnqueue == nil {
		s.lastEnqueue = map[types.NamespacedName]time.Time{}
	}
	for i := range due {
		cr := &due[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if _, exists := s.upgradeTriggers[key]; exists {
			continue
		}
		s.putUpgradeTriggerLocked(key, observe.UpgradeTrigger{
			Kind:    observe.UpgradeTriggerCron,
			Manager: manager,
		})
		logging.Emit(log.FromContext(ctx).WithValues("cr", cr.Name), []logging.Event{{
			Source:  logging.SourceUpgrade,
			Summary: "cron authorized",
			Detail:  "An upgradeWindow occurrence elapsed; one campaign authorization was recorded for the next reconcile.",
			Attrs:   []any{"window", strings.TrimSpace(cr.Spec.Agent.UpgradeWindow)},
		}})
		// A cron occurrence is an explicit campaign authority, so it must
		// wake reconcile now rather than waiting for the unrelated discovery
		// due window. Record the enqueue to suppress the same tick's normal
		// due event; a full channel leaves the trigger pending for that path.
		select {
		case events <- event.GenericEvent{Object: cr}:
			s.lastEnqueue[key] = now
		default:
		}
	}
}

// TakeUpgradeTrigger transfers a one-shot authorization into the Snapshot.
// Consuming before control is deliberately fail-closed: a failed reconcile can
// defer an upgrade until the next explicit cron occurrence, but can never make
// an ordinary reconcile start one later.
func (s *Scheduler) TakeUpgradeTrigger(key types.NamespacedName) observe.UpgradeTrigger {
	s.mu.Lock()
	defer s.mu.Unlock()
	trigger := s.upgradeTriggers[key]
	delete(s.upgradeTriggers, key)
	return trigger
}

func (s *Scheduler) putUpgradeTriggerLocked(key types.NamespacedName, trigger observe.UpgradeTrigger) {
	if _, exists := s.upgradeTriggers[key]; !exists {
		s.upgradeTriggers[key] = trigger
	}
}
