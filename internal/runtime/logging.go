package runtime

import (
	"fmt"
	"sort"
	"strings"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func logReasonError(reason string) error {
	reason = strings.TrimSpace(logging.Truncate(reason))
	if reason == "" {
		reason = "unknown"
	}
	return fmt.Errorf("%s", reason)
}

// logDiscoveryFailure applies the discovery failure level policy: a transient
// failure before the threshold (or one covered by cached topology) is a V(1)
// trace, while reaching the threshold with no usable topology freezes routing
// and is logged once at Error. This removes the per-tick Error spam that a few
// seconds of failover used to produce.
func logDiscoveryFailure(log logr.Logger, resource *v1alpha1.PgBouncerAurora, discovery domain.DiscoveryResult, discoveryFailed bool) {
	failureCount := nextDiscoveryFailureCount(resource, discoveryFailed)
	threshold := observe.DiscoveryFailureThreshold(resource)
	frozen := !discovery.Trusted && (failureCount >= threshold || len(resource.Status.LastKnownTopology.Instances) == 0)
	switch {
	case frozen:
		logging.Error(log, logging.Event{
			Summary: "topology frozen",
			Detail:  "discovery failed repeatedly up to the threshold, so routing is frozen at the last known-good topology",
			Attrs: []any{
				"failureCount", failureCount,
				"threshold", threshold,
				"reason", logging.Truncate(discovery.Reason),
			},
			Err: logReasonError(discovery.Reason),
		})
	case discovery.Trusted:
		logging.Debug(log, logging.Event{
			Summary: "discovery hiccup",
			Detail:  "a transient discovery failure, but the cached topology is still trustworthy so it is used as-is",
			Attrs: []any{
				"failureCount", failureCount,
				"threshold", threshold,
				"reason", logging.Truncate(discovery.Reason),
			},
		})
	default:
		logging.Debug(log, logging.Event{
			Summary: "discovery failed",
			Detail:  "discovery failed but is still below the threshold, so routing is not frozen yet",
			Attrs: []any{
				"failureCount", failureCount,
				"threshold", threshold,
				"reason", logging.Truncate(discovery.Reason),
			},
		})
	}
}

func nextDiscoveryFailureCount(resource *v1alpha1.PgBouncerAurora, discoveryFailed bool) int32 {
	if resource == nil || !discoveryFailed {
		return 0
	}
	return resource.Status.ConsecutiveDiscoveryFailures + 1
}

func conditionStatusIs(conditions []metav1.Condition, conditionType string, status metav1.ConditionStatus) bool {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Status == status
		}
	}
	return false
}

func planReasonsMessage(plan control.Output) string {
	message := strings.TrimSpace(strings.Join(plan.Reasons, "; "))
	if message == "" {
		message = "plan frozen"
	}
	return message
}

// topologyEventMessage renders a topology apply as a human sentence, e.g.
// "failover: writer pg-poc-0 -> pg-poc-1" or "readers registered: pg-poc-2".
func topologyEventMessage(report topologyEventLog) string {
	switch report.Event {
	case "failover":
		return fmt.Sprintf("failover: writer %s -> %s", report.OldWriter, report.NewWriter)
	case "reader_membership_changed":
		return fmt.Sprintf("readers changed: +%s / -%s",
			strings.Join(report.AddedReaders, ","), strings.Join(report.RemovedReaders, ","))
	case "reader_added":
		return "reader added: " + strings.Join(report.AddedReaders, ",") + ", traffic off until healthy"
	case "reader_removed":
		return "reader deleted: " + strings.Join(report.RemovedReaders, ",")
	default:
		return "membership updated"
	}
}

func topologyEventMessageForPlan(report topologyEventLog, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus) string {
	switch report.Event {
	case "failover":
		// One apply performs both membership moves; say both explicitly.
		if containsMember(plan.Membership.Reader, report.OldWriter) {
			return fmt.Sprintf("failover applied: writer %s registered; old writer %s staged as reader, traffic off until healthy",
				report.NewWriter, report.OldWriter)
		}
		return fmt.Sprintf("failover applied: writer %s registered; old writer %s left topology",
			report.NewWriter, report.OldWriter)
	case "reader_removed":
		deleting := trafficNoneReaders(report.RemovedReaders, plan, missingInstances)
		deletingSet := domain.StringSet(deleting)
		debounced := make([]string, 0, len(report.RemovedReaders))
		for _, name := range report.RemovedReaders {
			if !deletingSet[name] {
				debounced = append(debounced, name)
			}
		}
		parts := make([]string, 0, 2)
		if len(deleting) > 0 {
			parts = append(parts, "reader deleted: "+strings.Join(deleting, ",")+", traffic disabled (found rds instance status: deleting)")
		}
		if len(debounced) > 0 {
			parts = append(parts, "reader deleted: "+strings.Join(debounced, ",")+", traffic disabled (missing past debounce)")
		}
		if len(parts) == 0 {
			return topologyEventMessage(report)
		}
		return strings.Join(parts, "; ")
	default:
		return topologyEventMessage(report)
	}
}

func containsMember(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

// membershipTransitionFields emits only the parts of the membership that
// actually changed, in transition form (writer: a -> b, readers +x/-y), so a
// routine apply line stays short instead of listing eight before/after fields.
func membershipTransitionFields(beforeWriter, afterWriter, beforeReader, afterReader []string) []any {
	fields := make([]any, 0, 4)
	if before, after := formatMemberList(beforeWriter), formatMemberList(afterWriter); before != after {
		fields = append(fields, "writer", memberTransition(before, after))
	}
	readersAdded := formatMemberList(domain.StringSetDiff(afterReader, beforeReader))
	readersRemoved := formatMemberList(domain.StringSetDiff(beforeReader, afterReader))
	if readersAdded != "" {
		fields = append(fields, "readersAdded", readersAdded)
	}
	if readersRemoved != "" {
		fields = append(fields, "readersRemoved", readersRemoved)
	}
	return fields
}

// applyTargetFields renders the plan's target membership. writerMembership is
// the semantic writer identity (pre-strip): the apply projection empties
// Membership.Writer in writer mode, and a log must never read that emptiness
// as "no writer".
func applyTargetFields(plan control.Output, writerMembership []string) []any {
	fields := []any{
		"targetWriter", formatMemberList(writerMembership),
		"targetReaders", formatMemberList(plan.Membership.Reader),
	}
	trafficReaders, waitingReaders := readerTrafficLogSets(plan)
	if len(trafficReaders) > 0 {
		fields = append(fields, "trafficReaders", formatMemberList(trafficReaders))
	}
	if len(waitingReaders) > 0 {
		fields = append(fields, "waitingReaders", formatMemberList(waitingReaders))
	}
	return fields
}

func applyLogMessage(cause string) string {
	switch {
	case strings.HasPrefix(cause, "configmap"+applyReasonMissingSuffix):
		return "configmap created"
	case strings.HasPrefix(cause, "deployment"+applyReasonMissingSuffix):
		return "deployment created"
	case strings.HasPrefix(cause, "service"+applyReasonMissingSuffix):
		return "service created"
	case cause == applyReasonGenerationOrNeverApplied:
		return "spec applied"
	case cause == applyReasonDesiredStateChanged:
		return "routing state applied"
	case cause == applyReasonRemovedInstanceRetentionExpired:
		return "retained instance cleaned up"
	case cause == applyReasonRetiredReaderDetected:
		return "retired reader marked for cleanup"
	case cause == applyReasonRetiredReaderRetentionExpired:
		return "retired reader cleaned up"
	case cause == applyReasonConfigMapUpdated:
		return "config updated"
	case cause == applyReasonDeploymentTemplateUpdated:
		return "deployment templates updated"
	case cause == applyReasonRetainedInstanceDetached:
		return "retained instance detached from traffic"
	case cause == applyReasonStaleRoleServiceExists:
		return "stale service cleaned up"
	case cause == applyReasonServiceUpdated:
		return "services updated"
	case cause == applyReasonPodLabelsUpdated:
		return "pod labels updated"
	default:
		return "apply completed"
	}
}

func applyLogMessageForPlan(resource *v1alpha1.PgBouncerAurora, plan control.Output, cause string, causeDetail string) string {
	switch cause {
	case applyReasonPodLabelsUpdated:
		// Reader traffic open/close is a live Pod-label patch now, not a
		// deployment rollout, so it is reported under the pod-labels cause and
		// without the stale "(deployment rollout)" suffix.
		if enabled := readerTrafficEnabled(resource, plan); len(enabled) > 0 {
			return "reader traffic enabled: " + strings.Join(enabled, ",")
		}
		if disabled := readerTrafficDisabledForLog(resource, plan); len(disabled) > 0 {
			return "reader traffic disabled: " + strings.Join(disabled, ",")
		}
	case applyReasonDeploymentTemplateUpdated:
		if causeDetail != "" {
			return "deployment templates updated: " + causeDetail
		}
	}
	return applyLogMessage(cause)
}

// readerTrafficDisabledForLog mirrors readerTrafficEnabled for the opposite
// transition: readers that were routable in the recorded status but lose
// traffic in this plan.
func readerTrafficDisabledForLog(resource *v1alpha1.PgBouncerAurora, plan control.Output) []string {
	if resource == nil {
		return nil
	}
	previous := map[string]bool{}
	for _, status := range resource.Status.Instances {
		if status.Role == v1alpha1.RoleReader && status.Healthy && status.ReadyReplicas > 0 {
			previous[status.InstanceName] = true
		}
	}
	traffic := trafficIntentSet(plan)
	disabled := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role != v1alpha1.RoleReader || trafficEligibleForService(traffic[instance.Name]) {
			continue
		}
		if previous[instance.Name] {
			disabled = append(disabled, instance.Name)
		}
	}
	sort.Strings(disabled)
	return disabled
}

func readerTrafficLogSets(plan control.Output) ([]string, []string) {
	traffic := trafficIntentSet(plan)
	trafficOn := make([]string, 0)
	waiting := make([]string, 0)
	if plan.ReaderServiceMode == control.ReaderServiceModeFallbackAny {
		for _, instance := range activePlanInstances(plan.Instances) {
			if instance.Name == "" || !trafficEligibleForService(traffic[instance.Name]) {
				continue
			}
			trafficOn = append(trafficOn, instance.Name)
		}
	} else {
		for _, reader := range plan.Membership.Reader {
			if trafficEligibleForService(traffic[reader]) {
				trafficOn = append(trafficOn, reader)
			}
		}
	}
	for _, reader := range plan.Membership.Reader {
		if !trafficEligibleForService(traffic[reader]) {
			waiting = append(waiting, reader)
		}
	}
	sort.Strings(trafficOn)
	sort.Strings(waiting)
	return trafficOn, waiting
}

func readerTrafficEnabled(resource *v1alpha1.PgBouncerAurora, plan control.Output) []string {
	if resource == nil {
		return nil
	}
	previous := map[string]bool{}
	for _, status := range resource.Status.Instances {
		if status.Role == v1alpha1.RoleReader && status.Healthy && status.ReadyReplicas > 0 {
			previous[status.InstanceName] = true
		}
	}
	traffic := trafficIntentSet(plan)
	enabled := make([]string, 0)
	for _, instance := range activePlanInstances(plan.Instances) {
		if instance.Role != v1alpha1.RoleReader || !trafficEligibleForService(traffic[instance.Name]) {
			continue
		}
		if !previous[instance.Name] {
			enabled = append(enabled, instance.Name)
		}
	}
	sort.Strings(enabled)
	return enabled
}

func trafficDetachFields(resource *v1alpha1.PgBouncerAurora, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []any {
	detached := trafficDetachedInstancesAt(resource, plan, missingInstances, now)
	for _, name := range plan.TrafficForceNone {
		if strings.TrimSpace(name) != "" {
			detached[name] = true
		}
	}
	if len(detached) == 0 {
		return nil
	}
	names := make([]string, 0, len(detached))
	details := make([]string, 0, len(detached))
	seen := map[string]bool{}
	threshold := domain.RemoveAfterMissingCount(resource)
	window := domain.RemoveAfterMissingDuration(resource)
	for _, missing := range missingInstances {
		name := strings.TrimSpace(missing.InstanceName)
		if name == "" || !detached[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
		if missing.Reason == v1alpha1.MissingInstanceReasonRDSDeleting {
			details = append(details, fmt.Sprintf("%s:rds-deleting", name))
			continue
		}
		elapsed := "unknown"
		if missing.FirstMissingTime != nil && !now.Time.IsZero() {
			elapsed = now.Sub(missing.FirstMissingTime.Time).String()
		}
		details = append(details, fmt.Sprintf("%s:%d/%d,%s/%s", name, missing.MissingCount, threshold, elapsed, window.String()))
	}
	for name := range detached {
		if !seen[name] {
			names = append(names, name)
			details = append(details, fmt.Sprintf("%s:unknown/%d,unknown/%s", name, threshold, window.String()))
		}
	}
	sort.Strings(names)
	sort.Strings(details)
	return []any{
		"trafficNone", strings.Join(names, ","),
		"trafficNoneCause", trafficNoneCause(detached, missingInstances),
		"trafficNoneDetail", strings.Join(details, ";"),
	}
}

func trafficNoneReaders(readers []string, plan control.Output, missingInstances []v1alpha1.MissingInstanceStatus) []string {
	if len(readers) == 0 {
		return nil
	}
	forceNone := domain.StringSet(plan.TrafficForceNone)
	missingByName := missingInstanceReasonSet(missingInstances)
	out := make([]string, 0, len(readers))
	for _, reader := range readers {
		if !forceNone[reader] && missingByName[reader] != v1alpha1.MissingInstanceReasonRDSDeleting {
			continue
		}
		out = append(out, reader)
	}
	sort.Strings(out)
	return out
}

func trafficNoneCause(detached map[string]bool, missingInstances []v1alpha1.MissingInstanceStatus) string {
	reasons := map[string]bool{}
	for _, missing := range missingInstances {
		if !detached[missing.InstanceName] {
			continue
		}
		if missing.Reason == v1alpha1.MissingInstanceReasonRDSDeleting {
			reasons["rds-deleting"] = true
		}
	}
	if len(reasons) == 0 {
		return trafficDetachCauseMissingThreshold
	}
	if len(reasons) == 1 && reasons["rds-deleting"] {
		return "rds-deleting"
	}
	reasons[trafficDetachCauseMissingThreshold] = true
	out := make([]string, 0, len(reasons))
	for reason := range reasons {
		out = append(out, reason)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

func missingInstanceReasonSet(missingInstances []v1alpha1.MissingInstanceStatus) map[string]string {
	out := map[string]string{}
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || missing.Reason == "" {
			continue
		}
		out[missing.InstanceName] = missing.Reason
	}
	return out
}

func memberTransition(before, after string) string {
	if before == "" {
		before = "none"
	}
	if after == "" {
		after = "none"
	}
	return before + " -> " + after
}

// discoveryTopologyMessage renders a discovery topology change as a human
// sentence: a writer change leads with "failover detected", joined readers and
// readers gone missing follow, and remaining field-level changes come last.
func discoveryTopologyMessage(instances []domain.InstanceObservation, statuses []v1alpha1.InstanceTopologyStatus, writer, reader int) string {
	diff := topologyDiffForLog(instances, statuses)
	current := domain.DiscoveredInstanceSet(instances)
	previousWriter := domain.SingleTopologyWriter(statuses)
	newWriter := domain.SingleDiscoveredWriter(instances)
	failover := previousWriter != "" && newWriter != "" && previousWriter != newWriter
	parts := make([]string, 0, 3)
	if failover {
		msg := fmt.Sprintf("failover detected: writer %s -> %s", previousWriter, newWriter)
		if !current[previousWriter] {
			msg += ", old writer missing from discovery"
		}
		parts = append(parts, msg)
	}
	roleOf := map[string]v1alpha1.Role{}
	for _, instance := range instances {
		roleOf[instance.Name] = instance.Role
	}
	previousRoleOf := map[string]v1alpha1.Role{}
	for _, status := range statuses {
		previousRoleOf[status.InstanceName] = status.Role
	}
	if joined := namesWithRole(diff.Added, roleOf, v1alpha1.RoleReader); len(joined) > 0 {
		parts = append(parts, "reader joined: "+strings.Join(joined, ","))
	}
	if joined := namesWithRole(diff.Added, roleOf, v1alpha1.RoleWriter); len(joined) > 0 && !failover {
		parts = append(parts, "writer joined: "+strings.Join(joined, ","))
	}
	missing := make([]string, 0, len(diff.Removed))
	for _, name := range diff.Removed {
		// The failover sentence already covers the vanished old writer.
		if failover && name == previousWriter {
			continue
		}
		missing = append(missing, name)
	}
	if readers := namesWithRole(missing, previousRoleOf, v1alpha1.RoleReader); len(readers) > 0 {
		parts = append(parts, "reader missing from discovery: "+strings.Join(readers, ","))
	}
	if writers := namesWithRole(missing, previousRoleOf, v1alpha1.RoleWriter); len(writers) > 0 && !failover {
		parts = append(parts, "writer missing from discovery: "+strings.Join(writers, ","))
	}
	changed := make([]string, 0, len(diff.Changed))
	for _, entry := range diff.Changed {
		// Drop the pure role-flip entries that the failover sentence already tells.
		name, detail, _ := strings.Cut(entry, ":")
		if failover && (name == previousWriter || name == newWriter) && strings.HasPrefix(detail, "role=") && !strings.Contains(detail, ",") {
			continue
		}
		changed = append(changed, entry)
	}
	if len(changed) > 0 {
		parts = append(parts, "topology changed: "+strings.Join(changed, "; "))
	}
	if len(parts) == 0 {
		parts = append(parts, "topology changed")
	}
	return fmt.Sprintf("%s (now %dw/%dr)", strings.Join(parts, "; "), writer, reader)
}

func namesWithRole(names []string, roles map[string]v1alpha1.Role, role v1alpha1.Role) []string {
	out := make([]string, 0, len(names))
	for _, name := range names {
		if roles[name] == role {
			out = append(out, name)
		}
	}
	return out
}

func formatMemberList(values []string) string {
	if len(values) == 0 {
		return ""
	}
	out := append([]string(nil), values...)
	sort.Strings(out)
	return strings.Join(out, ",")
}

type topologyLogDiff struct {
	Added   []string
	Removed []string
	Changed []string
}

func topologyDiffForLog(instances []domain.InstanceObservation, statuses []v1alpha1.InstanceTopologyStatus) topologyLogDiff {
	current := make(map[string]domain.InstanceObservation, len(instances))
	previous := make(map[string]v1alpha1.InstanceTopologyStatus, len(statuses))
	for _, instance := range instances {
		if instance.Name == "" {
			continue
		}
		current[instance.Name] = instance
	}
	for _, status := range statuses {
		if status.InstanceName == "" {
			continue
		}
		previous[status.InstanceName] = status
	}
	diff := topologyLogDiff{}
	for name, instance := range current {
		status, ok := previous[name]
		if !ok {
			diff.Added = append(diff.Added, name)
			continue
		}
		if changed := topologyChangeSummary(status, instance); changed != "" {
			diff.Changed = append(diff.Changed, fmt.Sprintf("%s:%s", name, changed))
		}
	}
	for name := range previous {
		if _, ok := current[name]; !ok {
			diff.Removed = append(diff.Removed, name)
		}
	}
	sort.Strings(diff.Added)
	sort.Strings(diff.Removed)
	sort.Strings(diff.Changed)
	return diff
}

func topologyChangeSummary(status v1alpha1.InstanceTopologyStatus, instance domain.InstanceObservation) string {
	changes := make([]string, 0, 5)
	if status.Role != instance.Role {
		changes = append(changes, fmt.Sprintf("role=%s->%s", noneIfEmpty(string(status.Role)), noneIfEmpty(string(instance.Role))))
	}
	if status.Endpoint != instance.Endpoint {
		changes = append(changes, fmt.Sprintf("endpoint=%s->%s", noneIfEmpty(status.Endpoint), noneIfEmpty(instance.Endpoint)))
	}
	if status.Port != instance.Port {
		changes = append(changes, fmt.Sprintf("port=%d->%d", status.Port, instance.Port))
	}
	if status.AvailabilityZone != instance.AvailabilityZone {
		changes = append(changes, fmt.Sprintf("az=%s->%s", noneIfEmpty(status.AvailabilityZone), noneIfEmpty(instance.AvailabilityZone)))
	}
	if status.DbiResourceId != instance.DbiResourceId {
		changes = append(changes, fmt.Sprintf("dbiResourceId=%s->%s", noneIfEmpty(status.DbiResourceId), noneIfEmpty(instance.DbiResourceId)))
	}
	return strings.Join(changes, ",")
}

// healthTransition is one instance's health flip as recorded into status.
type healthTransition struct {
	Name        string
	Healthy     bool
	FailureKind string
	Reason      string
	// Joined marks an instance whose first status record is already healthy
	// (e.g. a rejoined old writer passing the recovery fast path); there is no
	// false->true flip in status, but operators still need the event.
	Joined bool
}

type healthLogDiff struct {
	Healthy        []healthTransition
	ReadyChanged   []string
	FailureChanged []string
}

// logHealthTransitions emits the backend health events for one status write.
// It runs at the status-write points (reconciler updateStatus and the monitor
// job's updateMonitorStatus) so a transition is logged exactly once no matter
// which path records it.
func logHealthTransitions(log logr.Logger, plans []domain.InstancePlan, diff healthLogDiff) {
	effectiveHealthy := observe.CountPlanHealthy(plans)
	effectiveInstances := len(plans)
	for _, transition := range diff.Healthy {
		switch {
		case transition.Healthy && transition.Joined:
			logging.Info(log, logging.Event{
				Summary: "backend became healthy",
				Detail:  fmt.Sprintf("%s joined already healthy from its first status record (healthy %d/%d)", transition.Name, effectiveHealthy, effectiveInstances),
			})
		case transition.Healthy:
			logging.Info(log, logging.Event{
				Summary: "backend recovered",
				Detail:  fmt.Sprintf("%s recovered to healthy (healthy %d/%d)", transition.Name, effectiveHealthy, effectiveInstances),
			})
		default:
			kind := strings.TrimSpace(transition.FailureKind)
			if kind != "" {
				kind = " " + kind
			}
			logging.Info(log, logging.Event{
				Summary: "backend unhealthy",
				Detail:  fmt.Sprintf("%s turned unhealthy%s (healthy %d/%d)", transition.Name, kind, effectiveHealthy, effectiveInstances),
				Attrs:   []any{"reason", logging.Truncate(transition.Reason)},
			})
		}
	}
	for _, changed := range diff.ReadyChanged {
		logging.Debug(log, logging.Event{
			Summary: "backend readiness changed",
			Detail:  "ready replica count changed: " + changed,
		})
	}
	for _, changed := range diff.FailureChanged {
		logging.Debug(log, logging.Event{
			Summary: "backend probe detail changed",
			Detail:  "probe failure detail changed: " + changed,
		})
	}
}

func healthDiffForLog(statuses []v1alpha1.InstanceStatus, plans []domain.InstancePlan) healthLogDiff {
	previous := make(map[string]v1alpha1.InstanceStatus, len(statuses))
	current := make(map[string]domain.InstancePlan, len(plans))
	for _, status := range statuses {
		if status.InstanceName == "" {
			continue
		}
		previous[status.InstanceName] = status
	}
	for _, plan := range plans {
		if plan.Name == "" {
			continue
		}
		current[plan.Name] = plan
	}
	// Instances leaving the set are topology changes and belong to discovery
	// logs. Instances joining are logged here only when they join already
	// healthy — otherwise "traffic off until healthy" from the apply event
	// covers the initial state and the later recovery flip logs normally.
	diff := healthLogDiff{}
	for name, plan := range current {
		status, ok := previous[name]
		if !ok {
			if plan.Healthy {
				diff.Healthy = append(diff.Healthy, healthTransition{Name: name, Healthy: true, Joined: true})
			}
			continue
		}
		if status.Healthy != plan.Healthy {
			diff.Healthy = append(diff.Healthy, healthTransition{
				Name:        name,
				Healthy:     plan.Healthy,
				FailureKind: plan.FailureKind,
				Reason:      plan.Reason,
			})
		}
		if status.ReadyReplicas != plan.ReadyReplicas || status.DesiredReplicas != plan.Replicas {
			diff.ReadyChanged = append(diff.ReadyChanged, fmt.Sprintf("%s:ready=%d/%d->%d/%d", name, status.ReadyReplicas, status.DesiredReplicas, plan.ReadyReplicas, plan.Replicas))
		}
		if status.FailureKind != plan.FailureKind {
			diff.FailureChanged = append(diff.FailureChanged, fmt.Sprintf("%s:failureKind=%s->%s", name, noneIfEmpty(status.FailureKind), noneIfEmpty(plan.FailureKind)))
		}
	}
	sort.Slice(diff.Healthy, func(i, j int) bool { return diff.Healthy[i].Name < diff.Healthy[j].Name })
	sort.Strings(diff.ReadyChanged)
	sort.Strings(diff.FailureChanged)
	return diff
}

// fallbackTransitionMessage renders the reader fallback state flip recorded
// into status.ServiceSummary, or "" when nothing flipped. writerMembership is
// the semantic writer identity (pre-strip), never the apply-only projection —
// in writer mode Membership.Writer is deliberately empty and would print the
// misleading "writer none" while <cr>-writer is the actual fallback target.
func fallbackTransitionMessage(before bool, after bool, plan control.Output, writerMembership []string) string {
	if before == after {
		return ""
	}
	if after {
		return "reader fallback started: reader service now routes to writer " + noneIfEmpty(formatMemberList(writerMembership))
	}
	trafficOn, _ := readerTrafficLogSets(plan)
	return "reader fallback ended: reader traffic restored to " + noneIfEmpty(formatMemberList(trafficOn))
}

// noneIfEmpty renders an empty transition side as "none" so a log never shows a
// dangling "field=->value" or "field=value->".
func noneIfEmpty(s string) string {
	if strings.TrimSpace(s) == "" {
		return "none"
	}
	return s
}
