// membership.go builds the base reader/writer membership plan (Plan) from one
// observation snapshot and holds the small membership-list utilities (set
// intersection, preservation of previous membership while the missing debounce
// runs) it and the scenario files share. Plan assembles the base and then lets
// each scenario (failover, reader add/delete/fallback, traffic) amend it.
package control

import (
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func membershipContainsAny(values []string, candidates []string) bool {
	if len(values) == 0 || len(candidates) == 0 {
		return false
	}
	candidateSet := domain.StringSet(candidates)
	for _, value := range values {
		if candidateSet[value] {
			return true
		}
	}
	return false
}

func removeMembership(values []string, remove map[string]bool) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !remove[value] {
			out = append(out, value)
		}
	}
	return out
}

func containsString(values []string, needle string) bool {
	for _, value := range values {
		if value == needle {
			return true
		}
	}
	return false
}

func previousMissingMembershipBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, previous []string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	if len(previous) == 0 {
		return nil
	}
	activeMissing := map[string]bool{}
	for _, missing := range missingInstances {
		if missing.InstanceName != "" && !domain.MissingRemovalReady(resource, missing, now) {
			activeMissing[missing.InstanceName] = true
		}
	}
	out := make([]string, 0, len(previous))
	for _, name := range previous {
		if activeMissing[name] {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func previousCurrentMembership(previous []string, current []string) []string {
	if len(previous) == 0 || len(current) == 0 {
		return nil
	}
	currentSet := domain.StringSet(current)
	out := make([]string, 0, len(previous))
	for _, name := range previous {
		if currentSet[name] {
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sameMembership(left []string, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	leftSet := domain.StringSet(left)
	for _, value := range right {
		if !leftSet[value] {
			return false
		}
	}
	return true
}

func sortInstancePlans(items []domain.InstancePlan) {
	sort.Slice(items, func(i, j int) bool {
		return items[i].Name < items[j].Name
	})
}

func instancePlansFromStatus(items []v1alpha1.InstanceStatus) []domain.InstancePlan {
	out := make([]domain.InstancePlan, 0, len(items))
	for _, item := range items {
		if item.InstanceName == "" {
			continue
		}
		plan := domain.InstancePlan{
			InstanceObservation: domain.InstanceObservation{
				Name:             item.InstanceName,
				Endpoint:         item.Endpoint,
				Port:             item.Port,
				Role:             item.Role,
				AvailabilityZone: item.AvailabilityZone,
				DbiResourceId:    item.DbiResourceId,
			},
			ReplacementToken:     item.ReplacementToken,
			Healthy:              item.Healthy,
			ReadOnly:             item.ReadOnly,
			ReadOnlyKnown:        item.ReadOnlyKnown,
			Disabled:             item.Disabled,
			FailureKind:          item.FailureKind,
			Reason:               item.Reason,
			Replicas:             item.DesiredReplicas,
			ReadyReplicas:        item.ReadyReplicas,
			ConsecutiveFailures:  item.ConsecutiveFailures,
			ConsecutiveSuccesses: item.ConsecutiveSuccesses,
		}
		plan.PodsReady = domain.InstanceAllPodsReady(plan)
		out = append(out, plan)
	}
	sortInstancePlans(out)
	return out
}

func filterEnabledInstances(spec v1alpha1.PgBouncerSpec, values []string) []string {
	if len(values) == 0 {
		return nil
	}
	out := make([]string, 0, len(values))
	for _, value := range values {
		if !domain.InstanceDisabled(spec, value) {
			out = append(out, value)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func defaultInt32(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

func previousInstanceStatus(items []v1alpha1.InstanceStatus) map[string]v1alpha1.InstanceStatus {
	out := make(map[string]v1alpha1.InstanceStatus, len(items))
	for _, item := range items {
		if item.InstanceName != "" {
			out[item.InstanceName] = item
		}
	}
	return out
}

func instanceTrafficRecovered(instance domain.InstancePlan) bool {
	return !instance.Disabled && instance.PodsReady && (instance.Healthy || (instance.ProbeObserved && instance.RawHealthy))
}

func readerTrafficEligible(instance domain.InstancePlan, forceNone map[string]bool, forceTrue map[string]bool) bool {
	if forceNone[instance.Name] {
		return false
	}
	if forceTrue != nil && forceTrue[instance.Name] {
		return true
	}
	return instanceTrafficRecovered(instance)
}

// StripPerInstanceWriterMembership empties the plan's per-instance writer
// membership in writer mode: the Writer Service is served exclusively by
// the <cr>-writer pods, so per-instance pods must never carry member-writer.
func StripPerInstanceWriterMembership(plan Output) Output {
	plan.Membership.Writer = nil
	return plan
}

// ActivePlanInstances returns the plan instances that are not disabled — the set
// that carries workloads and agents this pass.
func ActivePlanInstances(instances []domain.InstancePlan) []domain.InstancePlan {
	out := make([]domain.InstancePlan, 0, len(instances))
	for _, instance := range instances {
		if instance.Disabled {
			continue
		}
		out = append(out, instance)
	}
	return out
}

// physicalIdentityChanged reports whether an instance's DbiResourceId changed
// from its previously observed value (both known) — a physically new instance
// reusing the same name.
func physicalIdentityChanged(current, previous string) bool {
	return current != "" && previous != "" && current != previous
}
