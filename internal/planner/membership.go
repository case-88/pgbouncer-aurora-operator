package planner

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

func intersectMembership(left []string, right []string) []string {
	if len(left) == 0 || len(right) == 0 {
		return nil
	}
	rightSet := domain.StringSet(right)
	out := make([]string, 0, len(left))
	for _, value := range left {
		if rightSet[value] {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func mergeMembership(base []string, additions []string) []string {
	seen := domain.StringSet(base)
	out := cloneStrings(base)
	for _, value := range additions {
		if !seen[value] {
			out = append(out, value)
			seen[value] = true
		}
	}
	sort.Strings(out)
	return out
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

func cloneStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}
