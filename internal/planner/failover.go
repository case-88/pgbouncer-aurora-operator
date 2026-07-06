// failover.go decides the writer-transition desired state: keep exactly one
// writer, stage the old writer as a reader (traffic stays closed until it
// earns it back through health), and force the transition even when the old
// writer is temporarily missing from discovery.
package planner

import (
	"sort"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func singleTopologyWriter(instances []v1alpha1.InstanceTopologyStatus) string {
	writer := ""
	for _, instance := range instances {
		if instance.Role != v1alpha1.RoleWriter {
			continue
		}
		if writer != "" {
			return ""
		}
		writer = instance.InstanceName
	}
	return writer
}

func stabilizeWriterMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(out.Membership.Writer) == 1 {
		return
	}
	if len(out.Membership.Writer) > 1 {
		previous := previousCurrentMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
		if len(previous) == 1 {
			out.Membership.Writer = previous
			out.Reasons = append(out.Reasons, "writer membership preserved")
			return
		}
		out.Membership.Writer = nil
		out.Reasons = append(out.Reasons, "writer membership ambiguous")
		return
	}
	previous := previousMissingWriterBeforeRemoveThreshold(resource, missingInstances, now)
	if len(previous) > 0 {
		out.Membership.Writer = previous
		out.Reasons = append(out.Reasons, "writer membership preserved")
		return
	}
}

func previousMissingWriterBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now))
}

func preserveWriterTransitionReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, discoveredWriter string, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if resource == nil || out == nil || len(resource.Status.LastAppliedMembership.Writer) == 0 {
		return
	}
	transitionWriters := domain.StringSet(resource.Status.LastAppliedMembership.Writer)
	writerTransition := len(out.Membership.Writer) > 0 && !sameMembership(resource.Status.LastAppliedMembership.Writer, out.Membership.Writer)
	for _, name := range out.Membership.Writer {
		transitionWriters[name] = true
	}
	previousTopologyWriter := singleTopologyWriter(resource.Status.LastKnownTopology.Instances)
	if previousTopologyWriter != "" && discoveredWriter != "" && previousTopologyWriter != discoveredWriter && transitionWriters[previousTopologyWriter] {
		writerTransition = true
	}
	if domain.FailoverWindowActive(resource, now) && transitionWriters[resource.Status.FailoverWindow.NewWriter] {
		writerTransition = true
	}
	if domain.FailoverWindowActive(resource, now) {
		oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
		newWriter := strings.TrimSpace(resource.Status.FailoverWindow.NewWriter)
		if oldWriter != "" {
			transitionWriters[oldWriter] = true
			writerTransition = true
		}
		if newWriter != "" {
			transitionWriters[newWriter] = true
			writerTransition = true
		}
	}
	if !writerTransition {
		return
	}
	reader := domain.StringSet(out.Membership.Reader)
	changed := false
	for _, name := range writerTransitionMissingReaders(resource, missingInstances, now) {
		if name == "" || domain.InstanceDisabled(resource.Spec.PgBouncer, name) {
			continue
		}
		if !reader[name] {
			out.Membership.Reader = append(out.Membership.Reader, name)
			reader[name] = true
			changed = true
		}
	}
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !transitionWriters[instance.Name] {
			continue
		}
		if !reader[instance.Name] {
			out.Membership.Reader = append(out.Membership.Reader, instance.Name)
			reader[instance.Name] = true
			changed = true
		}
	}
	if !changed {
		return
	}
	sort.Strings(out.Membership.Reader)
	out.Reasons = append(out.Reasons, "reader membership preserved for writer transition")
}

func writerTransitionMissingReaders(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	out := previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Writer, missingInstances, now)
	if !domain.FailoverWindowActive(resource, now) {
		return out
	}
	oldWriter := strings.TrimSpace(resource.Status.FailoverWindow.OldWriter)
	if oldWriter == "" || containsString(out, oldWriter) {
		return out
	}
	for _, missing := range missingInstances {
		if missing.InstanceName == oldWriter && !domain.MissingRetentionExpired(resource, missing, now) {
			return append(out, oldWriter)
		}
	}
	return out
}

// failoverWindowProtectsMissingWriter shields the old writer from removal
// bookkeeping while its failover window is open, even if it has gone missing
// from discovery: during the window the old writer may still recover and rejoin
// as a reader, so it must not be detached or deleted early.
func failoverWindowProtectsMissingWriter(resource *v1alpha1.PgBouncerAurora, missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	return resource != nil &&
		!now.Time.IsZero() &&
		missing.InstanceName != "" &&
		missing.InstanceName == resource.Status.FailoverWindow.OldWriter &&
		resource.Status.FailoverWindow.ExpiresAt != nil &&
		resource.Status.FailoverWindow.ExpiresAt.After(now.Time) &&
		!domain.RemovedInstanceReadyForDelete(resource, missing, now)
}
