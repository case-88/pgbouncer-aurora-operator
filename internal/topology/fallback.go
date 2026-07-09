// reader_fallback.go decides when the Reader Service falls back to routing
// through the writer (member-any selector): fallback turns on when no reader
// is actually routable, stays pinned for the whole failover window, and turns
// off only once a real routable reader exists.
package topology

import (
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func stabilizeReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, cachedHealth bool, now metav1.Time) {
	if domain.FailoverWindowActive(resource, now) && readerFallbackActiveInStatus(resource) && !out.ReaderFallbackSuppressed && len(out.Membership.Writer) > 0 {
		enableReaderFallback(out, "reader fallback carried: failover window")
	}
	if cachedHealth {
		if !out.ReaderFallbackSuppressed && len(out.Membership.Writer) > 0 && !cachedConfirmedReaderAvailable(out) {
			if readerFallbackActiveInStatus(resource) {
				enableReaderFallback(out, "reader fallback carried: cached health")
			} else if cachedConfirmedReaderFallbackRequired(resource, out) {
				enableReaderFallback(out, "reader fallback to writer: cached confirmed unhealthy reader")
			} else if hasTrafficSuppressedReader(out) {
				enableReaderFallback(out, "reader fallback to writer: traffic-suppressed reader")
			}
		}
	} else if confirmedReaderFallbackRequired(out) {
		if out.ReaderFallbackSuppressed {
			out.Reasons = append(out.Reasons, "reader fallback suppressed: "+out.ReaderFallbackSuppressedReason)
			return
		}
		if len(out.Membership.Writer) > 0 {
			enableReaderFallback(out, "reader fallback to writer: no confirmed reader")
			return
		}
	}
	if cachedHealth {
		return
	}
	if len(out.Membership.Reader) > 0 {
		return
	}
	if out.ReaderFallbackSuppressed {
		out.Reasons = append(out.Reasons, "reader fallback suppressed: "+out.ReaderFallbackSuppressedReason)
		return
	}
	if len(out.Membership.Writer) > 0 {
		enableReaderFallback(out, "reader fallback to writer")
		return
	}
	previous := previousMissingReaderBeforeRemoveThreshold(resource, missingInstances, now)
	if len(previous) > 0 {
		sort.Strings(previous)
		out.Membership.Reader = previous
		out.Reasons = append(out.Reasons, "reader membership preserved")
	}
}

func enableReaderFallback(out *Output, reason string) {
	if out == nil {
		return
	}
	out.ReaderServiceMode = ReaderServiceModeFallbackAny
	if reason != "" {
		out.Reasons = append(out.Reasons, reason)
	}
}

func readerServiceModeFromStatus(resource *v1alpha1.PgBouncerAurora) ReaderServiceMode {
	if readerFallbackActiveInStatus(resource) {
		return ReaderServiceModeFallbackAny
	}
	return ReaderServiceModeNormal
}

func readerFallbackActiveInStatus(resource *v1alpha1.PgBouncerAurora) bool {
	return resource != nil && resource.Status.ServiceSummary.Reader.FallbackFromWriter
}

// cachedConfirmedReaderAvailable is only used to decide whether cached-health
// reconciles may carry an already-active writer fallback forward. It
// intentionally does not use ProbeObserved; live monitor results are handled by
// confirmedReaderFallbackRequired. If the confirmed reader is outside the
// computed reader membership, the later empty-reader fallback block still keeps
// the Reader Service from going empty.
func cachedConfirmedReaderAvailable(out *Output) bool {
	forceNone := domain.StringSet(out.TrafficForceNone)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !readerTrafficEligible(instance, forceNone, nil) {
			continue
		}
		return true
	}
	return false
}

// cachedConfirmedReaderFallbackRequired reports whether a cached-health
// reconcile must introduce a new writer fallback: at least one enabled reader
// in the cached status crossed the monitor failureThreshold (confirmed
// unhealthy by a fresh monitor job before it was recorded) and no reader is
// healthy. Readers that were never probed ("monitor unknown", zero recorded
// failures) do not trigger the fallback, so newly discovered readers cannot
// force it. Without this, scheduled reconciles could never introduce the
// confirmed-reader fallback because fresh plans only update status.
func cachedConfirmedReaderFallbackRequired(resource *v1alpha1.PgBouncerAurora, out *Output) bool {
	failureThreshold := defaultInt32(resource.Spec.Monitor.FailureThreshold, 3)
	forceNone := domain.StringSet(out.TrafficForceNone)
	confirmed := false
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader {
			continue
		}
		if readerTrafficEligible(instance, forceNone, nil) {
			return false
		}
		if instance.ConsecutiveFailures >= failureThreshold {
			confirmed = true
		}
	}
	return confirmed
}

func confirmedReaderFallbackRequired(out *Output) bool {
	hasReaderMembership := len(out.Membership.Reader) > 0
	observedReaderProbe := false
	forceNone := domain.StringSet(out.TrafficForceNone)
	forceTrue := domain.StringSet(out.TrafficForceTrue)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader || !instance.ProbeObserved {
			continue
		}
		observedReaderProbe = true
		if readerTrafficEligible(instance, forceNone, forceTrue) {
			return false
		}
	}
	return hasReaderMembership || observedReaderProbe
}

func applyReaderRecoveryFastPath(resource *v1alpha1.PgBouncerAurora, out *Output) {
	if resource == nil || out == nil || out.ReaderFallbackSuppressed || len(out.Membership.Writer) == 0 {
		return
	}
	if out.ReaderServiceMode != ReaderServiceModeFallbackAny && !readerFallbackActiveInStatus(resource) &&
		!membershipContainsAny(resource.Status.LastAppliedMembership.Reader, out.Membership.Writer) {
		return
	}
	writerSet := domain.StringSet(out.Membership.Writer)
	forceNone := domain.StringSet(out.TrafficForceNone)
	reader := removeMembership(out.Membership.Reader, writerSet)
	changed := false
	for i := range out.Instances {
		instance := &out.Instances[i]
		if instance.Disabled || instance.Role != domain.RoleReader || !instance.ProbeObserved || !instance.RawHealthy || !instance.PodsReady {
			continue
		}
		if forceNone[instance.Name] {
			continue
		}
		if !containsString(reader, instance.Name) {
			reader = append(reader, instance.Name)
		}
		instance.Healthy = true
		if instance.Reason == "" || instance.Reason == "healthy" {
			instance.Reason = "reader recovery fast path"
		} else {
			instance.Reason = "reader recovery fast path: " + instance.Reason
		}
		changed = true
	}
	if !changed {
		return
	}
	sort.Strings(reader)
	out.Membership.Reader = reader
	out.Reasons = append(out.Reasons, "reader recovery fast path")
}

func hasTrafficSuppressedReader(out *Output) bool {
	forceNone := domain.StringSet(out.TrafficForceNone)
	forceTrue := domain.StringSet(out.TrafficForceTrue)
	for _, instance := range out.Instances {
		if instance.Disabled || instance.Role != domain.RoleReader {
			continue
		}
		if !readerTrafficEligible(instance, forceNone, forceTrue) {
			return true
		}
	}
	return false
}
