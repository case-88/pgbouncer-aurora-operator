package planner

import (
	"sort"
	"strings"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func readerTrafficSuppressed(input Input, observed domain.InstanceObservation) bool {
	if observed.Name == "" || observed.Role != domain.RoleReader {
		return false
	}
	if input.RDSMetadataFresh {
		status, found := domain.RDSMetadataStatus(input.RDSMetadata, observed.Name)
		if found && strings.EqualFold(strings.TrimSpace(status), "deleting") {
			return true
		}
	}
	return domain.MissingInstanceReason(input.MissingInstances, observed.Name) == v1alpha1.MissingInstanceReasonRDSDeleting
}

func previousMissingReaderBeforeRemoveThreshold(resource *v1alpha1.PgBouncerAurora, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) []string {
	return filterEnabledInstances(resource.Spec.PgBouncer, previousMissingMembershipBeforeRemoveThreshold(resource, resource.Status.LastAppliedMembership.Reader, missingInstances, now))
}

func preserveMissingReaderMembership(resource *v1alpha1.PgBouncerAurora, out *Output, missingInstances []v1alpha1.MissingInstanceStatus, now metav1.Time) {
	if len(missingInstances) == 0 || len(resource.Status.LastAppliedMembership.Reader) == 0 {
		return
	}
	previousReader := domain.StringSet(resource.Status.LastAppliedMembership.Reader)
	currentReader := domain.StringSet(out.Membership.Reader)
	for _, missing := range missingInstances {
		if missing.InstanceName == "" || missing.Reason == v1alpha1.MissingInstanceReasonRDSDeleting || domain.MissingRemovalReady(resource, missing, now) || !previousReader[missing.InstanceName] || currentReader[missing.InstanceName] || domain.InstanceDisabled(resource.Spec.PgBouncer, missing.InstanceName) {
			continue
		}
		out.Membership.Reader = append(out.Membership.Reader, missing.InstanceName)
		out.Reasons = append(out.Reasons, "missing reader membership preserved")
	}
	sort.Strings(out.Membership.Reader)
}
