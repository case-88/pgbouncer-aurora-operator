// reader_add.go decides how a newly discovered reader is admitted: when the
// same name might be a physically different instance (DbiResourceId), traffic
// waits for fresh RDS metadata before trusting it.
package planner

import (
	"strings"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	rdsMetadataDecisionWait = 10 * time.Second
)

func readerPhysicalIdentityPending(input Input, observed domain.InstanceObservation, now metav1.Time) bool {
	if observed.Name == "" || observed.Role != domain.RoleReader {
		return false
	}
	missing, ok := missingInstance(input.MissingInstances, observed.Name)
	if !ok {
		return false
	}
	previousDbi := strings.TrimSpace(missing.DbiResourceId)
	if previousDbi == "" {
		return false
	}
	if rdsMetadataDecisionWaitExpired(missing, now) {
		return false
	}
	currentDbi := strings.TrimSpace(observed.DbiResourceId)
	return !input.RDSMetadataFresh || currentDbi == "" || currentDbi == previousDbi
}

func rdsMetadataDecisionWaitExpired(missing v1alpha1.MissingInstanceStatus, now metav1.Time) bool {
	if missing.FirstMissingTime == nil || now.Time.IsZero() {
		return false
	}
	return !now.Time.Before(missing.FirstMissingTime.Add(rdsMetadataDecisionWait))
}

func missingInstance(items []v1alpha1.MissingInstanceStatus, instanceName string) (v1alpha1.MissingInstanceStatus, bool) {
	for _, item := range items {
		if item.InstanceName == instanceName {
			return item, true
		}
	}
	return v1alpha1.MissingInstanceStatus{}, false
}

func physicalIdentityChanged(current, previous string) bool {
	return current != "" && previous != "" && current != previous
}
