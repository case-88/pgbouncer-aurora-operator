package control

import (
	"sort"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

// ReaderWorkloadObservation is the observed per-instance reader Deployment.
// It deliberately contains no Kubernetes client object so retirement stays a
// deterministic control decision.
type ReaderWorkloadObservation struct {
	Name         string
	InstanceName string
	TrafficNone  bool
}

// RetiredReaderInput separates reader workloads that are still active or
// retained because discovery lost them from a reader workload left behind by an
// instance that now serves as the fixed writer.
type RetiredReaderInput struct {
	ActiveReaderInstances   []string
	RetainedReaderInstances []string
	WriterInstance          string
	Workloads               []ReaderWorkloadObservation
	Previous                []v1alpha1.RetiredReaderStatus
	Retention               time.Duration
	WriterReady             bool
	Now                     metav1.Time
}

// RetiredReaderPlan is the pure lifecycle result consumed by runtime. Cleanup
// is intentionally one workload at a time so apply has one explicit action.
type RetiredReaderPlan struct {
	Statuses            []v1alpha1.RetiredReaderStatus
	RetainedDeployments []string
	ObsoleteDeployments []string
	CleanupDeployment   string
	CleanupInstance     string
	NewRetirements      bool
}

func (p RetiredReaderPlan) CleanupDue() bool {
	return p.CleanupDeployment != "" && p.CleanupInstance != ""
}

// DecideRetiredReaders classifies observed per-instance reader Deployments.
// A workload is retired only after the existing ack-gated demotion marked its
// template traffic=none. That keeps the failover safety sequence unchanged.
func DecideRetiredReaders(in RetiredReaderInput) RetiredReaderPlan {
	active := retiredReaderNameSet(in.ActiveReaderInstances)
	retained := retiredReaderNameSet(in.RetainedReaderInstances)
	previous := make(map[string]v1alpha1.RetiredReaderStatus, len(in.Previous))
	for _, status := range in.Previous {
		if status.InstanceName != "" {
			previous[status.InstanceName] = status
		}
	}

	plan := RetiredReaderPlan{}
	for _, workload := range in.Workloads {
		if workload.Name == "" || workload.InstanceName == "" || active[workload.InstanceName] {
			continue
		}
		if retained[workload.InstanceName] {
			plan.RetainedDeployments = append(plan.RetainedDeployments, workload.Name)
			continue
		}
		if workload.InstanceName != in.WriterInstance || !workload.TrafficNone {
			continue
		}

		status, known := previous[workload.InstanceName]
		if !known || status.RetiredAt == nil {
			retiredAt := in.Now
			status = v1alpha1.RetiredReaderStatus{InstanceName: workload.InstanceName, RetiredAt: &retiredAt}
			plan.NewRetirements = true
		}
		plan.Statuses = append(plan.Statuses, status)
		plan.ObsoleteDeployments = append(plan.ObsoleteDeployments, workload.Name)
		if plan.CleanupDeployment == "" && in.WriterReady && retiredReaderRetentionExpired(status, in.Retention, in.Now) {
			plan.CleanupDeployment = workload.Name
			plan.CleanupInstance = workload.InstanceName
		}
	}

	sort.Slice(plan.Statuses, func(i, j int) bool {
		return plan.Statuses[i].InstanceName < plan.Statuses[j].InstanceName
	})
	sort.Strings(plan.RetainedDeployments)
	sort.Strings(plan.ObsoleteDeployments)
	return plan
}

func retiredReaderRetentionExpired(status v1alpha1.RetiredReaderStatus, retention time.Duration, now metav1.Time) bool {
	if status.RetiredAt == nil || now.Time.IsZero() || retention <= 0 {
		return false
	}
	return !now.Time.Before(status.RetiredAt.Add(retention))
}

func retiredReaderNameSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		if value != "" {
			out[value] = true
		}
	}
	return out
}
