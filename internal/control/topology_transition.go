package control

import (
	"sort"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

// DecideDiscoveryTopology compares current SQL discovery with the persisted
// topology facts. It returns facts only; log wording belongs to runtime.
func DecideDiscoveryTopology(current []domain.InstanceObservation, previous []v1alpha1.InstanceTopologyStatus) DiscoveryTopologyVerdict {
	currentByName := make(map[string]domain.InstanceObservation, len(current))
	previousByName := make(map[string]v1alpha1.InstanceTopologyStatus, len(previous))
	for _, instance := range current {
		if instance.Name != "" {
			currentByName[instance.Name] = instance
		}
	}
	for _, status := range previous {
		if status.InstanceName != "" {
			previousByName[status.InstanceName] = status
		}
	}

	verdict := DiscoveryTopologyVerdict{
		PreviousWriter: singleTopologyWriter(previous),
		CurrentWriter:  domain.SingleDiscoveredWriter(current),
		WriterCount:    domain.CountDiscoveredRole(current, domain.RoleWriter),
		ReaderCount:    domain.CountDiscoveredRole(current, domain.RoleReader),
	}
	if verdict.PreviousWriter != "" && verdict.CurrentWriter != verdict.PreviousWriter {
		_, verdict.OldWriterMissing = currentByName[verdict.PreviousWriter]
		verdict.OldWriterMissing = !verdict.OldWriterMissing
	}

	for name, instance := range currentByName {
		status, ok := previousByName[name]
		if !ok {
			verdict.Added = append(verdict.Added, name)
			if instance.Role == domain.RoleReader {
				verdict.JoinedReaders = append(verdict.JoinedReaders, name)
			}
			if instance.Role == domain.RoleWriter {
				verdict.JoinedWriters = append(verdict.JoinedWriters, name)
			}
			continue
		}
		if change, ok := topologyInstanceChange(status, instance); ok {
			verdict.ChangedInstances = append(verdict.ChangedInstances, change)
		}
	}
	for name, status := range previousByName {
		if _, ok := currentByName[name]; ok {
			continue
		}
		verdict.Removed = append(verdict.Removed, name)
		if status.Role == v1alpha1.RoleReader {
			verdict.MissingReaders = append(verdict.MissingReaders, name)
		}
		if status.Role == v1alpha1.RoleWriter {
			verdict.MissingWriters = append(verdict.MissingWriters, name)
		}
	}
	sort.Strings(verdict.Added)
	sort.Strings(verdict.Removed)
	sort.Strings(verdict.JoinedReaders)
	sort.Strings(verdict.MissingReaders)
	sort.Strings(verdict.JoinedWriters)
	sort.Strings(verdict.MissingWriters)
	sort.Slice(verdict.ChangedInstances, func(i, j int) bool {
		return verdict.ChangedInstances[i].InstanceName < verdict.ChangedInstances[j].InstanceName
	})
	verdict.Changed = len(verdict.Added) > 0 || len(verdict.Removed) > 0 || len(verdict.ChangedInstances) > 0
	return verdict
}

func singleTopologyWriter(statuses []v1alpha1.InstanceTopologyStatus) string {
	for _, status := range statuses {
		if status.Role == v1alpha1.RoleWriter {
			return status.InstanceName
		}
	}
	return ""
}

func topologyInstanceChange(status v1alpha1.InstanceTopologyStatus, instance domain.InstanceObservation) (TopologyInstanceChange, bool) {
	change := TopologyInstanceChange{
		InstanceName:     instance.Name,
		PreviousRole:     status.Role,
		CurrentRole:      instance.Role,
		PreviousEndpoint: status.Endpoint,
		CurrentEndpoint:  instance.Endpoint,
		PreviousPort:     status.Port,
		CurrentPort:      instance.Port,
		PreviousAZ:       status.AvailabilityZone,
		CurrentAZ:        instance.AvailabilityZone,
		PreviousDbiID:    status.DbiResourceId,
		CurrentDbiID:     instance.DbiResourceId,
	}
	return change, change.PreviousRole != change.CurrentRole ||
		change.PreviousEndpoint != change.CurrentEndpoint ||
		change.PreviousPort != change.CurrentPort ||
		change.PreviousAZ != change.CurrentAZ ||
		change.PreviousDbiID != change.CurrentDbiID
}

// SemanticWriterMembership returns the writer instance represented by a plan.
// In fixed-writer mode the per-instance writer membership is intentionally
// stripped before apply, so the semantic writer must come from the planned
// instance role instead of from the apply projection.
func SemanticWriterMembership(plan Output) ([]string, bool) {
	if len(plan.Membership.Writer) > 0 {
		return domain.CloneStrings(plan.Membership.Writer), true
	}
	writer := make([]string, 0, 1)
	for _, instance := range plan.Instances {
		if instance.Disabled || instance.Role != v1alpha1.RoleWriter {
			continue
		}
		writer = append(writer, instance.Name)
	}
	if len(writer) == 0 {
		return nil, false
	}
	sort.Strings(writer)
	return writer, true
}

// DecideTopologyTransition classifies the membership transition once, inside
// control. It compares the semantic writer, not the fixed-writer apply shape.
func DecideTopologyTransition(resource *v1alpha1.PgBouncerAurora, plan Output) TopologyTransitionVerdict {
	if resource == nil {
		return TopologyTransitionVerdict{}
	}
	previousWriter := domain.SingleString(resource.Status.LastAppliedMembership.Writer)
	nextWriter := previousWriter
	if writer, known := SemanticWriterMembership(plan); known {
		nextWriter = domain.SingleString(writer)
	}
	addedReaders := domain.StringSetDiff(plan.Membership.Reader, resource.Status.LastAppliedMembership.Reader)
	removedReaders := domain.StringSetDiff(resource.Status.LastAppliedMembership.Reader, plan.Membership.Reader)
	verdict := TopologyTransitionVerdict{
		OldWriter:      previousWriter,
		NewWriter:      nextWriter,
		AddedReaders:   addedReaders,
		RemovedReaders: removedReaders,
	}
	switch {
	case previousWriter != "" && nextWriter != "" && previousWriter != nextWriter:
		verdict.Event = TopologyTransitionFailover
	case len(addedReaders) > 0 && len(removedReaders) > 0:
		verdict.Event = TopologyTransitionReaderChanged
	case len(addedReaders) > 0:
		verdict.Event = TopologyTransitionReaderAdded
	case len(removedReaders) > 0:
		verdict.Event = TopologyTransitionReaderRemoved
	}
	return verdict
}
