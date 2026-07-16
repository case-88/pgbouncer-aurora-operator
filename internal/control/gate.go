package control

import "github.com/case-88/pgbouncer-aurora-operator/internal/observe"

// GateMode is the one cross-scenario write permission for a pass.
// Scenario verdicts stay intact; the gate only decides which classes of
// mutation may leave control after all facts have been judged.
type GateMode string

const (
	GateOpen      GateMode = "Open"
	GateAgentOnly GateMode = "AgentOnly"
	GateClosed    GateMode = "Closed"
)

// GateVerdict combines the Kubernetes-read and contract safety gates once.
// Fact fields keep the reason inspectable without parsing free text.
type GateVerdict struct {
	Mode                    GateMode
	PublishedReadIncomplete bool
	WorkloadReadIncomplete  bool
	ContractFreeze          bool
}

func decideGate(s observe.Snapshot, contractVerdict AgentContractVerdict, workloads WorkloadPlan) GateVerdict {
	verdict := GateVerdict{
		Mode:                    GateOpen,
		PublishedReadIncomplete: s.Published.Err != "",
		WorkloadReadIncomplete:  s.Workloads.Err != "",
		ContractFreeze:          contractVerdict.Freeze,
	}
	switch {
	case verdict.WorkloadReadIncomplete:
		// Agent image repair also needs a complete Deployment/Pod observation.
		verdict.Mode = GateClosed
	case verdict.ContractFreeze && workloadPlanChangesAgentImages(s.Workloads, workloads):
		// A startup/cron-authorized campaign may repair only agent image fields.
		// A failed ConfigMap read does not invalidate the complete workload facts
		// this narrow patch uses.
		verdict.Mode = GateAgentOnly
	case verdict.PublishedReadIncomplete || verdict.ContractFreeze:
		verdict.Mode = GateClosed
	}
	return verdict
}

// applyGate is the single suppression point. It returns whether reclaim
// pacing must be disabled with the suppressed reclaim targets.
func applyGate(d *Decision, verdict GateVerdict) bool {
	if verdict.Mode == GateOpen {
		return false
	}
	d.Writer.Publish = false
	d.Reader.Publish = false
	d.ReclaimPods = nil
	d.Workloads.EnsureBase = false
	if verdict.Mode != GateAgentOnly {
		d.Workloads.Writer.SetAgentImages = false
		d.Workloads.Reader.SetAgentImages = false
	}
	return true
}
