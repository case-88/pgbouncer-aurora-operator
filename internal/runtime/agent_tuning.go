package runtime

import (
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

// resolveAgentTuning reads the CR's agent timing into the planner's tuning
// shape. Zero fields are left zero here — topology.AgentTuning.WithDefaults()
// applies the documented defaults at the point of use, so a single rule ("0
// means default") holds across the operator and the agent.
func resolveAgentTuning(resource *v1alpha1.PgBouncerAurora) topology.AgentTuning {
	agent := resource.Spec.Agent
	// Clamp negatives to 0 ("use default"): a negative CR duration must not flow
	// into the desired config, where Validate() would reject it and wedge every
	// publish for the CR until it is corrected.
	return topology.AgentTuning{
		DrainMillis:             clampNonNegative(int(agent.Drain.Milliseconds())),
		PausePhaseTimeoutMillis: clampNonNegative(int(agent.PausePhaseTimeout.Milliseconds())),
		SoftDrainMillis:         clampNonNegative(int(agent.SoftDrain.Milliseconds())),
	}
}

func clampNonNegative(v int) int {
	if v < 0 {
		return 0
	}
	return v
}

// resolvePodReclaimTimeout is the operator-side T2: how long a non-converging
// or stuck-paused agent is tolerated before its Pod is deleted. Unset uses the
// escalation ladder default.
func resolvePodReclaimTimeout(resource *v1alpha1.PgBouncerAurora) time.Duration {
	if d := resource.Spec.Agent.PodReclaimTimeout.Duration; d > 0 {
		return d
	}
	return observe.DefaultEscalationT2
}
