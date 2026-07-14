// Evidence arbitration: classify one pass's observations as Confirmed,
// Probable, Conflict, or Unknown. A direct-monitor veto and Unknown keep the
// last known good configuration. RDS disagreement is recorded but does not
// override SQL discovery, the topology source of truth.
//
// BOUNDARY RULE: evidence rates trust in observations and nothing else.
// It never opens a scenario, never picks hosts or targets, and never
// reads scenario state (windows, phases, published payloads). Scenario
// entry conditions live in each scenario file — if a change here starts
// mentioning failover, blue/green, or fallback, it belongs elsewhere.
package control

import (
	"fmt"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Topology confidence levels.
const (
	// ConfidenceConfirmed: two or more independent observations support the
	// same topology.
	ConfidenceConfirmed = "Confirmed"
	// ConfidenceProbable: one observation is clear and the others are
	// absent or failed.
	ConfidenceProbable = "Probable"
	// ConfidenceConflict: observations claim different writers or the
	// claimed writer contradicts its own direct check.
	ConfidenceConflict = "Conflict"
	// ConfidenceUnknown: not enough evidence for a safe decision.
	ConfidenceUnknown = "Unknown"
)

// EvidenceVerdict is the arbitrated topology view of one pass.
type EvidenceVerdict struct {
	Confidence string
	Writer     string
	Readers    []string
	// CandidateWriter is an auxiliary RDS writer that is not yet safe topology.
	// Only the failover scenario may use it to request a direct monitor pass;
	// readers, reports, and routing consume Writer only after SQL discovery or
	// a same-pass writable monitor check accepted the candidate.
	CandidateWriter string
	// Conflicts lists every disagreement found for status and logs. An
	// auxiliary RDS disagreement can coexist with a proceedable SQL verdict;
	// a direct-monitor veto sets ConfidenceConflict and blocks mutation.
	Conflicts []string
}

// DecideEvidence arbitrates SQL discovery, the direct monitor, and the
// RDS observation into one confidence-rated topology view.
//
// The sources are weighed with explicit precedence:
//   - SQL discovery is the primary topology view.
//   - The monitor can veto a claimed writer (a writer that answers
//     read-only or in recovery is not a writer).
//   - RDS is auxiliary control-plane evidence; agreement confirms, direct
//     disagreement is observable but does not block SQL, and absence
//     (Busy/Skipped/...) abstains.
func DecideEvidence(s observe.Snapshot) EvidenceVerdict {
	verdict := EvidenceVerdict{Confidence: ConfidenceUnknown}

	sqlWriter := ""
	if s.Discovery.Ran && s.Discovery.Err == "" {
		sqlWriter = s.Discovery.Writer
	}
	rdsWriter := ""
	if s.RDS.Outcome == observe.RDSOutcomeSuccess {
		rdsWriter = s.RDS.Writer
	}

	// The monitor's veto: a claimed writer whose direct check answered
	// read-only or in recovery contradicts the claim.
	writerVeto := func(writer string) (string, bool) {
		if !s.Monitor.Ran || writer == "" {
			return "", false
		}
		check, ok := s.Monitor.Hosts[writer]
		if !ok || !check.Reachable {
			return "", false
		}
		if check.ReadOnly || check.InRecovery {
			return fmt.Sprintf("monitor sees claimed writer %s as read-only", writer), true
		}
		return "", false
	}

	if sqlWriter == "" && rdsWriter == "" {
		return verdict
	}

	if sqlWriter != "" && rdsWriter != "" && sqlWriter != rdsWriter {
		verdict.Conflicts = append(verdict.Conflicts,
			fmt.Sprintf("sql writer %s differs from auxiliary rds writer %s", sqlWriter, rdsWriter))
	}

	writer := sqlWriter
	if writer == "" {
		// RDS is auxiliary. Keep its writer as a probe candidate until this
		// exact pass directly confirms the same instance reachable and writable.
		// Without this split, a monitor-only pass can replace the last SQL truth
		// with an older-but-Fresh status.rds cache and mutate reader membership.
		verdict.CandidateWriter = rdsWriter
		if !s.Monitor.Ran {
			return verdict
		}
		check, ok := s.Monitor.Hosts[rdsWriter]
		if !ok || !check.Reachable {
			return verdict
		}
		if check.ReadOnly || check.InRecovery {
			// The direct check rejected an auxiliary candidate; it did not
			// contradict a primary SQL topology claim. Abstain without turning
			// the rejected cache entry into durable topology conflict noise.
			verdict.CandidateWriter = ""
			return verdict
		}
		writer = rdsWriter
		verdict.CandidateWriter = ""
	}
	if reason, vetoed := writerVeto(writer); vetoed {
		verdict.Confidence = ConfidenceConflict
		verdict.Conflicts = append(verdict.Conflicts, reason)
		return verdict
	}

	verdict.Writer = writer
	verdict.Readers = agreedReaders(s, writer)

	supports := 0
	if sqlWriter != "" {
		supports++
	}
	if rdsWriter != "" && rdsWriter == writer {
		supports++
	}
	// A reachable, writable direct check on the writer is a supporting
	// observation of its own.
	if s.Monitor.Ran {
		if check, ok := s.Monitor.Hosts[writer]; ok && check.Reachable && !check.ReadOnly && !check.InRecovery {
			supports++
		}
	}
	if supports >= 2 {
		verdict.Confidence = ConfidenceConfirmed
	} else {
		verdict.Confidence = ConfidenceProbable
	}
	return verdict
}

// agreedReaders lists the reader candidates from the available sources,
// excluding the writer. SQL discovery's list leads; on SQL absence the
// RDS instance list stands in. A reader the monitor saw unreachable stays
// in the list here — removal timing is the reader scenario's call, with
// its own streaks and thresholds.
func agreedReaders(s observe.Snapshot, writer string) []string {
	var candidates []string
	switch {
	case s.Discovery.Ran && s.Discovery.Err == "":
		candidates = s.Discovery.Readers
	case s.RDS.Outcome == observe.RDSOutcomeSuccess:
		for name, instance := range s.RDS.Instances {
			// A deleting/deleted instance is not a reader candidate: the RDS
			// list carries instances on their way out, and
			// adding one to the backend routes reads at a dying server.
			if name == writer || rdsInstanceLeaving(instance.Status) {
				continue
			}
			candidates = append(candidates, name)
		}
	}
	readers := make([]string, 0, len(candidates))
	for _, name := range candidates {
		if name != writer && name != "" {
			readers = append(readers, name)
		}
	}
	return readers
}

// proceedable is the shared safety line: only Confirmed and Probable
// evidence may move desired state.
func proceedable(evidence EvidenceVerdict) bool {
	return evidence.Confidence == ConfidenceConfirmed || evidence.Confidence == ConfidenceProbable
}

// rdsInstanceLeaving reports an RDS instance status that means the
// instance is going away — never a reader candidate.
func rdsInstanceLeaving(status string) bool {
	return strings.Contains(strings.ToLower(status), "delet")
}
