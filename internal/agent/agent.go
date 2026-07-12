// The in-pod agent loop: watch the role ConfigMap, render files, apply
// via the admin console (reload or pause/kill/reload/resume), post the
// ack. The agent never judges topology — it executes and reports.
package agent

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Applier executes one desired payload. WriteConfig persists the rendered
// ini where PgBouncer reads it; Sleep is injected so the drain wait is
// testable. Both are wired by cmd/agent.
type Applier struct {
	Console     Console
	WriteConfig func(ini string) error
	Sleep       func(d time.Duration)
}

// pausePhaseAttempts is the idempotent retry budget for RELOAD/RESUME
// inside a pause phase (plan 5.5, inherited rule): a paused pooler with a
// failed release is the worst state, so these commands get three tries
// before the generation is left unapplied for the pod reclaim to catch.
const pausePhaseAttempts = 3

// Apply runs one desired payload to completion and returns the ack to
// post. It follows plan section 5.5 exactly:
//
//	reload:                   write config -> RELOAD
//	pause-kill-reload-resume: PAUSE -> drain -> KILL -> write -> RELOAD -> RESUME
//	pause-kill-reload-hold:   the same, WITHOUT the RESUME — waiting clients
//	                          keep their TCP while the green side opens
//	resume:                   RESUME only, config untouched
//
// The reload path never touches PAUSE/KILL/RESUME — client connections
// stay untouched by contract. Any failure after a successful PAUSE gets a
// best-effort RESUME so PgBouncer is never left paused by accident, and
// the ack reports the error instead of the new generation. Being paused
// ON PURPOSE is the holding ack — the durable trace that a resume
// generation is owed.
func (a Applier) Apply(d contract.Desired) contract.Ack {
	ini := RenderINI(d)

	fail := func(step string, err error) contract.Ack {
		return contract.Ack{
			SupportedContractVersion: contract.Version,
			State:                    contract.AckStateError,
			LastError:                fmt.Sprintf("%s: %v", step, err),
		}
	}
	state := contract.AckStateReady

	switch d.ApplyMode {
	case contract.ApplyModeReload:
		if err := a.WriteConfig(ini); err != nil {
			return fail("write config", err)
		}
		if err := a.Console.Reload(); err != nil {
			return fail("reload", err)
		}

	case contract.ApplyModeSwitch, contract.ApplyModeHold:
		if err := a.Console.Pause(); err != nil {
			return fail("pause", err)
		}
		if d.DrainMillis > 0 {
			a.Sleep(time.Duration(d.DrainMillis) * time.Millisecond)
		}
		if err := a.Console.Kill(); err != nil {
			a.bestEffortResume()
			return fail("kill", err)
		}
		if err := a.WriteConfig(ini); err != nil {
			a.bestEffortResume()
			return fail("write config", err)
		}
		if err := withRetry(a.Console.Reload); err != nil {
			a.bestEffortResume()
			return fail("reload", err)
		}
		if d.ApplyMode == contract.ApplyModeHold {
			// No RESUME on purpose: the operator releases the hold with a
			// later resume generation once green opens for writes.
			state = contract.AckStateHolding
			break
		}
		if err := withRetry(a.Console.Resume); err != nil {
			return fail("resume", err)
		}

	case contract.ApplyModeResume:
		// Config untouched: this generation only releases the hold. A pod
		// that restarted mid-hold boots unpaused, so its watch loop acks
		// resume generations without calling in here.
		if err := withRetry(a.Console.Resume); err != nil {
			return fail("resume", err)
		}

	default:
		return fail("apply mode", fmt.Errorf("unknown apply mode %q", d.ApplyMode))
	}

	return contract.Ack{
		SupportedContractVersion: contract.Version,
		AppliedGeneration:        d.DesiredGeneration,
		CurrentBackendHosts:      d.BackendHosts,
		State:                    state,
	}
}

func withRetry(command func() error) error {
	var err error
	for attempt := 0; attempt < pausePhaseAttempts; attempt++ {
		if err = command(); err == nil {
			return nil
		}
	}
	return err
}

// bestEffortResume unfreezes PgBouncer after a mid-switch failure. The
// error path already reports the real failure; a resume failure here has
// nothing better to add.
func (a Applier) bestEffortResume() {
	_ = a.Console.Resume()
}

// RenderINI builds the complete pgbouncer.ini for one Desired payload.
// It is pure and deterministic: map sections render sorted by key, and
// the backend hosts keep the exact order control decided (the list is
// already identity-sorted on the wire). This is the only place an ini
// is ever rendered.
func RenderINI(d contract.Desired) string {
	var b strings.Builder

	b.WriteString("[databases]\n")
	b.WriteString("* = host=")
	b.WriteString(strings.Join(d.BackendHosts, ","))
	fmt.Fprintf(&b, " port=%d", d.BackendPort)
	for _, key := range sortedKeys(d.Database) {
		fmt.Fprintf(&b, " %s=%s", key, d.Database[key])
	}
	b.WriteString("\n\n[pgbouncer]\n")
	for _, key := range sortedKeys(d.Settings) {
		fmt.Fprintf(&b, "%s = %s\n", key, d.Settings[key])
	}
	return b.String()
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
