// §5.11 · internal/control · switchTimeout 만료 표(bluegreen-scenario.md "switchTimeout이 만료되면")
package control

import (
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

func TestBlueGreenTimeoutAfterSwitchResumesFirstAndKeepsWaiting(t *testing.T) {
	// Switch/Done 에서 2분 만료. target IP 는 게시됐고 PAUSE 가능성이 있다.
	s := withDeployment(t0.Add(3 * time.Minute))
	withTarget(&s, false)
	refreshProbes(&s)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseSwitch, Step: StepDone, Since: t0.Add(time.Minute), OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", ResumeObligation: true,
			TargetIPPublished: map[Role]Receipt{
				RoleWriter: {ContractVersion: 1, Generation: 4, Hosts: []string{greenIP0}, Port: 5433, Mode: ModePauseReloadKillResume, ServerTLSMode: tlsRequire, ConvergedGeneration: 4},
				RoleReader: {ContractVersion: 1, Generation: 8, Hosts: []string{greenIP1}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire, ConvergedGeneration: 8}},
			Published: map[Role]Receipt{}}}
	d := Decide(s)
	c := d.Status.Transition
	if c.Exit != ExitTimeout || !c.EndedAt.IsZero() || c.Phase != PhaseSwitch {
		t.Fatalf("pre-Settle 만료: Exit=Timeout, EndedAt 없음, 단계 유지: %+v", c)
	}
	if w := d.Publish[RoleWriter]; w.Mode != ModeResume || w.Generation != 5 || c.BlueGreen.ResumeObligation {
		t.Fatalf("RESUME 의무를 먼저 내구 게시: %+v", w)
	}
	if r := d.Publish[RoleReader]; r.Generation != 8 || r.Hosts[0] != greenIP1 {
		t.Fatalf("target-IP Desired 는 유지·재생: %+v", r)
	}
	apply(&s, d)

	// 다음 tick: switchResumeTimeout 도 지났으므로 Resume/Started 로 간다(같은 resume 세대). 종료는 아니다. 표준 이름 게시도 없다(source 가 아직 blue IP).
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	c = d.Status.Transition
	if c.Phase != PhaseResume || c.Step != StepStarted || !c.EndedAt.IsZero() || c.Exit != ExitTimeout || d.Publish[RoleWriter].Generation != 5 {
		t.Fatalf("만료 뒤 Resume/Started, 인계 증거 없이는 Settle 로 가지 않는다: %+v publish=%+v", c, d.Publish[RoleWriter])
	}
	apply(&s, d)
	// writer resume Ack + reader target-IP Ack → Resume/Done. 여전히 인계 대기.
	ack(&s, RoleWriter, 5)
	ack(&s, RoleReader, 8)
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	if c = d.Status.Transition; c.Phase != PhaseResume || c.Step != StepDone || !c.EndedAt.IsZero() {
		t.Fatalf("Resume/Done 뒤 인계 대기: %+v", c)
	}
	apply(&s, d)
	// target IP 가 바뀌면 만료 뒤에도 최신 IP 를 재게시한다(timeout 은 target 갱신을 멈추는 신호가 아니다). PAUSE 없이 새 세대.
	moved := gen(2, 5433, map[string]string{"pg-0-green": "10.0.1.9", "pg-1-green": greenIP1}, "pg-0-green", "pg-1-green")
	tl := s.Discovery[observation.LaneTarget]
	tl.Current = moved
	s.Discovery[observation.LaneTarget] = tl
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	if w := d.Publish[RoleWriter]; w.Hosts[0] != "10.0.1.9" || w.Mode != ModeReloadKill || w.Generation != 6 || w.ServerTLSMode != tlsRequire {
		t.Fatalf("만료 뒤 target IP 갱신 재게시(PAUSE 없이, 새 세대): %+v", w)
	}
}

func TestBlueGreenTimeoutAtSettleSkipsAckWaitOnlyAfterDurablePublish(t *testing.T) {
	s := withDeployment(t0.Add(3 * time.Minute))
	withTarget(&s, true)
	refreshProbes(&s)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	settle := map[Role]Receipt{
		RoleWriter: {ContractVersion: 1, Generation: 6, Hosts: []string{host("pg-0")}, Port: 5432, Mode: ModeReload, ServerTLSMode: "verify-full"},
		RoleReader: {ContractVersion: 1, Generation: 9, Hosts: []string{host("pg-1")}, Port: 5432, Mode: ModeReload, ServerTLSMode: "verify-full"},
	}
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseSettle, Step: StepStarted, Since: t0.Add(2 * time.Minute), OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", OneShot: true,
			TargetIPPublished: map[Role]Receipt{
				RoleWriter: {ContractVersion: 1, Generation: 4, Hosts: []string{greenIP0}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire, ConvergedGeneration: 4},
				RoleReader: {ContractVersion: 1, Generation: 8, Hosts: []string{greenIP1}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire, ConvergedGeneration: 8}},
			Published: settle}}
	// 실제 key 는 아직 target IP(generation 4·8) → 내구 게시 전 → 만료여도 끝내지 않고 게시를 재생한다.
	d := Decide(s)
	if !d.Status.Transition.EndedAt.IsZero() || d.Publish[RoleWriter].Generation != 6 {
		t.Fatalf("내구 게시 전에는 종료하지 않는다: %+v publish=%+v", d.Status.Transition, d.Publish[RoleWriter])
	}
	apply(&s, d) // 표준 이름 Desired 가 실제 key 에 게시됨(Ack 는 아직)
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	c := d.Status.Transition
	if c.Step != StepDone || c.EndedAt.IsZero() || c.Exit != ExitTimeout || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("내구 게시 확인 뒤 Ack 대기를 생략하고 종료(Exit=Timeout): %+v", c)
	}
}
