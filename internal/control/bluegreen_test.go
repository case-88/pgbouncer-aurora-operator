// §5.11 · internal/control · Blue/Green: 준비 모드 → Confirm → Switch → Resume → Settle, 취소·만료.
package control

import (
	"strings"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

const (
	blueIP0, blueIP1   = "10.0.0.1", "10.0.0.2"
	greenIP0, greenIP1 = "10.0.1.1", "10.0.1.2"
)

// withDeployment 는 RDS 가 배포 bgd-1 을 확정한 Snapshot 이다. source 는 Blue/Green mode 로 IP 까지 게시했다.
func withDeployment(now time.Time) Snapshot {
	s := snap(now)
	s.RDS = &observation.RDS{LastSuccess: &observation.RDSRound{Registration: 1, StartedAt: now.Add(-time.Minute), ObservedAt: now.Add(-time.Minute),
		Cluster:   &observation.Cluster{ARN: "arn:orders", Identifier: "orders", Status: "available"},
		Instances: []observation.Instance{{Identifier: "pg-0", Status: "available"}, {Identifier: "pg-1", Status: "available"}, {Identifier: "pg-2", Status: "available"}},
		BlueGreen: observation.BlueGreen{Checked: true, Exists: true, DeploymentIdentifier: "bgd-1", TargetClusterIdentifier: "orders-green",
			TargetWriterEndpoint: "orders-green.cluster-" + domain, TargetReaderEndpoint: "orders-green.cluster-ro-" + domain, TargetPort: 5433,
			Status: observation.DeploymentAvailable, TargetInstances: []observation.Instance{{Identifier: "pg-0-green"}, {Identifier: "pg-1-green"}}}}}
	s.Metadata = &observation.Metadata{Checked: true, ObservedAt: now, From: observation.LaneSource, Present: true, Status: observation.SwitchAvailable,
		TargetEndpoint: "orders-green.cluster-" + domain, TargetPort: 5433, Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportYes}}
	src := gen(6, 5432, map[string]string{"pg-0": blueIP0, "pg-1": blueIP1, "pg-2": "10.0.0.3"}, "pg-0", "pg-1", "pg-2")
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, DeploymentIdentifier: "bgd-1", Start: src, Current: src, LatestAttempt: observation.Attempt{ObservedAt: now, Checked: true}}
	return s
}

// withTarget 은 target lane discovery 와 green monitor 를 더한다.
func withTarget(s *Snapshot, greenWritable bool) {
	tgt := gen(1, 5433, map[string]string{"pg-0-green": greenIP0, "pg-1-green": greenIP1}, "pg-0-green", "pg-1-green")
	s.Discovery[observation.LaneTarget] = observation.Discovery{Lane: observation.LaneTarget, DeploymentIdentifier: "bgd-1", Start: tgt, Current: tgt, LatestAttempt: observation.Attempt{ObservedAt: s.Now, Checked: true}}
	for _, id := range []string{"pg-0-green", "pg-1-green"} {
		ro := id != "pg-0-green" || !greenWritable
		k, p := probe(observation.LaneTarget, id, observation.CoordinateName, host(id), id, true, ro, 5, s.Now)
		s.Probes[k] = p
		ip := greenIP0
		if id == "pg-1-green" {
			ip = greenIP1
		}
		k, p = probe(observation.LaneTarget, id, observation.CoordinateIP, ip, id, true, ro, 5, s.Now)
		s.Probes[k] = p
	}
}

func refreshProbes(s *Snapshot) {
	for k, p := range s.Probes {
		p.Last.ObservedAt, p.ObservedAt = s.Now, s.Now
		s.Probes[k] = p
	}
}

func TestPrepareModeIsNotACursor(t *testing.T) {
	s := withDeployment(t0)
	d := Decide(s)
	if d.Status.Transition != nil {
		t.Fatalf("준비 모드는 cursor 가 아니다: %+v", d.Status.Transition)
	}
	b := d.Status.Collect.BlueGreen
	if b == nil || b.DeploymentIdentifier != "bgd-1" || b.Target.WriterEndpoint != "orders-green.cluster-"+domain || b.Target.Port != 5433 || strings.Join(b.Target.Members, ",") != "pg-0-green,pg-1-green" || b.Source.StartGeneration != 6 {
		t.Fatalf("collect 묶음: %+v", b)
	}
	// host 는 blue 그대로, TLS 는 require, Generation 0(내용이 달라 apply 가 새 세대)
	for _, role := range Roles {
		p := d.Publish[role]
		if p.ServerTLSMode != tlsRequire || p.Generation != 0 {
			t.Fatalf("%s 준비 TLS 게시: %+v", role, p)
		}
	}
	if strings.Join(d.Publish[RoleWriter].Hosts, ",") != host("pg-0") {
		t.Fatalf("host 는 blue 유지: %v", d.Publish[RoleWriter].Hosts)
	}
	pl := d.Observation
	if pl.Phase != observation.PhasePrepare || pl.Source.Mode != observation.ModeBlueGreen || pl.Target == nil || pl.Target.Writer.Port != 5433 || pl.Monitor.Every != time.Second || pl.Metadata == nil || pl.Metadata.Target == nil || pl.Metadata.Every != time.Second {
		t.Fatalf("준비 모드 plan: %+v", pl)
	}
	if d.NextTick != time.Second {
		t.Fatalf("준비 모드 tick 은 1초: %v", d.NextTick)
	}
	// 배포가 없어지면 묶음을 지우고 TLS 를 복원한다
	s.RDS.LastSuccess.BlueGreen = observation.BlueGreen{Checked: true, Exists: false}
	s.Metadata.Present = false
	d = Decide(s)
	if d.Status.Collect.BlueGreen != nil || d.Publish[RoleWriter].ServerTLSMode != "verify-full" || d.Observation.Target != nil {
		t.Fatalf("준비 해제: collect=%+v tls=%s", d.Status.Collect.BlueGreen, d.Publish[RoleWriter].ServerTLSMode)
	}
}

func TestBlueGreenTwoShotHappyPath(t *testing.T) {
	s := withDeployment(t0)
	withTarget(&s, false)
	// 준비 상태를 반영(TLS require 가 이미 게시됨)
	for _, role := range Roles {
		cur := s.Kubernetes.Roles[role].ConfigMap.Keys[1]
		publish(&s, role, Publication{Hosts: cur.Hosts, Port: 5432, Mode: ModeReload, ServerTLSMode: tlsRequire})
		ack(&s, role, s.Kubernetes.Roles[role].ConfigMap.Keys[1].Generation)
	}
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)

	// 1. INITIATED → Confirm/Started. host 게시 없음(준비 TLS 유지), 가속.
	s.Metadata.Status, s.Metadata.From = observation.SwitchInitiated, observation.LaneTarget
	s.Metadata.Support[observation.LaneTarget] = observation.SupportYes
	d := Decide(s)
	c := d.Status.Transition
	if c == nil || c.Phase != PhaseConfirm || c.Step != StepStarted || !c.OpenedAt.Equal(t0) {
		t.Fatalf("Confirm/Started: %+v", c)
	}
	if len(d.Publish) != 0 || d.NextTick != 100*time.Millisecond || d.Observation.Monitor.Every != 100*time.Millisecond || d.Observation.Phase != observation.PhasePrepare {
		t.Fatalf("Confirm 은 게시 없이 가속만: publish=%v next=%v plan=%+v", d.Publish, d.NextTick, d.Observation)
	}
	apply(&s, d)

	// 2. IN_PROGRESS → Switch/Started: target IP + require, 두방(기본값), writer pauseReloadKillResume / reader reloadKill
	s.Now = t0.Add(time.Second)
	refreshProbes(&s)
	s.Metadata.Status = observation.SwitchInProgress
	d = Decide(s)
	c = d.Status.Transition
	if c.Phase != PhaseSwitch || c.Step != StepStarted || c.BlueGreen.OneShot {
		t.Fatalf("Switch/Started 두방: %+v", c)
	}
	w, r := d.Publish[RoleWriter], d.Publish[RoleReader]
	if strings.Join(w.Hosts, ",") != greenIP0 || w.Port != 5433 || w.Mode != ModePauseReloadKillResume || w.ServerTLSMode != tlsRequire {
		t.Fatalf("writer 1차 점프: %+v", w)
	}
	if strings.Join(r.Hosts, ",") != greenIP1 || r.Mode != ModeReloadKill {
		t.Fatalf("reader 1차 점프(PAUSE 없음): %+v", r)
	}
	if d.Observation.Phase != observation.PhaseSwitch {
		t.Fatalf("전환 창 plan phase: %v", d.Observation.Phase)
	}
	apply(&s, d)
	wg := s.Kubernetes.Roles[RoleWriter].ConfigMap.Keys[1].Generation
	rg := s.Kubernetes.Roles[RoleReader].ConfigMap.Keys[1].Generation

	// 3. writer Ack → Switch/Done
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	ack(&s, RoleWriter, wg)
	d = Decide(s)
	if d.Status.Transition.Step != StepDone {
		t.Fatalf("Switch/Done: %+v", d.Status.Transition)
	}
	apply(&s, d)

	// 4. green writer 아직 닫힘 → Resume 안 함. 개방 관측 → Resume/Started: writer resume 세대
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	if d.Status.Transition.Phase != PhaseSwitch {
		t.Fatalf("green 개방 전에는 Resume 하지 않는다: %+v", d.Status.Transition)
	}
	withTarget(&s, true)
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	c = d.Status.Transition
	if c.Phase != PhaseResume || c.Step != StepStarted || d.Publish[RoleWriter].Mode != ModeResume || d.Publish[RoleWriter].Generation != wg+1 {
		t.Fatalf("Resume/Started: %+v publish=%+v", c, d.Publish[RoleWriter])
	}
	apply(&s, d)

	// 5. writer resume Ack + reader target-IP Ack → Resume/Done
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	ack(&s, RoleWriter, wg+1)
	ack(&s, RoleReader, rg)
	d = Decide(s)
	if d.Status.Transition.Phase != PhaseResume || d.Status.Transition.Step != StepDone {
		t.Fatalf("Resume/Done: %+v", d.Status.Transition)
	}
	apply(&s, d)

	// 6. 인계 증거 없음(source 이름이 아직 blue IP) → Settle 안 함
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	if d.Status.Transition.Phase != PhaseResume {
		t.Fatalf("source 인계 전에는 표준 이름을 게시하지 않는다: %+v", d.Status.Transition)
	}
	// source SQL 이 green 에 다시 붙어 pg-0.x→10.0.1.1, pg-1.x→10.0.1.2. 이름 좌표가 target 신원에 도달.
	src := gen(9, 5432, map[string]string{"pg-0": greenIP0, "pg-1": greenIP1}, "pg-0", "pg-1")
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, DeploymentIdentifier: "bgd-1", Start: s.Discovery[observation.LaneSource].Start, Current: src, LatestAttempt: observation.Attempt{ObservedAt: s.Now, Checked: true}}
	for id, tid := range map[string]string{"pg-0": "pg-0-green", "pg-1": "pg-1-green"} {
		k, p := probe(observation.LaneSource, id, observation.CoordinateName, host(id), tid, true, id != "pg-0", 5, s.Now)
		s.Probes[k] = p
	}
	d = Decide(s)
	c = d.Status.Transition
	if c.Phase != PhaseSettle || c.Step != StepStarted {
		t.Fatalf("Settle/Started: %+v", c)
	}
	if w := d.Publish[RoleWriter]; strings.Join(w.Hosts, ",") != host("pg-0") || w.ServerTLSMode != "verify-full" || w.Mode != ModeReload || w.Port != 5432 {
		t.Fatalf("2차 점프 writer: %+v", w)
	}
	if r := d.Publish[RoleReader]; strings.Join(r.Hosts, ",") != host("pg-1") {
		t.Fatalf("2차 점프 reader: %+v", r)
	}
	apply(&s, d)

	// 7. Ack + COMPLETED → Settle/Done, EndedAt, LastDeployment
	s.Now = s.Now.Add(time.Second)
	refreshProbes(&s)
	ack(&s, RoleWriter, s.Kubernetes.Roles[RoleWriter].ConfigMap.Keys[1].Generation)
	ack(&s, RoleReader, s.Kubernetes.Roles[RoleReader].ConfigMap.Keys[1].Generation)
	s.Metadata.Status = observation.SwitchCompleted
	d = Decide(s)
	c = d.Status.Transition
	if c.Step != StepDone || c.EndedAt.IsZero() || c.Exit != ExitNormal || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("Settle/Done: %+v collect=%+v", c, d.Status.Collect)
	}
}

func TestBlueGreenOneShotWhenGreenAlreadyWritable(t *testing.T) {
	s := withDeployment(t0)
	withTarget(&s, true)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseConfirm, Step: StepStarted, Since: t0, OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", TargetIPPublished: map[Role]Receipt{}, Published: map[Role]Receipt{}}}
	s.Metadata.Status, s.Metadata.From = observation.SwitchInProgress, observation.LaneTarget
	d := Decide(s)
	c := d.Status.Transition
	if c.Phase != PhaseSwitch || !c.BlueGreen.OneShot || d.Publish[RoleWriter].Mode != ModeReloadKill {
		t.Fatalf("green 이 이미 열렸으면 한방·reloadKill: %+v %+v", c, d.Publish[RoleWriter])
	}
}

func TestBlueGreenConfirmTimeoutCancelsWithoutHosts(t *testing.T) {
	s := withDeployment(t0.Add(3 * time.Minute))
	refreshProbes(&s)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseConfirm, Step: StepStarted, Since: t0, OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", TargetIPPublished: map[Role]Receipt{}, Published: map[Role]Receipt{}}}
	s.Metadata.Status = observation.SwitchInitiated
	d := Decide(s)
	c := d.Status.Transition
	if c.EndedAt.IsZero() || c.Exit != ExitTimeout || c.Phase != PhaseConfirm {
		t.Fatalf("switchTimeout 만료 → 취소: %+v", c)
	}
	if w := d.Publish[RoleWriter]; strings.Join(w.Hosts, ",") != host("pg-0") || w.ServerTLSMode != "verify-full" || w.Generation != 0 {
		t.Fatalf("blue 유지 + 사용자 TLS 복원: %+v", w)
	}
	if d.Status.Collect.LastDeployment != "" {
		t.Fatalf("게시하지 않은 취소는 LastDeployment 를 남기지 않는다")
	}
}

func TestBlueGreenFailureAfterSwitchResumesFirstThenRevertsToBlue(t *testing.T) {
	s := withDeployment(t0)
	withTarget(&s, false)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseSwitch, Step: StepDone, Since: t0, OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", ResumeObligation: true,
			TargetIPPublished: map[Role]Receipt{
				RoleWriter: {ContractVersion: 1, Generation: 4, Hosts: []string{greenIP0}, Port: 5433, Mode: ModePauseReloadKillResume, ServerTLSMode: tlsRequire, ConvergedGeneration: 4},
				RoleReader: {ContractVersion: 1, Generation: 8, Hosts: []string{greenIP1}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire}},
			Published: map[Role]Receipt{}}}
	s.Metadata.Status, s.Metadata.From = observation.SwitchFailed, observation.LaneTarget
	s.Metadata.Support[observation.LaneTarget] = observation.SupportYes
	// tick 1: RESUME 먼저
	d := Decide(s)
	c := d.Status.Transition
	if !c.EndedAt.IsZero() || d.Publish[RoleWriter].Mode != ModeResume || d.Publish[RoleWriter].Generation != 5 || c.BlueGreen.ResumeObligation {
		t.Fatalf("실패 → RESUME 을 먼저 내구 게시: %+v publish=%+v", c, d.Publish[RoleWriter])
	}
	apply(&s, d)
	// tick 2: blue 주소 + 사용자 TLS 게시, 종료(Failed), LastDeployment
	s.Now = t0.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	c = d.Status.Transition
	if c.EndedAt.IsZero() || c.Exit != ExitFailed || strings.Join(d.Publish[RoleWriter].Hosts, ",") != host("pg-0") || d.Publish[RoleWriter].ServerTLSMode != "verify-full" || d.Publish[RoleWriter].Generation != 6 {
		t.Fatalf("blue 되돌림: %+v publish=%+v", c, d.Publish[RoleWriter])
	}
	if strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2") || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("reader blue 되돌림·LastDeployment: %+v %s", d.Publish[RoleReader], d.Status.Collect.LastDeployment)
	}
}

func TestBlueGreenTargetIPRefreshWhileWaitingForHandover(t *testing.T) {
	s := withDeployment(t0)
	withTarget(&s, true)
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseSwitch, Step: StepDone, Since: t0, OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1", OneShot: true,
			TargetIPPublished: map[Role]Receipt{
				RoleWriter: {ContractVersion: 1, Generation: 4, Hosts: []string{"10.0.9.9"}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire, ConvergedGeneration: 4},
				RoleReader: {ContractVersion: 1, Generation: 8, Hosts: []string{greenIP1}, Port: 5433, Mode: ModeReloadKill, ServerTLSMode: tlsRequire, ConvergedGeneration: 8}},
			Published: map[Role]Receipt{}}}
	d := Decide(s)
	c := d.Status.Transition
	// target writer IP 가 바뀌었다(10.0.9.9 → 10.0.1.1) → 새 Receipt 로 재게시, PAUSE 없이, 단계는 그대로
	if c.Phase != PhaseSwitch || c.Step != StepDone {
		t.Fatalf("단계 유지: %+v", c)
	}
	if w := d.Publish[RoleWriter]; strings.Join(w.Hosts, ",") != greenIP0 || w.Generation != 5 || w.Mode != ModeReloadKill || w.ServerTLSMode != tlsRequire {
		t.Fatalf("target IP 갱신 재게시: %+v", w)
	}
	if c.BlueGreen.TargetIPPublished[RoleWriter].ConvergedGeneration != 0 {
		t.Fatalf("새 Receipt 는 다시 수렴을 기다린다")
	}
}

func TestBlueGreenSuspectWithoutMetadata(t *testing.T) {
	s := withDeployment(t0)
	withTarget(&s, false)
	s.Metadata = &observation.Metadata{Checked: true, ObservedAt: t0, Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportNo, observation.LaneTarget: observation.SupportNo}}
	s.Collect.BlueGreen = prepareBundle(refine(s, time.Second), s.Options, nil)
	// blue writer 가 읽기 전용으로 잠김
	k, p := probe(observation.LaneSource, "pg-0", observation.CoordinateName, host("pg-0"), "pg-0", true, true, 1, t0)
	s.Probes[k] = p
	d := Decide(s)
	c := d.Status.Transition
	if c == nil || c.Phase != PhaseSuspect || len(d.Publish) != 0 {
		t.Fatalf("함수 없음 + blue 잠김 → Suspect, 게시 없음: %+v %v", c, d.Publish)
	}
	apply(&s, d)
	// RDS 가 아직 확인 못 함 → Refresh 요청, 머문다
	s.Now = t0.Add(time.Second)
	refreshProbes(&s)
	d = Decide(s)
	if d.Status.Transition.Phase != PhaseSuspect || d.RefreshRDS.IsZero() {
		t.Fatalf("RDS 확인 전: %+v refresh=%v", d.Status.Transition, d.RefreshRDS)
	}
	// blue writer 가 다시 쓰기 가능 → 전환이 아니었다 → 취소
	k, p = probe(observation.LaneSource, "pg-0", observation.CoordinateName, host("pg-0"), "pg-0", true, false, 3, s.Now)
	s.Probes[k] = p
	d = Decide(s)
	if c := d.Status.Transition; c.EndedAt.IsZero() || d.Status.Collect.LastDeployment != "" {
		t.Fatalf("Suspect 취소: %+v", c)
	}
}
