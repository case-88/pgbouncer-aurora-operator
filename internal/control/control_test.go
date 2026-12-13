// §5.11 · internal/control · 완료 기준: 1차 "확인해야 할 결과" 표의 상황이 table test 로 재현된다.
package control

import (
	"strings"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

func TestStableTickPublishesSameContentWithoutGeneration(t *testing.T) {
	s := snap(t0)
	d := Decide(s)
	if d.Gate.State != GateOpen || !d.Workload {
		t.Fatalf("안정 상태는 Open: %+v", d.Gate)
	}
	r := d.Publish[RoleReader]
	if r.Generation != 0 || strings.Join(r.Hosts, ",") != host("pg-1")+","+host("pg-2") || r.Mode != ModeReload || r.ServerTLSMode != "verify-full" {
		t.Fatalf("같은 사실의 tick 은 Generation 0 으로 같은 목록: %+v", r)
	}
	if w := d.Publish[RoleWriter]; w.Generation != 0 || strings.Join(w.Hosts, ",") != host("pg-0") {
		t.Fatalf("writer: %+v", w)
	}
	if d.Status.Transition != nil || d.NextTick != time.Second || d.Observation.Phase != observation.PhaseNormal || d.Observation.Target != nil {
		t.Fatalf("cursor 없음·1s·normal plan: %+v", d.Observation)
	}
	for _, c := range d.Status.Conditions {
		if c.Type == "Ready" && !c.Status {
			t.Fatalf("Ready: %+v", c)
		}
	}
}

func TestReaderAddedOnlyAfterHealthGate(t *testing.T) {
	s := snap(t0)
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: gen(6, 5432, nil, "pg-0", "pg-1", "pg-2", "pg-3"), LatestAttempt: observation.Attempt{ObservedAt: t0, Checked: true}}
	// 아직 monitor 결과 없음 → 목록 유지
	if d := Decide(s); strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2") {
		t.Fatalf("등장만으로 넣지 않는다: %v", d.Publish[RoleReader].Hosts)
	}
	// 연속 1회 성공 → 아직(HealthyThreshold 2)
	k, p := probe(observation.LaneSource, "pg-3", observation.CoordinateName, host("pg-3"), "pg-3", true, true, 1, t0)
	s.Probes[k] = p
	if d := Decide(s); len(d.Publish[RoleReader].Hosts) != 2 {
		t.Fatalf("health gate 전: %v", d.Publish[RoleReader].Hosts)
	}
	p.Level.Count = 2
	s.Probes[k] = p
	d := Decide(s)
	if strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2")+","+host("pg-3") {
		t.Fatalf("gate 통과 뒤 이름순 추가: %v", d.Publish[RoleReader].Hosts)
	}
}

func TestReaderFlapKeepsListAndLastHostStays(t *testing.T) {
	s := snap(t0)
	// pg-2 가 연속 2회 실패(threshold 3) → 유지
	k, p := probe(observation.LaneSource, "pg-2", observation.CoordinateName, host("pg-2"), "pg-2", false, false, 2, t0)
	s.Probes[k] = p
	if d := Decide(s); len(d.Publish[RoleReader].Hosts) != 2 {
		t.Fatalf("flap 은 목록을 흔들지 않는다: %v", d.Publish[RoleReader].Hosts)
	}
	// 연속 3회·30초 → 제거
	p.Level.Count = 3
	s.Probes[k] = p
	if d := Decide(s); strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1") {
		t.Fatalf("unhealthy gate 통과 → 제거: %v", d.Publish[RoleReader].Hosts)
	}
	// pg-1 도 unhealthy → 마지막 host 는 빼지 않는다 → writer fallback? 아니다: 건강한 reader 가 없으면 writer fallback.
	k1, p1 := probe(observation.LaneSource, "pg-1", observation.CoordinateName, host("pg-1"), "pg-1", false, false, 3, t0)
	s.Probes[k1] = p1
	d := Decide(s)
	if strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-0") {
		t.Fatalf("reader 전멸 → writer fallback: %v", d.Publish[RoleReader].Hosts)
	}
	found := false
	for _, c := range d.Status.Conditions {
		if c.Type == "ReaderFallback" && c.Status {
			found = true
		}
	}
	if !found {
		t.Errorf("ReaderFallback condition 이 참이어야 한다")
	}
}

func TestReaderUnknownHealthKeepsPublished(t *testing.T) {
	s := snap(t0.Add(time.Hour)) // 모든 probe 가 1시간 전 → stale → Unknown
	for k, p := range s.Probes {
		p.Last.ObservedAt = t0
		p.ObservedAt = t0
		s.Probes[k] = p
	}
	d := Decide(s)
	if strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2") {
		t.Fatalf("Unknown 이면 현재 게시 유지: %v", d.Publish[RoleReader].Hosts)
	}
}

func TestWriterFailoverFourCommits(t *testing.T) {
	s := snap(t0)
	// 새 writer pg-1, 이전 writer pg-0 은 목록에서 사라짐(2멤버처럼 reader 비어 보임)
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: gen(6, 5432, nil, "pg-1"),
		LatestAttempt: observation.Attempt{ObservedAt: t0, Checked: true}, Missing: map[string]observation.Missing{"pg-0": {Count: 1, Since: t0}, "pg-2": {Count: 1, Since: t0}}}
	k, p := probe(observation.LaneSource, "pg-1", observation.CoordinateName, host("pg-1"), "pg-1", true, false, 5, t0)
	s.Probes[k] = p
	s.Options.DropOldWriterConnections = true

	// tick 1: Switch/Started. writer 게시(reloadKill, generation 4). reader 는 축소 금지 → 현재 목록 유지, fallback 필요 없음.
	d := Decide(s)
	c := d.Status.Transition
	if c == nil || c.Transition != TransitionWriterChange || c.Phase != PhaseSwitch || c.Step != StepStarted {
		t.Fatalf("Switch/Started: %+v", c)
	}
	w := d.Publish[RoleWriter]
	if strings.Join(w.Hosts, ",") != host("pg-1") || w.Mode != ModeReloadKill || w.Generation != 4 {
		t.Fatalf("writer 게시: %+v", w)
	}
	if _, ok := d.Publish[RoleReader]; ok {
		t.Fatalf("창 안에서 reader 를 줄이지 않는다: %+v", d.Publish[RoleReader])
	}
	if d.NextTick != 100*time.Millisecond || d.Observation.Monitor.Every != 100*time.Millisecond || d.Observation.Source.Every != 3*time.Second {
		t.Fatalf("창 안 가속: tick=%v monitor=%v discovery=%v", d.NextTick, d.Observation.Monitor.Every, d.Observation.Source.Every)
	}
	apply(&s, d)

	// tick 2: Ack 미수렴 → 같은 Receipt 재생, 머문다
	s.Now = t0.Add(time.Second)
	d = Decide(s)
	if d.Status.Transition.Step != StepStarted || d.Publish[RoleWriter].Generation != 4 {
		t.Fatalf("Ack 전에는 Started 에 머물고 같은 목표를 재생: %+v", d.Status.Transition)
	}
	// tick 3: writer Ack 수렴 → Switch/Done
	ack(&s, RoleWriter, 4)
	s.Now = t0.Add(2 * time.Second)
	d = Decide(s)
	if d.Status.Transition.Step != StepDone || d.Status.Transition.Writer.Published[RoleWriter].ConvergedGeneration != 4 {
		t.Fatalf("Switch/Done: %+v", d.Status.Transition)
	}
	apply(&s, d)
	doneAt := s.Now

	// tick 4: 창 안. 이전 writer 부재 → RDS Refresh 요청. 30초 전이고 복귀 없음 → 머문다.
	s.Now = doneAt.Add(5 * time.Second)
	d = Decide(s)
	if d.RefreshRDS.IsZero() || d.Status.Transition.Phase != PhaseSwitch {
		t.Fatalf("부재 관측 → Refresh, 창 유지: refresh=%v cursor=%+v", d.RefreshRDS, d.Status.Transition)
	}
	// tick 5: 이전 writer 가 reader 로 복귀 + health 통과 → Settle/Started 로 전체 목록 재계산 (pg-0, pg-2 건강 / 새 writer 제외)
	s.Now = doneAt.Add(10 * time.Second)
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: gen(7, 5432, nil, "pg-1", "pg-0", "pg-2"), LatestAttempt: observation.Attempt{ObservedAt: s.Now, Checked: true}}
	for _, id := range []string{"pg-0", "pg-2"} {
		k, p := probe(observation.LaneSource, id, observation.CoordinateName, host(id), id, true, true, 3, s.Now)
		s.Probes[k] = p
	}
	k, p = probe(observation.LaneSource, "pg-1", observation.CoordinateName, host("pg-1"), "pg-1", true, false, 5, s.Now)
	s.Probes[k] = p
	d = Decide(s)
	if d.Status.Transition.Phase != PhaseSettle || d.Status.Transition.Step != StepStarted {
		t.Fatalf("복귀 → Settle/Started: %+v", d.Status.Transition)
	}
	if r := d.Publish[RoleReader]; strings.Join(r.Hosts, ",") != host("pg-0")+","+host("pg-2") || r.Generation != 8 {
		t.Fatalf("Settle 은 전체 목록 재계산: %+v", r)
	}
	apply(&s, d)
	// tick 6: reader Ack → Settle/Done, EndedAt, 주기 복원
	ack(&s, RoleReader, 8)
	s.Now = s.Now.Add(time.Second)
	d = Decide(s)
	c = d.Status.Transition
	if c.Step != StepDone || c.EndedAt.IsZero() || d.NextTick != time.Second {
		t.Fatalf("Settle/Done 과 종료: %+v next=%v", c, d.NextTick)
	}
}

func TestWriterWindowExpiresWithoutRDS(t *testing.T) {
	s := snap(t0)
	s.Transition = &Cursor{Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepDone, Since: t0.Add(-31 * time.Second), OpenedAt: t0.Add(-40 * time.Second),
		Writer: &WriterChangePayload{NewWriter: host("pg-0"), OldWriter: host("pg-9"), Published: map[Role]Receipt{RoleWriter: {ContractVersion: 1, Generation: 3, Hosts: []string{host("pg-0")}, Port: 5432, Mode: ModeReload, ConvergedGeneration: 3}}}}
	d := Decide(s)
	if d.Status.Transition.Phase != PhaseSettle || strings.Join(d.Publish[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2") {
		t.Fatalf("30초 만료 → Settle: %+v %v", d.Status.Transition, d.Publish[RoleReader].Hosts)
	}
}

func TestSecondFailoverReplacesCursor(t *testing.T) {
	s := snap(t0)
	s.Transition = &Cursor{Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted, Since: t0, OpenedAt: t0,
		Writer: &WriterChangePayload{NewWriter: host("pg-1"), OldWriter: host("pg-0"), Published: map[Role]Receipt{RoleWriter: {ContractVersion: 1, Generation: 4, Hosts: []string{host("pg-1")}, Port: 5432, Mode: ModeReload}}}}
	// SQL 이 pg-2 를 writer 로 확정
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: gen(8, 5432, nil, "pg-2", "pg-1"), LatestAttempt: observation.Attempt{ObservedAt: t0, Checked: true}}
	k2, p2 := probe(observation.LaneSource, "pg-2", observation.CoordinateName, host("pg-2"), "pg-2", true, false, 5, t0) // 새 writer 는 쓰기 가능
	s.Probes[k2] = p2
	d := Decide(s)
	c := d.Status.Transition
	if c.Writer.NewWriter != host("pg-2") || c.Step != StepStarted || d.Publish[RoleWriter].Hosts[0] != host("pg-2") {
		t.Fatalf("최신 writer 로 cursor 교체: %+v", c)
	}
}

func TestWriterVetoByReadOnlyMonitor(t *testing.T) {
	s := snap(t0)
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: gen(6, 5432, nil, "pg-1", "pg-0"), LatestAttempt: observation.Attempt{ObservedAt: t0, Checked: true}}
	k, p := probe(observation.LaneSource, "pg-1", observation.CoordinateName, host("pg-1"), "pg-1", true, true, 5, t0) // read-only
	s.Probes[k] = p
	d := Decide(s)
	if d.Status.Transition != nil {
		t.Fatalf("Fresh 한 read-only 응답이면 writer 게시를 거부한다: %+v", d.Status.Transition)
	}
}

func TestGateClosedWhenKubernetesUnknownOrSpecRejected(t *testing.T) {
	s := snap(t0)
	s.Kubernetes = nil
	d := Decide(s)
	if d.Gate.State != GateClosed || len(d.Publish) != 0 || d.Workload || len(d.Reclaim) != 0 {
		t.Fatalf("관측 불완전 → Closed: %+v", d)
	}
	s = snap(t0)
	s.CR.SpecRejected = []string{"reserved volume name: config"}
	d = Decide(s)
	if d.Gate.State != GateClosed {
		t.Fatalf("SpecRejected → Closed")
	}
	for _, c := range d.Status.Conditions {
		if c.Type == "SpecAccepted" && (c.Status || c.Reason != "SpecRejected" || !strings.Contains(c.Message, "reserved")) {
			t.Fatalf("SpecAccepted condition: %+v", c)
		}
	}
}

func TestContractMismatchFreezesThenApprovedCutover(t *testing.T) {
	s := snap(t0)
	rf := s.Kubernetes.Roles[RoleReader]
	rf.Pods[0].AckState = AckVersion // 옛 Contract Pod
	s.Kubernetes.Roles[RoleReader] = rf
	d := Decide(s)
	if d.Gate.State != GateClosed || len(d.Publish) != 0 || len(d.Reclaim) != 0 {
		t.Fatalf("불일치·승인 없음 → 동결: %+v", d.Gate)
	}
	// 허가 edge 도착 → 최소 envelope 승인, ConsumeAfterStatus. (같은 tick 에 image 근거가 있으면 target 도 채운다)
	s.Manager.Image = "agent:v2" // 새 release 의 Manager 가 리더다. 목표 image 는 v2
	s.Approval = &ApprovalEvent{ID: "startup-1", Source: "startup", OccurredAt: t0}
	d = Decide(s)
	if d.Approval != ApprovalConsumeAfterStatus || d.Status.Collect.AgentApproval == nil || d.Status.Collect.AgentApproval.Outcome != ApprovalApproved {
		t.Fatalf("승인 기록: %+v", d.Status.Collect)
	}
	ro := d.Status.Collect.AgentRollout
	if ro == nil || ro.ApprovalID != "startup-1" || ro.Policy != "rollout" || ro.Image != "agent:v2" || ro.TargetContract != 1 || len(ro.CutoverDesired) != 2 {
		t.Fatalf("rollout envelope + target + cutover Desired: %+v", ro)
	}
	if ro.CutoverDesired[RoleReader].Generation != 1 || strings.Join(ro.CutoverDesired[RoleReader].Hosts, ",") != host("pg-1")+","+host("pg-2") {
		t.Fatalf("cutover Desired 는 desiredGeneration=1 의 현재 최종 상태: %+v", ro.CutoverDesired[RoleReader])
	}
	if d.Gate.State != GateAgentCutoverOnly {
		t.Fatalf("cutover 준비 완료 → AgentCutoverOnly: %+v", d.Gate)
	}
	apply(&s, d)
	if s.Approval != nil {
		t.Fatalf("latch 가 소비돼야 한다")
	}
	// 다음 tick: reader 부터. 현행 key 가 이미 있으므로 image patch 부터.
	d = Decide(s)
	if d.AgentImage[RoleReader] != "agent:v2" || d.AgentImage[RoleWriter] != "" {
		t.Fatalf("reader 먼저 image patch: %+v", d.AgentImage)
	}
	// 같은 edge 를 다시 받아도 재승인하지 않는다
	s.Approval = &ApprovalEvent{ID: "startup-1", Source: "startup", OccurredAt: t0}
	d = Decide(s)
	if d.Status.Collect.AgentApproval.ID != "startup-1" || d.Approval != ApprovalRetain {
		t.Fatalf("같은 ID 는 새 사건이 아니다")
	}
}

func TestApprovalRejectedWhenTopologyActiveOrPolicyNone(t *testing.T) {
	s := snap(t0)
	s.Options.UpgradePolicy = "none"
	s.Approval = &ApprovalEvent{ID: "cron-1", Source: "cron", OccurredAt: t0}
	d := Decide(s)
	if a := d.Status.Collect.AgentApproval; a == nil || a.Outcome != ApprovalRejected || a.Reason != "PolicyNone" || d.Status.Collect.AgentRollout != nil {
		t.Fatalf("policy none → Rejected: %+v", d.Status.Collect)
	}
	s = snap(t0)
	s.Transition = &Cursor{Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted, Since: t0, OpenedAt: t0,
		Writer: &WriterChangePayload{NewWriter: host("pg-0"), Published: map[Role]Receipt{RoleWriter: {ContractVersion: 1, Generation: 3, Hosts: []string{host("pg-0")}, Port: 5432, Mode: ModeReload}}}}
	s.Approval = &ApprovalEvent{ID: "cron-2", Source: "cron", OccurredAt: t0}
	d = Decide(s)
	if a := d.Status.Collect.AgentApproval; a == nil || a.Reason != "TopologyActive" {
		t.Fatalf("전환 열림 → TopologyActive: %+v", d.Status.Collect)
	}
}

func TestFirstDeploymentGetsTargetImageEvenUnderPolicyNone(t *testing.T) {
	// 새 CR: Deployment 가 없다. 만드는 것은 교체가 아니므로 policy none 이어도 목표 image 로 만든다(D-54).
	s := snap(t0)
	s.Options.UpgradePolicy = "none"
	s.Kubernetes = &KubernetesFacts{Roles: map[Role]RoleFacts{RoleWriter: {}, RoleReader: {}}}
	d := Decide(s)
	if !d.Workload || d.AgentImage[RoleWriter] != "agent:v1" || d.AgentImage[RoleReader] != "agent:v1" {
		t.Fatalf("첫 생성은 Manager image(spec pin 없음)로: workload=%v images=%v gate=%+v", d.Workload, d.AgentImage, d.Gate)
	}
	s.Options.AgentImage = "agent:pinned"
	if d = Decide(s); d.AgentImage[RoleWriter] != "agent:pinned" {
		t.Fatalf("spec pin 이 우선: %v", d.AgentImage)
	}
	// Manager 근거가 없고 pin 도 없으면 만들지 않고 이유를 남긴다.
	s.Options.AgentImage = ""
	s.Manager = ManagerFacts{}
	d = Decide(s)
	if len(d.AgentImage) != 0 || len(d.Gate.Reasons) == 0 {
		t.Fatalf("근거 없이는 image 를 정하지 않는다: %v %+v", d.AgentImage, d.Gate)
	}
	// Deployment 가 이미 있으면 none 은 보존이다(image 허가 없음).
	s = snap(t0)
	s.Options.UpgradePolicy = "none"
	s.Options.AgentImage = "agent:v9"
	if d = Decide(s); len(d.AgentImage) != 0 {
		t.Fatalf("있는 Deployment 의 image 는 none 에서 바꾸지 않는다: %v", d.AgentImage)
	}
}

func TestSmartRolloutGoesReaderThenWriter(t *testing.T) {
	s := snap(t0)
	s.Options.UpgradePolicy = "smart"
	s.Options.AgentImage = "agent:v2"
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "x", Policy: "smart", Image: "agent:v2", TargetContract: 1}
	d := Decide(s)
	if d.AgentImage[RoleReader] != "agent:v2" || d.AgentImage[RoleWriter] != "" {
		t.Fatalf("smart 는 reader 먼저: %+v", d.AgentImage)
	}
	// reader 수렴(image·Ack·Ready) → writer
	rf := s.Kubernetes.Roles[RoleReader]
	rf.Deployment.AgentImage = "agent:v2"
	for i := range rf.Pods {
		rf.Pods[i].AgentImage = "agent:v2"
	}
	s.Kubernetes.Roles[RoleReader] = rf
	d = Decide(s)
	if d.AgentImage[RoleWriter] != "agent:v2" || d.AgentImage[RoleReader] != "" {
		t.Fatalf("reader 수렴 뒤 writer: %+v", d.AgentImage)
	}
	rf = s.Kubernetes.Roles[RoleWriter]
	rf.Deployment.AgentImage = "agent:v2"
	rf.Pods[0].AgentImage = "agent:v2"
	s.Kubernetes.Roles[RoleWriter] = rf
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || len(d.AgentImage) != 0 {
		t.Fatalf("모두 수렴 → 승인 삭제: %+v", d.Status.Collect.AgentRollout)
	}
}

func TestReclaimKeepsOneReadyPodAndUsesLaterClock(t *testing.T) {
	s := snap(t0)
	rf := s.Kubernetes.Roles[RoleReader]
	rf.Pods[1].AckState = AckAbsent // r-1 이 Ack 없음
	rf.ConfigMap.Keys[1] = PublishedFacts{Generation: 7, Hosts: rf.ConfigMap.Keys[1].Hosts, Port: 5432, Mode: ModeReload, ServerTLSMode: "verify-full", PublishedAt: t0.Add(-4 * time.Minute)}
	s.Kubernetes.Roles[RoleReader] = rf
	d := Decide(s)
	if len(d.Reclaim) != 0 || d.NextTick != time.Second {
		t.Fatalf("timeout 전에는 회수하지 않는다. NextTick 은 회수 시각(1m)과 reconcile 주기(1s) 중 짧은 쪽: %v next=%v", d.Reclaim, d.NextTick)
	}
	s.Now = t0.Add(2 * time.Minute)
	d = Decide(s)
	if len(d.Reclaim) != 1 || d.Reclaim[0].Name != "r-1" || d.Reclaim[0].UID != "r-1-uid" {
		t.Fatalf("timeout 뒤 UID 와 함께 회수: %v", d.Reclaim)
	}
	// 둘 다 Ack 없음(둘 다 멈춤) → Ready 하나는 남기고 하나만 회수한다. 다음 tick 이 새 Pod 의 Ack 를 본 뒤 남은 하나를 바꾼다.
	rf.Pods[0].AckState = AckAbsent
	s.Kubernetes.Roles[RoleReader] = rf
	if d = Decide(s); len(d.Reclaim) != 1 || d.Reclaim[0].Name != "r-0" {
		t.Fatalf("역할의 Ready serving Pod 하나는 남기고 하나만 회수: %v", d.Reclaim)
	}
	// Ready 가 하나뿐이면 그것은 회수하지 않는다
	rf.Pods[1].Ready = false
	s.Kubernetes.Roles[RoleReader] = rf
	if d = Decide(s); len(d.Reclaim) != 1 || d.Reclaim[0].Name != "r-1" {
		t.Fatalf("Ready 아닌 Pod 는 회수하되 마지막 Ready 는 남긴다: %v", d.Reclaim)
	}
}
