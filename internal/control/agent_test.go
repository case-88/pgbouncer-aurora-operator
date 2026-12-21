package control

import (
	"reflect"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// agentSnapshot 은 안정 상태에서 모든 그룹이 oldImage 로 수렴한 Snapshot 이다.
func agentSnapshot(policy UpgradePolicy) Snapshot {
	s := stableWorld().snapshot()
	s.Options.UpgradePolicy = policy
	s.Options.PodReclaimTimeout = 5 * time.Minute
	s.Manager = ManagerFacts{Image: "agent:1.5.0", ReadyLatestLeader: true}
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.4.0")
		s.Kubernetes.Groups[g] = gf
	}
	return s
}

// setImage 는 그룹이 image 로 rollout 을 끝낸 상태로 만든다.
func setImage(gf *GroupFacts, image string) {
	gf.Deployment = &DeploymentFacts{AgentImage: image, AgentInitImage: image,
		Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, Generation: 2, ObservedGeneration: 2}
	for i := range gf.Pods {
		gf.Pods[i].AgentImage = image
	}
}

func edge(id string) *ApprovalEvent {
	return &ApprovalEvent{ID: id, Source: "cron", OccurredAt: t0}
}

// next 는 Decision 의 status 를 다음 tick 의 입력으로 옮긴다(조건부 commit 성공을 가정).
func next(s Snapshot, d Decision) Snapshot {
	s.Collect = d.Status.Collect
	s.Transition = d.Status.Transition
	if d.Approval == ApprovalConsumeAfterStatus {
		s.Approval = nil
	}
	return s
}

func TestApprovalRejectedWhenPolicyNone(t *testing.T) {
	s := agentSnapshot(UpgradeNone)
	s.Approval = edge("cron-1")
	d := Decide(s)
	a := d.Status.Collect.AgentApproval
	if a == nil || a.Outcome != ApprovalRejected || a.Reason != ReasonPolicyNone {
		t.Fatalf("approval = %+v", a)
	}
	if d.Approval != ApprovalConsumeAfterStatus || len(d.AgentImage) != 0 || d.Status.Collect.AgentRollout != nil {
		t.Fatalf("action=%q images=%v rollout=%+v", d.Approval, d.AgentImage, d.Status.Collect.AgentRollout)
	}
	t.Logf("approval=%s/%s action=%s imageGroups=%d", a.Outcome, a.Reason, d.Approval, len(d.AgentImage))
}

func TestApprovalRejections(t *testing.T) {
	// 진행 중 승인
	s := agentSnapshot(UpgradeSmart)
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-0", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-0", Policy: UpgradeSmart, Image: "agent:1.5.0", TargetContract: 1}
	s.Approval = edge("cron-1")
	d := Decide(s)
	if a := d.Status.Collect.AgentApproval; a.Outcome != ApprovalRejected || a.Reason != ReasonRolloutInProgress {
		t.Fatalf("rollout-in-progress: %+v", a)
	}
	if r := d.Status.Collect.AgentRollout; r == nil || r.ApprovalID != "cron-0" {
		t.Fatalf("the running rollout must be kept: %+v", r)
	}

	// Contract 일치 + 전환 열림
	w := stableWorld()
	w.writer = "orders-2"
	w.health["orders-2"] = up(false)
	w.health["orders-1"] = up(true)
	s = w.snapshot()
	s.Options.UpgradePolicy = UpgradeSmart
	s.Manager = ManagerFacts{Image: "agent:1.5.0", ReadyLatestLeader: true}
	s.Approval = edge("cron-1")
	d = Decide(s)
	if !d.Status.Transition.Active() {
		t.Fatal("fixture: a writer change window must be open")
	}
	if a := d.Status.Collect.AgentApproval; a.Outcome != ApprovalRejected || a.Reason != ReasonTopologyActive {
		t.Fatalf("topology-active: %+v", a)
	}

	// 같은 ID 는 다시 판정하지 않는다
	s = agentSnapshot(UpgradeNone)
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalRejected, Reason: ReasonPolicyNone}
	s.Approval = edge("cron-1")
	d = Decide(s)
	if d.Approval != ApprovalRetain || len(d.AgentImage) != 0 {
		t.Fatalf("same-id: imageGroups=%d approvalAction=%q", len(d.AgentImage), d.Approval)
	}
}

func TestAgentNoEvidenceReason(t *testing.T) {
	s := agentSnapshot(UpgradeSmart)
	s.Manager.ReadyLatestLeader = false
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeSmart}
	d := Decide(s)
	if len(d.AgentImage) != 0 {
		t.Fatalf("no evidence must not patch images: %v", d.AgentImage)
	}
	found := false
	for _, r := range d.Gate.Reasons {
		if r == "agent target image has no evidence: manager pod is not the ready latest-revision leader" {
			found = true
		}
	}
	if !found {
		t.Fatalf("reasons = %v", d.Gate.Reasons)
	}
	if r := d.Status.Collect.AgentRollout; r == nil || r.Image != "" {
		t.Fatalf("the envelope must stay without a target: %+v", r)
	}
}

func TestSmartRolloutConvergesGroupByGroup(t *testing.T) {
	s := agentSnapshot(UpgradeSmart)
	s.Approval = edge("cron-1")

	// tick1: 승인만
	d := Decide(s)
	if a := d.Status.Collect.AgentApproval; a.Outcome != ApprovalApproved || len(d.AgentImage) != 0 {
		t.Fatalf("tick1: approval=%+v images=%v", a, d.AgentImage)
	}
	if r := d.Status.Collect.AgentRollout; r == nil || r.Image != "" || r.Policy != UpgradeSmart {
		t.Fatalf("tick1 rollout = %+v", r)
	}
	if !d.HoldGroupCreate {
		t.Fatal("an active approval must hold new group creation")
	}

	// tick2: 목표를 채우고 reader 그룹 하나만
	s = next(s, d)
	d = Decide(s)
	if r := d.Status.Collect.AgentRollout; r.Image != "agent:1.5.0" || r.TargetContract != 1 {
		t.Fatalf("tick2 rollout = %+v", r)
	}
	if len(d.AgentImage) != 1 || d.AgentImage[defaultReaderGroup] != "agent:1.5.0" {
		t.Fatalf("tick2 images = %v", d.AgentImage)
	}

	// reader 가 Ready 지만 Ack 가 아직 옛 세대면 writer 로 가지 않는다
	s = next(s, d)
	gf := s.Kubernetes.Groups[defaultReaderGroup]
	setImage(&gf, "agent:1.5.0")
	gf.Pods[0].AckState = AckAbsent
	s.Kubernetes.Groups[defaultReaderGroup] = gf
	d = Decide(s)
	if _, ok := d.AgentImage[writerGroup]; ok {
		t.Fatalf("writer must wait for reader acks: %v", d.AgentImage)
	}

	// tick3: reader 수렴 → writer
	gf.Pods[0].AckState = AckOK
	s.Kubernetes.Groups[defaultReaderGroup] = gf
	d = Decide(s)
	if len(d.AgentImage) != 1 || d.AgentImage[writerGroup] != "agent:1.5.0" {
		t.Fatalf("tick3 images = %v", d.AgentImage)
	}

	// tick4: 전부 수렴 → rollout 삭제, 승인 기록은 남는다
	s = next(s, d)
	wf := s.Kubernetes.Groups[writerGroup]
	setImage(&wf, "agent:1.5.0")
	s.Kubernetes.Groups[writerGroup] = wf
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || d.Status.Collect.AgentApproval == nil || d.HoldGroupCreate {
		t.Fatalf("tick4: rollout=%+v approval=%+v hold=%v", d.Status.Collect.AgentRollout, d.Status.Collect.AgentApproval, d.HoldGroupCreate)
	}
}

// 전환이 열리면 승인된 교체도 image patch 를 멈추고 기록은 보존한다.
func TestRolloutPausesWhileTopologyOpen(t *testing.T) {
	w := stableWorld()
	w.writer = "orders-2"
	w.health["orders-2"] = up(false)
	w.health["orders-1"] = up(true)
	s := w.snapshot()
	s.Options.UpgradePolicy = UpgradeRollout
	s.Manager = ManagerFacts{Image: "agent:1.5.0", ReadyLatestLeader: true}
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeRollout, Image: "agent:1.5.0", TargetContract: 1}
	d := Decide(s)
	if len(d.AgentImage) != 0 || d.Status.Collect.AgentRollout == nil {
		t.Fatalf("images=%v rollout=%+v", d.AgentImage, d.Status.Collect.AgentRollout)
	}
}

func reclaimTick(pods map[PgBouncerGroup][]PodFacts, published map[PgBouncerGroup]*PublishedFacts) Tick {
	return Tick{
		Now: t0, ContractVersion: 1,
		Options:  Options{PodReclaimTimeout: 5 * time.Minute},
		Evidence: Evidence{Serving: pods, Published: published},
	}
}

func TestReclaimSkipsUnknownPublishTime(t *testing.T) {
	old := t0.Add(-time.Hour)
	tk := reclaimTick(map[PgBouncerGroup][]PodFacts{
		writerGroup: {
			{Name: "writer-a", UID: "uid-a", CreatedAt: old, Ready: true, AckState: AckOK, AckGeneration: 3},
			{Name: "writer-b", UID: "uid-b", CreatedAt: old, Ready: true, AckState: AckAbsent},
		},
		defaultReaderGroup: {
			{Name: "reader-a", UID: "uid-c", CreatedAt: old, Ready: true, AckState: AckOK, AckGeneration: 1},
			{Name: "reader-b", UID: "uid-d", CreatedAt: old, Ready: true, AckState: AckAbsent},
		},
	}, map[PgBouncerGroup]*PublishedFacts{
		writerGroup:        {Generation: 3, PublishedAt: t0.Add(-10 * time.Minute)},
		defaultReaderGroup: {Generation: 1},
	})
	refs, next := reclaim(tk, false)
	if len(refs) != 1 || refs[0] != (PodRef{Name: "writer-b", UID: "uid-b"}) || next != 0 {
		t.Fatalf("reclaim=%v next=%v", refs, next)
	}
	if refs, _ := reclaim(tk, true); refs != nil {
		t.Fatalf("an open transition must not reclaim: %v", refs)
	}
	tk.Evidence.ContractMismatch = true
	if refs, _ := reclaim(tk, false); refs != nil {
		t.Fatalf("a contract mismatch must not reclaim: %v", refs)
	}
}

func TestReclaimKeepsLastReadyPod(t *testing.T) {
	tk := reclaimTick(map[PgBouncerGroup][]PodFacts{
		writerGroup: {
			{Name: "writer-a", UID: "uid-a", CreatedAt: t0.Add(-time.Hour), Ready: true, AckState: AckAbsent},
			{Name: "writer-b", UID: "uid-b", CreatedAt: t0.Add(-time.Hour), Ready: false, AckState: AckAbsent},
		},
	}, map[PgBouncerGroup]*PublishedFacts{writerGroup: {Generation: 3, PublishedAt: t0.Add(-time.Hour)}})
	refs, _ := reclaim(tk, false)
	if len(refs) != 1 || refs[0].Name != "writer-b" {
		t.Fatalf("only the not-ready pod may go, the last ready pod stays: %v", refs)
	}
}

func TestReclaimUsesLaterOfPodAndPublishTime(t *testing.T) {
	tk := reclaimTick(map[PgBouncerGroup][]PodFacts{
		writerGroup: {
			{Name: "writer-a", UID: "uid-a", CreatedAt: t0.Add(-time.Hour), Ready: true, AckState: AckOK, AckGeneration: 4},
			{Name: "writer-b", UID: "uid-b", CreatedAt: t0.Add(-time.Hour), Ready: true, AckState: AckOK, AckGeneration: 3},
		},
	}, map[PgBouncerGroup]*PublishedFacts{writerGroup: {Generation: 4, PublishedAt: t0.Add(-4 * time.Minute)}})
	refs, next := reclaim(tk, false)
	if len(refs) != 0 || next != time.Minute {
		t.Fatalf("reclaim=%v next=%v", refs, next)
	}
}

// Contract 불일치 + 승인 없음: gate 가 닫히고 topology cursor 는 그 자리에 머문다.
func TestContractMismatchWithoutApprovalFreezes(t *testing.T) {
	// 기다릴 이전 writer 가 없는 Switch/Done 창이다. 불일치가 없으면 이 tick 에 Settle/Started 로 넘어간다.
	cursor := &Cursor{Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepDone, Since: t0, OpenedAt: t0,
		Writer: &WriterChangePayload{NewWriter: host("orders-1"), Published: map[PgBouncerGroup]Receipt{
			writerGroup: {ContractVersion: 1, Generation: 7, Hosts: []string{host("orders-1")}, Port: 5432,
				Mode: ModeReload, ConvergedGeneration: 7},
		}}}
	s := agentSnapshot(UpgradeSmart)
	s.Transition = copyCursor(cursor)
	if c := Decide(s).Status.Transition; c.Phase != PhaseSettle || c.Step != StepStarted {
		t.Fatalf("fixture: without a mismatch the window must move to Settle/Started, got %s/%s", c.Phase, c.Step)
	}

	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		s.Kubernetes.Groups[g] = gf
	}
	d := Decide(s)
	if d.Gate.State != GateClosed || len(d.Publish) != 0 || len(d.AgentImage) != 0 || d.Reclaim != nil || d.Workload {
		t.Fatalf("gate=%v publish=%v images=%v", d.Gate, d.Publish, d.AgentImage)
	}
	if c := d.Status.Transition; !reflect.DeepEqual(c, cursor) {
		t.Fatalf("cursor moved under a contract mismatch:\n got %+v\nwant %+v", c, cursor)
	}
}

// clean cutover 를 reader → writer 순서로 tick 마다 한 단계씩 따라간다.
func TestCleanCutoverOneStepPerTick(t *testing.T) {
	s := agentSnapshot(UpgradeNone)
	s.Options.UpgradePolicy = UpgradeRollout
	// 모든 Pod 가 옛 Contract 를 Ack 하고, 현행(새) key 는 없고, 옛 key 만 남아 있다.
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		gf.ConfigMap = &ConfigMapFacts{Retained: map[int32]struct{}{0: {}}}
		s.Kubernetes.Groups[g] = gf
	}
	s.Approval = edge("start")
	d := Decide(s)
	if d.Status.Collect.AgentApproval.Outcome != ApprovalApproved {
		t.Fatalf("a contract mismatch must be approved: %+v", d.Status.Collect.AgentApproval)
	}

	type step struct {
		g   PgBouncerGroup
		act string
	}
	var got []step
	for i := 0; i < 12 && d.Status.Collect.AgentRollout != nil; i++ {
		s = next(s, d)
		d = Decide(s)
		if d.Gate.State != GateAgentCutoverOnly && d.Status.Collect.AgentRollout != nil {
			t.Fatalf("tick %d gate = %v", i, d.Gate)
		}
		if len(d.Publish) != 0 {
			t.Fatalf("tick %d publish must stay empty during cutover: %v", i, d.Publish)
		}
		for g, c := range d.Cutover {
			gf := s.Kubernetes.Groups[g]
			switch {
			case c.AddCurrentKey:
				got = append(got, step{g, "add"})
				pub := d.Status.Collect.AgentRollout.CutoverDesired[g]
				if pub.Generation != 1 || pub.ContractVersion != 1 {
					t.Fatalf("cutover key must start at generation 1: %+v", pub)
				}
				gf.ConfigMap.Current = &PublishedFacts{Generation: 1, Hosts: pub.Hosts, Port: pub.Port, Mode: pub.Mode, SettingsDigest: "d", PublishedAt: t0}
				gf.CutoverMatchesCurrent = true
			case c.RemoveOldKeys:
				got = append(got, step{g, "remove"})
				gf.ConfigMap.Retained = nil
			}
			s.Kubernetes.Groups[g] = gf
		}
		for g, img := range d.AgentImage {
			got = append(got, step{g, "image"})
			gf := s.Kubernetes.Groups[g]
			setImage(&gf, img)
			gf.Pods[0].AckState, gf.Pods[0].AckGeneration = AckOK, 1
			s.Kubernetes.Groups[g] = gf
		}
		if len(d.Cutover)+len(d.AgentImage) > 1 {
			t.Fatalf("tick %d moved more than one step: cutover=%v images=%v", i, d.Cutover, d.AgentImage)
		}
	}
	want := []step{
		{defaultReaderGroup, "add"}, {defaultReaderGroup, "image"}, {defaultReaderGroup, "remove"},
		{writerGroup, "add"}, {writerGroup, "image"}, {writerGroup, "remove"},
	}
	if len(got) != len(want) {
		t.Fatalf("steps = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("steps = %v", got)
		}
	}
	if d.Status.Collect.AgentRollout != nil {
		t.Fatalf("cutover must finish: %+v", d.Status.Collect.AgentRollout)
	}
}

// D-106: 현행 key 가 이미 있는 그룹에서 Ack 하나가 깨져도 cutover 목표는 그 key 자체다. 번호 1 로 되감아 충돌하지 않는다.
func TestCutoverKeepsExistingCurrentKey(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	for g, gf := range s.Kubernetes.Groups {
		gf.ConfigMap = &ConfigMapFacts{Current: &PublishedFacts{Generation: 5, Hosts: []string{host("orders-1")}, Port: 5432,
			Mode: ModeReload, SettingsDigest: "d", PublishedAt: t0}}
		gf.Pods[0].AckState = AckBroken
		s.Kubernetes.Groups[g] = gf
	}
	s.Approval = edge("start")
	d := Decide(s)
	s = next(s, d)
	d = Decide(s)
	r := d.Status.Collect.AgentRollout
	if r == nil || len(r.CutoverDesired) == 0 {
		t.Fatalf("cutover must start: %+v reasons=%v", r, d.Gate.Reasons)
	}
	for g, pub := range r.CutoverDesired {
		t.Logf("%s cutover desired gen=%d hosts=%v", g, pub.Generation, pub.Hosts)
		if pub.Generation != 5 {
			t.Fatalf("%s: cutover must keep the existing key generation, got %d", g, pub.Generation)
		}
	}
	// 고정 내용이 커밋된 다음 tick 부터 그룹 단계가 돈다. runtime 은 현행 key 가 고정 내용과 같다고 본다.
	// 이미 있는 key 를 다시 더하지 않고 첫 그룹의 image 단계로 간다.
	s = next(s, d)
	for g, gf := range s.Kubernetes.Groups {
		gf.CutoverMatchesCurrent = true
		s.Kubernetes.Groups[g] = gf
	}
	d = Decide(s)
	if len(d.Cutover) != 0 {
		t.Fatalf("an existing key must not be added again: %v", d.Cutover)
	}
	if len(d.AgentImage) != 1 || d.AgentImage[defaultReaderGroup] != "agent:1.5.0" {
		t.Fatalf("cutover must move on to the image step: images=%v reasons=%v", d.AgentImage, d.Gate.Reasons)
	}
}

// A6: Blue/Green 의 최신 Receipt 가 TargetIPPublished 쪽이면 그것을 재결속하고, 더 오래된 쪽이 최신으로 뒤집히지 않는다.
func TestRebindBlueGreenLatestReceipt(t *testing.T) {
	c := &Cursor{Transition: TransitionBlueGreen, Phase: PhaseSwitch, Step: StepDone, BlueGreen: &BlueGreenPayload{
		Published:         map[PgBouncerGroup]Receipt{writerGroup: {ContractVersion: 1, Generation: 3, Hosts: []string{"old"}}},
		TargetIPPublished: map[PgBouncerGroup]Receipt{writerGroup: {ContractVersion: 1, Generation: 4, Hosts: []string{"10.0.1.1"}}},
	}}
	rebindReceipts(c, 2, map[PgBouncerGroup]Publication{writerGroup: {Generation: 1}})
	r, _ := latestReceipt(c.BlueGreen, writerGroup)
	if r.Hosts[0] != "10.0.1.1" || r.Generation != 1 || r.ContractVersion != 2 {
		t.Fatalf("latest after rebind = %+v", r)
	}
}

// oldContractSnapshot 은 모든 Pod 가 옛 Contract 를 Ack 하고 옛 key 만 남은 세상이다(clean cutover 의 출발점).
func oldContractSnapshot() Snapshot {
	s := agentSnapshot(UpgradeRollout)
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		gf.ConfigMap = &ConfigMapFacts{Retained: map[int32]struct{}{0: {}}}
		s.Kubernetes.Groups[g] = gf
	}
	return s
}

// cutover 가 끝나는 tick(rollout 이 지워진다)에 Deployment 가 없는 spec 그룹이 있어도 멈추지 않고, 그 tick 에는
// image 를 내지 않는다 — 첫 생성은 cutover 가 끝난 뒤 평상시 경로가 한다(§5.11 5단계).
func TestCutoverDoneTickWithGroupWithoutDeployment(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	desired := map[PgBouncerGroup]Publication{}
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.5.0")
		gf.CutoverMatchesCurrent = true
		s.Kubernetes.Groups[g] = gf
		p := gf.ConfigMap.Current
		desired[g] = Publication{ContractVersion: 1, Generation: p.Generation, Hosts: p.Hosts, Port: p.Port, Mode: p.Mode}
	}
	s.Options.ReaderGroups = append(s.Options.ReaderGroups, ReaderGroupOptions{Name: "analytics"})
	s.Kubernetes.Groups[analyticsGroup] = GroupFacts{SpecSettingsDigest: "d"}
	s.Collect.AgentApproval = &AgentApproval{ID: "start", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "start", Policy: UpgradeRollout, Image: "agent:1.5.0",
		TargetContract: 1, CutoverDesired: desired}
	d := Decide(s)
	if d.Status.Collect.AgentRollout != nil || d.Gate.State != GateAgentCutoverOnly || len(d.AgentImage) != 0 {
		t.Fatalf("rollout=%+v gate=%s images=%v", d.Status.Collect.AgentRollout, d.Gate.State, d.AgentImage)
	}
}

// 넣을 reader 가 확실히 없는 그룹도 한 번도 게시하지 못했으면 닫힌 목록으로 고정하지 않고 cutover 목표에서 뺀다.
func TestCutoverSkipsNeverPublishedGroupWithoutReader(t *testing.T) {
	s := oldContractSnapshot()
	s.Options.ReaderGroups = append(s.Options.ReaderGroups, ReaderGroupOptions{Name: "az", Include: []string{"orders-9"}})
	az := GroupFacts{SpecSettingsDigest: "d", Pods: []PodFacts{{Name: "az-a", AckState: AckAbsent}}}
	setImage(&az, "agent:1.4.0")
	s.Kubernetes.Groups[azGroup] = az
	s.Approval = edge("start")
	d := Decide(s)
	s = next(s, d)
	d = Decide(s)
	if r := d.Status.Collect.AgentRollout; r == nil || len(r.CutoverDesired) != 2 {
		t.Fatalf("cutover must start without the group: %+v reasons=%v", r, d.Gate.Reasons)
	} else if _, ok := r.CutoverDesired[azGroup]; ok {
		t.Fatal("a never-published group without a reader was fixed into the cutover")
	}
}

// 한 번도 게시하지 못한 추가 reader 그룹(현행·옛 key 없음, 후보 없음)은 cutover 목표에서 빼고 시작한다. 그 그룹 때문에
// CR 전체의 cutover 가 얼지 않고, 나머지 그룹이 끝나면 cutover 도 끝난다(D-90).
func TestCutoverSkipsNeverPublishedReaderGroup(t *testing.T) {
	s := oldContractSnapshot()
	// zone 그룹: Deployment 는 있지만 그 AZ 의 reader 를 아직 모른다(RDS 없음). Pod 는 첫 게시를 기다린다.
	s.Options.ReaderGroups = append(s.Options.ReaderGroups, ReaderGroupOptions{Name: "az", Zone: "ap-northeast-2c"})
	az := GroupFacts{SpecSettingsDigest: "d", Pods: []PodFacts{{Name: "az-a", AckState: AckAbsent}}}
	setImage(&az, "agent:1.4.0")
	s.Kubernetes.Groups[azGroup] = az
	s.Approval = edge("start")
	d := Decide(s)
	s = next(s, d)
	d = Decide(s)
	r := d.Status.Collect.AgentRollout
	if r == nil || len(r.CutoverDesired) != 2 {
		t.Fatalf("cutover must start without the never-published group: %+v reasons=%v", r, d.Gate.Reasons)
	}
	if _, ok := r.CutoverDesired[azGroup]; ok {
		t.Fatal("a never-published group must not be fixed into the cutover")
	}
	s = next(s, d)
	for g, pub := range r.CutoverDesired {
		gf := s.Kubernetes.Groups[g]
		setImage(&gf, "agent:1.5.0")
		gf.ConfigMap = &ConfigMapFacts{Current: &PublishedFacts{Generation: pub.Generation, Hosts: pub.Hosts, Port: pub.Port,
			Mode: pub.Mode, SettingsDigest: "d", PublishedAt: t0}}
		gf.CutoverMatchesCurrent = true
		gf.Pods[0].AckState, gf.Pods[0].AckGeneration = AckOK, pub.Generation
		s.Kubernetes.Groups[g] = gf
	}
	d = Decide(s)
	// 고정한 그룹이 모두 끝나면 목표에서 뺀 그룹의 Deployment 도 목표 image 로 맞춘다. 그 Pod 의 Ready·Ack 는 기다리지 않는다.
	if d.Status.Collect.AgentRollout == nil || d.Gate.State != GateAgentCutoverOnly || len(d.AgentImage) != 1 || d.AgentImage[azGroup] != "agent:1.5.0" {
		t.Fatalf("never-published group image: rollout=%+v gate=%s images=%v reasons=%v",
			d.Status.Collect.AgentRollout, d.Gate.State, d.AgentImage, d.Gate.Reasons)
	}
	s = next(s, d)
	dep := *az.Deployment
	dep.AgentImage, dep.AgentInitImage = "agent:1.5.0", "agent:1.5.0"
	az.Deployment = &dep
	s.Kubernetes.Groups[azGroup] = az
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || d.Gate.State != GateAgentCutoverOnly || len(d.AgentImage) != 0 {
		t.Fatalf("cutover must finish: rollout=%+v gate=%s reasons=%v", d.Status.Collect.AgentRollout, d.Gate.State, d.Gate.Reasons)
	}
}

// Contract 가 같은 일반 교체에서 첫 게시 전 그룹(Deployment 는 있고 현행 key 가 없다)은 template 의 두 image 가 목표면
// 끝난 것으로 본다. 그 Pod 는 읽을 key 가 없어 Ready·Ack 가 없으므로, 수렴을 기다리면 교체가 끝나지 않고 smart 는
// writer 그룹까지 가지 못한다.
func TestReplacementCompletesForGroupAwaitingFirstKey(t *testing.T) {
	s := agentSnapshot(UpgradeSmart)
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.5.0")
		s.Kubernetes.Groups[g] = gf
	}
	s.Options.ReaderGroups = append(s.Options.ReaderGroups, ReaderGroupOptions{Name: "az", Zone: "ap-northeast-2c"})
	az := GroupFacts{SpecSettingsDigest: "d", Pods: []PodFacts{{Name: "az-a", AckState: AckAbsent}}}
	setImage(&az, "agent:1.4.0")
	s.Kubernetes.Groups[azGroup] = az
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeSmart, Image: "agent:1.5.0", TargetContract: 1}
	d := Decide(s)
	if len(d.AgentImage) != 1 || d.AgentImage[azGroup] != "agent:1.5.0" || d.Status.Collect.AgentRollout == nil {
		t.Fatalf("images=%v rollout=%+v", d.AgentImage, d.Status.Collect.AgentRollout)
	}
	s = next(s, d)
	dep := *az.Deployment
	dep.AgentImage, dep.AgentInitImage = "agent:1.5.0", "agent:1.5.0"
	az.Deployment = &dep
	s.Kubernetes.Groups[azGroup] = az
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || len(d.AgentImage) != 0 || d.HoldGroupCreate {
		t.Fatalf("rollout=%+v images=%v hold=%v", d.Status.Collect.AgentRollout, d.AgentImage, d.HoldGroupCreate)
	}
}

// 목표를 고정한 tick 에는 그룹 단계를 시작하지 않는다. runtime 의 CutoverMatchesCurrent 는 직전 status 의 고정 내용과
// 견준 값이라, 이 tick 에 단계를 돌리면 현행 key 가 있는 그룹이 거짓 충돌로 보인다(§5.11c 6.3).
func TestCutoverFixTickStartsNoStep(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckBroken
		s.Kubernetes.Groups[g] = gf
	}
	s.Approval = edge("start")
	d := Decide(s)
	d = Decide(next(s, d))
	if r := d.Status.Collect.AgentRollout; r == nil || len(r.CutoverDesired) == 0 {
		t.Fatalf("fixture: cutover desired must be fixed: %+v", r)
	}
	if len(d.Cutover) != 0 || len(d.AgentImage) != 0 || hasReason(d, "differs from the approved cutover desired") {
		t.Fatalf("fix tick: cutover=%v images=%v reasons=%v", d.Cutover, d.AgentImage, d.Gate.Reasons)
	}
}

// Kubernetes 사실을 모르는 tick 에는 허가 edge 를 판정·소비하지 않는다 — 그 tick 의 불일치 없음은 모름이다(4.2).
func TestApprovalRetainedWithoutKubernetes(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	s.Kubernetes = nil
	s.Approval = edge("cron-1")
	d := Decide(s)
	if d.Approval != ApprovalRetain || d.Status.Collect.AgentApproval != nil || d.Status.Collect.AgentRollout != nil {
		t.Fatalf("action=%q approval=%+v rollout=%+v", d.Approval, d.Status.Collect.AgentApproval, d.Status.Collect.AgentRollout)
	}
}

// 일반 교체 중 pin 이나 Manager Contract 가 승인 때와 달라지면 일시정지하지 않고, 같은 승인 ID 로 지금 spec 을 다시
// 승인한다. 목표 image 는 다음 tick 에 새로 준비한다(D-83 갱신).
func TestReplacementRestartsWhenApprovalBasisChanges(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	s.Options.AgentImage = "agent:1.6.0"
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeRollout, Image: "agent:1.5.0", TargetContract: 1}
	d := Decide(s)
	r := d.Status.Collect.AgentRollout
	if r == nil || r.ApprovalID != "cron-1" || r.SpecImageAtApproval != "agent:1.6.0" || r.Image != "" || len(d.AgentImage) != 0 {
		t.Fatalf("restart tick: rollout=%+v images=%v", r, d.AgentImage)
	}
	d = Decide(next(s, d))
	if r := d.Status.Collect.AgentRollout; r == nil || r.Image != "agent:1.6.0" || len(d.AgentImage) == 0 {
		t.Fatalf("next tick: rollout=%+v images=%v", r, d.AgentImage)
	}
	for g, img := range d.AgentImage {
		if img != "agent:1.6.0" {
			t.Fatalf("%s image = %s", g, img)
		}
	}

	s = agentSnapshot(UpgradeRollout)
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeRollout, Image: "agent:1.5.0", TargetContract: 2}
	if r := Decide(s).Status.Collect.AgentRollout; r == nil || r.Image != "" || r.TargetContract != 0 {
		t.Fatalf("contract change must restart the rollout: %+v", r)
	}
}

// cutover 중에는 pin 이 바뀌어도 취소하지 않고 승인 목표로 끝까지 간다.
func TestCutoverContinuesWhenPinChanges(t *testing.T) {
	s := oldContractSnapshot()
	desired := map[PgBouncerGroup]Publication{}
	for g := range s.Kubernetes.Groups {
		desired[g] = Publication{ContractVersion: 1, Generation: 1, Hosts: []string{host("orders-1")}, Port: 5432, Mode: ModeReload}
	}
	s.Options.AgentImage = "agent:1.6.0"
	s.Collect.AgentApproval = &AgentApproval{ID: "start", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "start", Policy: UpgradeRollout, Image: "agent:1.5.0",
		TargetContract: 1, CutoverDesired: desired}
	d := Decide(s)
	if a, ok := d.Cutover[defaultReaderGroup]; !ok || !a.AddCurrentKey {
		t.Fatalf("cutover must go on: cutover=%v reasons=%v", d.Cutover, d.Gate.Reasons)
	}
	if r := d.Status.Collect.AgentRollout; r == nil || r.Image != "agent:1.5.0" {
		t.Fatalf("the approved target must stay: %+v", r)
	}
}

// 종료 중(Terminating)인 옛 image Pod 는 교체 완료를 붙들지 않는다(§5.11c 5.2).
func TestReplacementIgnoresTerminatingOldPod(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.5.0")
		gf.Pods = append(gf.Pods, PodFacts{Name: g.String() + "-old", Deleting: true, AgentImage: "agent:1.4.0",
			AckState: AckOK, AckGeneration: gf.Pods[0].AckGeneration})
		s.Kubernetes.Groups[g] = gf
	}
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeRollout, Image: "agent:1.5.0", TargetContract: 1}
	d := Decide(s)
	if r := d.Status.Collect.AgentRollout; r != nil || len(d.AgentImage) != 0 {
		t.Fatalf("rollout=%+v images=%v", r, d.AgentImage)
	}
}

// cutover 목표의 reader 목록도 Fresh 근거로만 고정한다. 마지막 discovery 회차가 실패한 tick 에는 과거 성공 회차의
// 목록으로 새 key 를 고정하지 않고 기다린다(6.4).
func TestCutoverDesiredWaitsForLiveDiscovery(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	// 기본 reader 그룹만 옛 Contract 다: 현행 key 가 없고 옛 key 만 남았다. writer 그룹은 현행 key 가 있다.
	s.Kubernetes.Groups[defaultReaderGroup] = oldContractSnapshot().Kubernetes.Groups[defaultReaderGroup]
	s.Approval = edge("start")
	s = next(s, Decide(s))

	live := s.Discovery[observation.LaneSource]
	failed := live
	failed.LatestAttempt = observation.Attempt{ObservedAt: s.Now, Err: "timeout"}
	s.Discovery[observation.LaneSource] = failed
	d := Decide(s)
	if r := d.Status.Collect.AgentRollout; r == nil || len(r.CutoverDesired) != 0 || !hasReason(d, "cutover desired has no fresh evidence") {
		t.Fatalf("a failed discovery round must not fix the cutover desired: %+v reasons=%v", r, d.Gate.Reasons)
	}

	s.Discovery[observation.LaneSource] = live
	d = Decide(s)
	r := d.Status.Collect.AgentRollout
	if r == nil || !reflect.DeepEqual(r.CutoverDesired[defaultReaderGroup].Hosts, []string{host("orders-2"), host("orders-3")}) {
		t.Fatalf("a live discovery round fixes the reader list: %+v reasons=%v", r, d.Gate.Reasons)
	}
}

// cutover 는 목표 image 와 Ack 수렴만으로 끝난다. cutover 중 spec.agent 구성이 바뀌어 image 를 뺀 Agent 구성이
// Deployment 와 달라도(AgentConfigDrift) 그 그룹에 머물지 않는다 — cutover 범위의 gate 에서는 image patch 밖에 낼 수
// 없어 그 차이를 고칠 효과가 없다. 구성 차이는 cutover 가 끝나 gate 가 열린 뒤 평상시 workload 수렴이 맞춘다.
func TestCutoverFinishesDespiteAgentConfigDrift(t *testing.T) {
	s := agentSnapshot(UpgradeRollout)
	desired := map[PgBouncerGroup]Publication{}
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.5.0")
		gf.CutoverMatchesCurrent = true
		s.Kubernetes.Groups[g] = gf
		p := gf.ConfigMap.Current
		desired[g] = Publication{ContractVersion: 1, Generation: p.Generation, Hosts: p.Hosts, Port: p.Port, Mode: p.Mode}
	}
	// 기본 reader 그룹: image 는 이미 목표이고 Ack 도 수렴했다. 옛 key 가 남아 있고 Agent 구성 요약만 spec 과 다르다.
	gf := s.Kubernetes.Groups[defaultReaderGroup]
	gf.Deployment.AgentConfigHash, gf.SpecAgentConfigHash = "hash-at-approval", "hash-of-current-spec"
	gf.ConfigMap.Retained = map[int32]struct{}{0: {}}
	s.Kubernetes.Groups[defaultReaderGroup] = gf
	s.Collect.AgentApproval = &AgentApproval{ID: "start", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "start", Policy: UpgradeRollout, Image: "agent:1.5.0",
		TargetContract: 1, CutoverDesired: desired}
	if !refine(s).AgentConfigDrift[defaultReaderGroup] {
		t.Fatal("fixture: the reader group must have an agent config drift")
	}

	// 옛 key 정리로 넘어간다. image 가 이미 목표인 그룹에 image patch 를 되풀이하지 않는다.
	d := Decide(s)
	if a := d.Cutover[defaultReaderGroup]; !a.RemoveOldKeys || len(d.AgentImage) != 0 || d.Gate.State != GateAgentCutoverOnly {
		t.Fatalf("drift must not hold the cutover at the image step: cutover=%v images=%v gate=%s reasons=%v",
			d.Cutover, d.AgentImage, d.Gate.State, d.Gate.Reasons)
	}
	s = next(s, d)
	gf = s.Kubernetes.Groups[defaultReaderGroup]
	gf.ConfigMap.Retained = nil
	s.Kubernetes.Groups[defaultReaderGroup] = gf

	// 옛 key 가 사라지면 cutover 가 끝난다. drift 는 그대로 남아 있다.
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || d.Gate.State != GateAgentCutoverOnly || len(d.AgentImage) != 0 || len(d.Cutover) != 0 {
		t.Fatalf("cutover must finish: rollout=%+v gate=%s images=%v cutover=%v reasons=%v",
			d.Status.Collect.AgentRollout, d.Gate.State, d.AgentImage, d.Cutover, d.Gate.Reasons)
	}

	// 다음 tick 에 gate 가 열리고 workload 수렴이 허용된다. 남은 구성 차이는 이 수렴이 맞춘다.
	s = next(s, d)
	d = Decide(s)
	if d.Gate.State != GateOpen || !d.Workload || !refine(s).AgentConfigDrift[defaultReaderGroup] {
		t.Fatalf("after the cutover the gate must open for the workload convergence: gate=%s workload=%v reasons=%v",
			d.Gate.State, d.Workload, d.Gate.Reasons)
	}
}

// Contract 가 같은 일반 교체는 image 를 뺀 Agent 구성까지 맞아야 그 그룹을 끝난 것으로 본다. 구성 차이가 남은
// 그룹에는 image 를 계속 내고(gate 가 열려 있어 workload 수렴이 template 을 고친다), smart 는 다음 그룹으로 가지 않는다.
func TestReplacementWaitsForAgentConfigDrift(t *testing.T) {
	s := agentSnapshot(UpgradeSmart)
	for g, gf := range s.Kubernetes.Groups {
		setImage(&gf, "agent:1.5.0")
		s.Kubernetes.Groups[g] = gf
	}
	gf := s.Kubernetes.Groups[defaultReaderGroup]
	gf.Deployment.AgentConfigHash, gf.SpecAgentConfigHash = "hash-at-approval", "hash-of-current-spec"
	s.Kubernetes.Groups[defaultReaderGroup] = gf
	s.Collect.AgentApproval = &AgentApproval{ID: "cron-1", Outcome: ApprovalApproved}
	s.Collect.AgentRollout = &AgentRollout{ApprovalID: "cron-1", Policy: UpgradeSmart, Image: "agent:1.5.0", TargetContract: 1}
	d := Decide(s)
	if d.Status.Collect.AgentRollout == nil || len(d.AgentImage) != 1 || d.AgentImage[defaultReaderGroup] != "agent:1.5.0" ||
		d.Gate.State != GateOpen || !d.Workload {
		t.Fatalf("a drifted group is not converged: rollout=%+v images=%v gate=%s workload=%v",
			d.Status.Collect.AgentRollout, d.AgentImage, d.Gate.State, d.Workload)
	}

	// workload 수렴이 template 을 고쳐 요약이 같아지면 교체가 끝난다.
	s = next(s, d)
	gf = s.Kubernetes.Groups[defaultReaderGroup]
	gf.Deployment.AgentConfigHash = gf.SpecAgentConfigHash
	s.Kubernetes.Groups[defaultReaderGroup] = gf
	d = Decide(s)
	if d.Status.Collect.AgentRollout != nil || len(d.AgentImage) != 0 {
		t.Fatalf("replacement must finish once the drift is gone: rollout=%+v images=%v", d.Status.Collect.AgentRollout, d.AgentImage)
	}
}
