package control

import (
	"testing"
	"time"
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
		Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1, Generation: 2, ObservedGeneration: 2}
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
	s := agentSnapshot(UpgradeSmart)
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		s.Kubernetes.Groups[g] = gf
	}
	d := Decide(s)
	if d.Gate.State != GateClosed || len(d.Publish) != 0 || len(d.AgentImage) != 0 || d.Reclaim != nil || d.Workload {
		t.Fatalf("gate=%v publish=%v images=%v", d.Gate, d.Publish, d.AgentImage)
	}
}

// clean cutover 를 reader → writer 순서로 tick 마다 한 단계씩 따라간다.
func TestCleanCutoverOneStepPerTick(t *testing.T) {
	s := agentSnapshot(UpgradeNone)
	s.Options.UpgradePolicy = UpgradeRollout
	// 모든 Pod 가 옛 Contract 를 Ack 하고, 현행(새) key 는 없고, 옛 key 만 남아 있다.
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		gf.ConfigMap = &ConfigMapFacts{Retained: map[int32]RetainedKeyFacts{0: {PublishedAt: t0}}}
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
		if _, add := d.Cutover[g]; add && d.Cutover[g].AddCurrentKey {
			t.Fatalf("%s: an existing key must not be added again", g)
		}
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
