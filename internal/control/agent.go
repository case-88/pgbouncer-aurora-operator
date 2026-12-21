package control

import (
	"sort"
	"time"
)

// agentOutcome 은 이번 tick 의 Agent 축 결과다(§5.11c 3.3). Decide 가 status·gate 에 반영한다.
type agentOutcome struct {
	approval *AgentApproval // 커밋할 승인 기록. 변화가 없으면 입력의 사본
	rollout  *AgentRollout  // 커밋할 통행 권한과 목표. nil 이면 이 tick 에 지운다
	action   ApprovalAction
	// cutoverDone 은 모든 그룹의 옛 key 부재와 현행 Ack 수렴을 확인해 같은 status commit 에서
	// Receipt 재결속과 rollout 삭제를 함께 하는 tick 이다(6.5).
	cutoverDone bool
	reasons     []string
}

// agentDecide 는 허가 edge, 승인 기록, 관측으로 Agent 축을 판단한다(§5.11c).
// d 에는 AgentImage·Cutover 만 넣는다. Publish·gate·Reclaim·NextTick 은 Decide 가 정한다.
func agentDecide(t Tick, approval *ApprovalEvent, mgr ManagerFacts, k *KubernetesFacts,
	topologyOpen bool, d *Decision) agentOutcome {
	ev, o := t.Evidence, t.Options
	out := agentOutcome{
		approval: copyApproval(t.Collect.AgentApproval),
		rollout:  copyRollout(t.Collect.AgentRollout),
		action:   ApprovalRetain,
	}

	// ① 허가 edge. 기록된 ID 와 다른 순간만 판정한다. 승인·거절 모두 이 tick 에는 image 를 바꾸지 않는다(4.3).
	// Kubernetes 사실을 모르는 tick 에는 판정하지 않고 edge 를 유지한다(ApprovalRetain). 그 tick 의 ContractMismatch=false 는
	// "일치" 가 아니라 모름이라, 실제로는 승인할 불일치 edge 를 TopologyActive 로 거절·소비할 수 있다(4.2).
	if approval != nil && k != nil && (t.Collect.AgentApproval == nil || approval.ID != t.Collect.AgentApproval.ID) {
		rec := &AgentApproval{ID: approval.ID, Source: approval.Source, OccurredAt: approval.OccurredAt}
		switch {
		case o.UpgradePolicy == UpgradeNone:
			rec.Outcome, rec.Reason = ApprovalRejected, ReasonPolicyNone
		case out.rollout != nil:
			rec.Outcome, rec.Reason = ApprovalRejected, ReasonRolloutInProgress
		case !ev.ContractMismatch && topologyOpen:
			rec.Outcome, rec.Reason = ApprovalRejected, ReasonTopologyActive
		default:
			rec.Outcome = ApprovalApproved
			out.rollout = &AgentRollout{ApprovalID: approval.ID, Policy: o.UpgradePolicy, SpecImageAtApproval: o.AgentImage}
		}
		out.approval, out.action = rec, ApprovalConsumeAfterStatus
		return out
	}

	r := out.rollout
	if r == nil {
		return out
	}
	if r.CutoverOpaque {
		out.reasons = append(out.reasons, "approved cutover cannot be decoded by this manager: cutover paused")
		return out
	}
	cutover := len(r.CutoverDesired) > 0
	pinChanged := o.AgentImage != r.SpecImageAtApproval
	contractChanged := r.TargetContract != 0 && r.TargetContract != t.ContractVersion
	switch {
	case !cutover && (pinChanged || contractChanged):
		// 일반 교체 중 pin 이나 Manager Contract 가 승인 때와 달라졌다. 일시정지로 붙들지 않고 진행 중 교체를 취소한 뒤
		// 지금 spec 으로 다시 승인한다 — 같은 승인 ID 의 새 envelope 이고, 목표는 다음 tick 에 새로 준비한다(4.3).
		// 정책이 none 이면 다시 승인하지 않고 취소만 한다.
		why := "spec.agent.image changed since approval"
		if !pinChanged {
			why = "approved target contract is not this manager's contract"
		}
		if o.UpgradePolicy == UpgradeNone {
			out.rollout = nil
			out.reasons = append(out.reasons, why+": rollout cancelled")
			return out
		}
		out.rollout = &AgentRollout{ApprovalID: r.ApprovalID, Policy: o.UpgradePolicy, SpecImageAtApproval: o.AgentImage}
		out.reasons = append(out.reasons, why+": rollout restarted for the current spec")
		return out
	case contractChanged:
		// cutover 고정 내용은 승인 목표 Contract 의 wire 다. 그 Contract 를 모르는 Manager 는 이어 쓸 수 없으므로 멈추고 보존한다.
		out.reasons = append(out.reasons, "approved target contract is not this manager's contract: cutover paused")
		return out
	case pinChanged:
		// cutover 는 취소하지 않고 승인 목표로 끝까지 간다. 새 pin 은 cutover 가 끝난 뒤 다음 허가에서 반영된다.
		out.reasons = append(out.reasons, "spec.agent.image changed since approval: the contract cutover finishes with the approved image first")
	}
	if k == nil {
		return out
	}

	// ② 목표 준비. 한 번 정한 image 는 유지한다(4.4).
	if r.Image == "" {
		img, why := targetImage(o, mgr)
		if img == "" {
			out.reasons = append(out.reasons, "agent target image has no evidence: "+why)
			return out
		}
		r.Image, r.TargetContract = img, t.ContractVersion
	}
	if ev.ContractMismatch && !cutover {
		desired, ok := cutoverDesired(t, k)
		if !ok {
			out.reasons = append(out.reasons, "cutover desired has no fresh evidence")
			return out
		}
		r.CutoverDesired = desired
		// 목표를 고정한 tick 에는 단계를 시작하지 않는다(6.3 "대상 순서 확정" 은 외부 효과가 없다). runtime 의
		// CutoverMatchesCurrent 는 직전 status 의 고정 내용과 견준 값이라, 이 tick 에는 현행 key 가 있는 그룹이
		// 모두 충돌로 보인다. 고정 내용이 커밋된 다음 tick 부터 그룹 단계를 진행한다.
		return out
	}

	// ③ 실행. cutover 는 정책과 무관하게, 일반 교체는 정책대로. 둘 다 CutoverOrder 순서다.
	if cutover {
		cutoverStep(t, k, r, d, &out)
		return out
	}
	if topologyOpen {
		out.reasons = append(out.reasons, "topology transition open: agent replacement paused")
		return out
	}
	replaceStep(t, k, r, d, &out)
	return out
}

// replaceStep 은 Contract 가 일치할 때의 일반 교체다(5.1). Deployment 가 없는 그룹은 대상이 아니다 — 만드는 것은 교체가 아니다.
// 대상은 spec 그룹뿐이다. spec 밖 그룹은 apply 가 지울 대상이다(D-91).
func replaceStep(t Tick, k *KubernetesFacts, r *AgentRollout, d *Decision, out *agentOutcome) {
	pending := false
	for _, g := range CutoverOrder(specGroups(t.Options)) {
		dep := k.Groups[g].Deployment
		if dep == nil {
			continue
		}
		// 일반 교체는 image 를 뺀 Agent 구성까지 맞아야 끝난다. gate 가 열려 있어 workload 수렴이 그 차이를 고친다.
		if (groupConverged(t, k, g, r.Image) && !t.Evidence.AgentConfigDrift[g]) ||
			(awaitingFirstKey(t.Evidence, k, g) && templateAt(dep, r.Image)) {
			continue
		}
		pending = true
		d.AgentImage[g] = r.Image
		if dep.ImagePullFailing {
			out.reasons = append(out.reasons, "agent image pull failing in "+g.String())
		}
		if r.Policy == UpgradeSmart {
			return // 이 그룹이 수렴하기 전에는 다음 그룹으로 가지 않는다
		}
	}
	if !pending {
		out.rollout = nil // 모든 대상이 수렴했다. AgentApproval 은 남겨 같은 ID 를 다시 승인하지 않는다
	}
}

// cutoverStep 은 clean cutover 의 한 단계다(6.3). 한 tick 에 한 그룹의 한 단계만 전진한다.
// 고정한 뒤 spec 에서 빠진 그룹은 건너뛴다 — 그 그룹은 apply 가 지울 대상이고 불일치 판정에도 들어가지 않는다.
func cutoverStep(t Tick, k *KubernetesFacts, r *AgentRollout, d *Decision, out *agentOutcome) {
	for _, g := range CutoverOrder(SortedGroups(r.CutoverDesired)) {
		if !inSpec(t.Options, g) {
			continue
		}
		switch cutoverState(t, k, g, r.Image) {
		case cutoverNeedKey:
			d.Cutover[g] = CutoverAction{AddCurrentKey: true}
			return
		case cutoverConflict:
			out.reasons = append(out.reasons, "current desired key of "+g.String()+" differs from the approved cutover desired")
			return
		case cutoverNeedImage, cutoverWaiting:
			d.AgentImage[g] = r.Image
			if dep := k.Groups[g].Deployment; dep != nil && dep.ImagePullFailing {
				out.reasons = append(out.reasons, "agent image pull failing in "+g.String())
			}
			return
		case cutoverNeedCleanup:
			d.Cutover[g] = CutoverAction{RemoveOldKeys: true}
			return
		}
	}
	// 고정 내용에 없는 spec 그룹(한 번도 게시하지 못해 목표에서 뺀 그룹)의 Deployment 도 목표 image 로 맞춘 뒤 끝낸다.
	// 그대로 두면 첫 게시 때 옛 Agent 가 새 Contract key 를 읽지 못해 Ack 없이 회수가 반복된다. 그 Pod 는 읽을 key 가
	// 없어 Ready·Ack 가 없으므로 template 의 두 image 만 기다린다.
	for _, g := range CutoverOrder(specGroups(t.Options)) {
		if _, fixed := r.CutoverDesired[g]; fixed || !awaitingFirstKey(t.Evidence, k, g) || templateAt(k.Groups[g].Deployment, r.Image) {
			continue
		}
		d.AgentImage[g] = r.Image
		return
	}
	out.cutoverDone, out.rollout = true, nil
}

// cutoverPhase 는 그룹 하나의 cutover 위치다. 저장하지 않고 매 tick 관측에서 복원한다(6.3).
type cutoverPhase int

const (
	cutoverNeedKey     cutoverPhase = iota // 현행 Contract key 가 아직 없다
	cutoverConflict                        // 현행 key 가 고정한 cutover Desired 와 다르다(D-84)
	cutoverNeedImage                       // key 는 맞고 Deployment 의 Agent image 가 목표와 다르다
	cutoverWaiting                         // rollout 또는 Ack 수렴을 기다린다
	cutoverNeedCleanup                     // 수렴했고 옛 key 가 남아 있다
	cutoverComplete                        // 옛 key 부재까지 확인했다
)

// cutoverState 는 image 를 뺀 Agent 구성 차이(AgentConfigDrift)를 보지 않는다. cutover 범위의 gate 에서는 image patch
// 밖에 낼 수 없어 그 차이를 고칠 효과가 없고, 기다리면 cutover 가 그 그룹에서 끝나지 않는다. 구성 차이는 cutover 가
// 끝나 gate 가 열린 뒤 평상시 workload 수렴이 맞춘다.
func cutoverState(t Tick, k *KubernetesFacts, g PgBouncerGroup, image string) cutoverPhase {
	ev := t.Evidence
	if ev.Published[g] == nil {
		return cutoverNeedKey
	}
	if !k.Groups[g].CutoverMatchesCurrent {
		return cutoverConflict
	}
	if !templateAt(k.Groups[g].Deployment, image) {
		return cutoverNeedImage
	}
	if !groupConverged(t, k, g, image) {
		return cutoverWaiting
	}
	if len(ev.RetainedKeys[g]) > 0 {
		return cutoverNeedCleanup
	}
	return cutoverComplete
}

// cutoverDesired 는 그룹별 cutover 게시 내용이다(6.4). 승인 당시 Deployment 가 있는 spec 그룹만 고정한다.
// 활성 cursor 의 Receipt 가 있으면 그 host·port·mode 를, 없으면 Fresh 근거로 지금의 최종 상태를 만든다.
// 근거가 없는 그룹이 있으면 ok=false — 추측해서 시작하지 않는다. 단 한 번도 게시하지 못한 추가 reader 그룹(현행·옛
// key 가 모두 없고 후보도 없다)은 빼고 시작한다. 그 그룹은 더할 key 도 Ack 한 Pod 도 없고, D-90 에 따라 그 그룹의 목록
// 갱신만 보류한다 — 그 그룹 하나 때문에 CR 전체의 cutover 와 topology 가 얼지 않게 한다.
func cutoverDesired(t Tick, k *KubernetesFacts) (map[PgBouncerGroup]Publication, bool) {
	ev := t.Evidence
	receipts := activeReceipts(t.Cursor)
	out := map[PgBouncerGroup]Publication{}
	for _, g := range specGroups(t.Options) {
		if k.Groups[g].Deployment == nil {
			continue
		}
		// 현행 Contract key 가 이미 있는 그룹은 더할 key 가 없다. 그 key 의 내용과 번호를 그대로 목표로 고정한다 —
		// 번호 1 로 고정하면 D-84 충돌로 영구히 멈춘다(예: 정상 운영 중 Ack 하나가 깨진 경우).
		if cur := ev.Published[g]; cur != nil && !cur.Broken {
			tls := cur.ServerTLSMode
			if tls == ev.SpecServerTLS[g] {
				tls = ""
			}
			out[g] = Publication{ContractVersion: t.ContractVersion, Generation: cur.Generation,
				Hosts: append([]string(nil), cur.Hosts...), Port: cur.Port, Mode: cur.Mode, ServerTLSMode: tls, SkipReloadAfter: cur.SkipReloadAfter}
			continue
		}
		var pub Publication
		if rc, ok := receipts[g]; ok && len(rc.Hosts) > 0 {
			pub = Publication{Hosts: append([]string(nil), rc.Hosts...), Port: rc.Port, Mode: rc.Mode, ServerTLSMode: rc.ServerTLSMode}
		} else if hosts, ok := stableHosts(t, g); ok && (len(hosts) > 0 || ev.Published[g] != nil || len(ev.RetainedKeys[g]) > 0) {
			// 빈 목록은 옛 key 나 깨진 key 를 가진 그룹에만 고정한다. 한 번도 게시하지 못한 그룹은 아래에서 뺀다.
			pub = Publication{Hosts: hosts, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: tlsOverride(t)}
		} else if g.Role == RoleReader && g != defaultReaderGroup && ev.Published[g] == nil && len(ev.RetainedKeys[g]) == 0 {
			continue // 한 번도 게시하지 못한 추가 reader 그룹. 그 Pod 는 첫 게시를 기다리며 Ack 가 없다(D-103)
		} else {
			return nil, false
		}
		pub.ContractVersion, pub.Generation = t.ContractVersion, 1
		out[g] = pub
	}
	return out, len(out) > 0
}

// stableHosts 는 Fresh 근거로 만든 그룹의 지금 host 목록이다. 마지막 discovery 회차가 성공하지 못한 tick 에는
// 근거가 없다 — 과거 성공 회차의 목록으로 새 key 를 고정하지 않는다.
func stableHosts(t Tick, g PgBouncerGroup) ([]string, bool) {
	if !t.Evidence.DiscoveryLive {
		return nil, false
	}
	if g.Role == RoleWriter {
		host, ok := confirmedWriter(t.Evidence)
		if !ok {
			return nil, false
		}
		return []string{host}, true
	}
	if hosts, _, ok := readerCandidates(t, g); ok && len(hosts) > 0 {
		return hosts, true
	}
	// 넣을 reader 가 확실히 없는 추가 그룹은 닫힌 목록이 지금의 최종 상태다. 이 그룹 하나 때문에 cutover 를 막지 않는다.
	return nil, noReader(t, g)
}

// activeReceipts 는 활성 topology cursor 의 그룹별 최신 Receipt 다. Blue/Green 은 Published 와 TargetIPPublished 중
// 나중 것이다(§5.11b 5.5).
func activeReceipts(c *Cursor) map[PgBouncerGroup]Receipt {
	switch {
	case !c.Active():
		return nil
	case c.Writer != nil:
		return c.Writer.Published
	case c.BlueGreen != nil:
		out := map[PgBouncerGroup]Receipt{}
		for g := range c.BlueGreen.Published {
			out[g], _ = latestReceipt(c.BlueGreen, g)
		}
		for g := range c.BlueGreen.TargetIPPublished {
			out[g], _ = latestReceipt(c.BlueGreen, g)
		}
		return out
	}
	return nil
}

// rebindReceipts 는 cutover 가 끝난 tick 에 활성 Receipt 를 cutover 결과의 (Contract, desiredGeneration) 에 다시 묶는다.
// host·port·mode 는 그대로다(§5.11c 6.5). Blue/Green 은 최신 Receipt 를 다시 묶고, 더 오래된 쪽은 번호를 0 으로 내려
// 최신 판정이 뒤집히지 않게 한다.
func rebindReceipts(c *Cursor, contract int32, desired map[PgBouncerGroup]Publication) {
	bind := func(m map[PgBouncerGroup]Receipt, g PgBouncerGroup, latest bool) {
		rc, ok := m[g]
		if !ok {
			return
		}
		gen := int64(0)
		if latest {
			gen = desired[g].Generation
		}
		rc.ContractVersion, rc.Generation, rc.ConvergedGeneration = contract, gen, gen
		m[g] = rc
	}
	switch {
	case !c.Active():
	case c.Writer != nil:
		for g := range c.Writer.Published {
			bind(c.Writer.Published, g, true)
		}
	case c.BlueGreen != nil:
		b := c.BlueGreen
		for g := range activeReceipts(c) {
			p, okp := b.Published[g]
			ti, okt := b.TargetIPPublished[g]
			pubLatest := okp && (!okt || p.Generation >= ti.Generation)
			bind(b.Published, g, pubLatest)
			bind(b.TargetIPPublished, g, !pubLatest)
		}
	}
}

// rolloutSettled 는 최신 revision 이 원하는 replica 를 모두 갱신·Ready 했고 옛 revision desired 가 0 인지다(5.2).
func rolloutSettled(dep *DeploymentFacts) bool {
	return dep != nil && !dep.ImagePullFailing &&
		dep.Generation == dep.ObservedGeneration &&
		dep.UpdatedReplicas == dep.Replicas &&
		dep.ReadyReplicas == dep.Replicas &&
		dep.OldRevisionDesired == 0
}

// groupConverged 는 그룹이 목표 Agent image 와 현재 게시에 수렴했는지다(5.2). Ready 와 Ack 는 같은 신호가 아니다.
// image 를 뺀 Agent 구성 차이(AgentConfigDrift)는 보지 않는다 — 그것까지 요구하는 것은 일반 교체(replaceStep)뿐이다.
// 옛 image Pod 부재는 serving Pod 로만 본다. 종료 중(Terminating) Pod 는 빼는데, 도달할 수 없는 노드에 남은 종료 중 Pod
// 하나가 교체·cutover 를 끝없이 붙들지 않게 하기 위해서다. 종료 중 Pod 는 다시 부팅하지 않으므로 옛 key 를 새로 읽지 않는다.
func groupConverged(t Tick, k *KubernetesFacts, g PgBouncerGroup, image string) bool {
	ev := t.Evidence
	dep := k.Groups[g].Deployment
	if !templateAt(dep, image) || !rolloutSettled(dep) {
		return false
	}
	cur := ev.Published[g]
	if cur == nil || cur.Broken || !converged(t, g, t.ContractVersion, cur.Generation) {
		return false
	}
	for _, p := range ev.Serving[g] {
		if p.AgentImage != image {
			return false
		}
	}
	return true
}

// awaitingFirstKey 는 Deployment 는 있지만 현행 Contract key 가 아직 없는 그룹이다. 그 Pod 는 첫 게시를 기다리며 init 에
// 머물러 Ready·Ack 가 없다(D-103). 그래서 그 그룹의 Agent 교체는 Deployment template 만 보고 끝낸다 — Pod 는 첫 게시
// 때 template 의 image 로 부팅한다. Ack·rollout 완료를 기다리면 교체가 끝나지 않는다.
func awaitingFirstKey(ev Evidence, k *KubernetesFacts, g PgBouncerGroup) bool {
	return k.Groups[g].Deployment != nil && ev.Published[g] == nil
}

// templateAt 은 Deployment template 의 두 Agent container 가 image 인지다. 구성 차이(AgentConfigDrift)는 보지 않는다 —
// cutover 의 image patch 는 image 만 바꾸고, 구성은 평상시 수렴이 맞춘다.
func templateAt(dep *DeploymentFacts, image string) bool {
	return dep != nil && dep.AgentImage == image && dep.AgentInitImage == image
}

// reclaim 은 회수 대상과 다음 회수 가능 시각까지의 시간이다(7.1~7.4). soonest 가 0 이면 기다릴 후보가 없다.
func reclaim(t Tick, topologyOpen bool) (refs []PodRef, soonest time.Duration) {
	ev := t.Evidence
	if topologyOpen || ev.ContractMismatch {
		return nil, 0
	}
	for _, g := range SortedGroups(ev.Serving) {
		cur := ev.Published[g]
		if cur == nil || cur.Broken || cur.PublishedAt.IsZero() {
			continue // 게시 시각을 모르면 파괴적인 시계를 추측하지 않는다
		}
		pods := append([]PodFacts(nil), ev.Serving[g]...)
		sort.Slice(pods, func(i, j int) bool { return pods[i].Name < pods[j].Name })
		ready := 0
		for _, p := range pods {
			if p.Ready {
				ready++
			}
		}
		for _, p := range pods {
			if p.AckState == AckOK && p.AckGeneration == cur.Generation {
				continue
			}
			start := p.CreatedAt
			if cur.PublishedAt.After(start) {
				start = cur.PublishedAt
			}
			if wait := start.Add(t.Options.PodReclaimTimeout).Sub(t.Now); wait > 0 {
				if soonest == 0 || wait < soonest {
					soonest = wait
				}
				continue
			}
			if p.Ready {
				if ready <= 1 {
					continue // 그룹의 마지막 Ready Pod 는 남긴다
				}
				ready--
			}
			refs = append(refs, PodRef{Name: p.Name, UID: p.UID})
		}
	}
	return refs, soonest
}

func copyApproval(a *AgentApproval) *AgentApproval {
	if a == nil {
		return nil
	}
	c := *a
	return &c
}

// copyRollout 은 입력 승인 기록을 고치지 않도록 map 과 Hosts slice 까지 복사한다.
func copyRollout(r *AgentRollout) *AgentRollout {
	if r == nil {
		return nil
	}
	c := *r
	if r.CutoverDesired != nil {
		c.CutoverDesired = make(map[PgBouncerGroup]Publication, len(r.CutoverDesired))
		for g, p := range r.CutoverDesired {
			p.Hosts = append([]string(nil), p.Hosts...)
			c.CutoverDesired[g] = p
		}
	}
	return &c
}
