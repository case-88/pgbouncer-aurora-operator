// §5.11 · internal/control · Agent 교체·clean cutover·Pod 회수
package control

import (
	"sort"
	"time"
)

// agentOutcome 은 이번 tick 의 Agent 축 결과다.
type agentOutcome struct {
	approval *AgentApproval
	rollout  *AgentRollout
	action   ApprovalAction
	// cutoverDone 은 두 역할의 옛 key 부재와 현행 Ack 수렴이 확인돼 이 tick 의 status commit 에서 Receipt 재결속과 rollout 삭제를 하는 경우다.
	cutoverDone bool
	reasons     []string
}

// agentDecide 는 허가 edge, 승인 기록, 관측으로 Agent 교체를 판단한다. topologyOpen 은 활성 topology cursor 여부다.
func agentDecide(ev Evidence, s Snapshot, topologyOpen bool, d *Decision) agentOutcome {
	out := agentOutcome{approval: s.Collect.AgentApproval, rollout: s.Collect.AgentRollout, action: ApprovalRetain}
	o := s.Options

	// 1. 허가 edge 처리
	if e := s.Approval; e != nil && (out.approval == nil || out.approval.ID != e.ID) {
		out.action = ApprovalConsumeAfterStatus
		switch {
		case o.UpgradePolicy == "none":
			out.approval = &AgentApproval{ID: e.ID, Source: e.Source, OccurredAt: e.OccurredAt, Outcome: ApprovalRejected, Reason: "PolicyNone"}
		case out.rollout != nil:
			out.approval = &AgentApproval{ID: e.ID, Source: e.Source, OccurredAt: e.OccurredAt, Outcome: ApprovalRejected, Reason: "RolloutInProgress"}
		case topologyOpen && !ev.ContractMismatch:
			out.approval = &AgentApproval{ID: e.ID, Source: e.Source, OccurredAt: e.OccurredAt, Outcome: ApprovalRejected, Reason: "TopologyActive"}
		default:
			out.approval = &AgentApproval{ID: e.ID, Source: e.Source, OccurredAt: e.OccurredAt, Outcome: ApprovalApproved}
			out.rollout = &AgentRollout{ApprovalID: e.ID, Policy: o.UpgradePolicy, SpecImageAtApproval: o.AgentImage}
		}
	}
	if out.rollout == nil {
		if ev.ContractMismatch {
			out.reasons = append(out.reasons, "ContractMismatch: no approved rollout")
		}
		return out
	}
	r := cloneRollout(out.rollout)
	out.rollout = r

	// 2. 목표 준비: image·Contract·(불일치면) cutover Desired
	if r.Image == "" {
		img, why := targetImage(s)
		if img == "" {
			out.reasons = append(out.reasons, why)
			return out
		}
		r.Image, r.TargetContract = img, s.ContractVersion
	}
	if ev.ContractMismatch && len(r.CutoverDesired) == 0 {
		cd, ok := cutoverDesired(ev, s)
		if !ok {
			out.reasons = append(out.reasons, "cutover Desired: evidence not ready")
			return out
		}
		r.CutoverDesired = cd
	}

	// 3. 실행: Contract 일치 → 일반 교체(전환 열리면 정지). 불일치 → cutover(reader → writer).
	if !ev.KubernetesKnown {
		return out
	}
	if !ev.ContractMismatch {
		if topologyOpen {
			out.reasons = append(out.reasons, "rollout paused: topology transition open")
			return out
		}
		roles := []Role{RoleReader, RoleWriter}
		allDone := true
		for _, role := range roles {
			if roleConverged(ev, s, role, r.Image) {
				continue
			}
			allDone = false
			d.AgentImage[role] = r.Image
			if r.Policy == "smart" {
				break // reader 가 수렴한 뒤에만 writer
			}
		}
		if allDone {
			out.rollout = nil
		}
		return out
	}
	// clean cutover: reader 먼저, 그다음 writer. 역할마다 key 추가 → image → 수렴 → 옛 key 정리 → (다음 tick) 부재 확인.
	for _, role := range []Role{RoleReader, RoleWriter} {
		state := cutoverState(ev, s, role, r.Image)
		switch state {
		case cutoverNeedKey:
			d.Cutover[role] = CutoverAction{AddCurrentKey: true}
			return out
		case cutoverNeedImage:
			d.AgentImage[role] = r.Image
			return out
		case cutoverWaiting:
			return out
		case cutoverNeedCleanup:
			d.Cutover[role] = CutoverAction{RemoveOldKeys: true}
			return out
		case cutoverComplete:
			continue
		}
	}
	out.cutoverDone = true
	out.rollout = nil
	return out
}

type cutoverPhase int

const (
	cutoverNeedKey cutoverPhase = iota
	cutoverNeedImage
	cutoverWaiting
	cutoverNeedCleanup
	cutoverComplete
)

// cutoverState 는 역할의 cutover 진행 위치를 관측에서 복원한다.
func cutoverState(ev Evidence, s Snapshot, role Role, image string) cutoverPhase {
	if ev.Published[role] == nil {
		return cutoverNeedKey
	}
	rf := s.Kubernetes.Roles[role]
	if rf.Deployment == nil || rf.Deployment.AgentImage != image {
		return cutoverNeedImage
	}
	if !rolloutSettled(rf) {
		return cutoverWaiting
	}
	for _, p := range rf.Pods {
		if p.AckState != AckOK || p.AckGeneration != ev.Published[role].Generation {
			return cutoverWaiting
		}
	}
	if len(rf.Pods) == 0 {
		return cutoverWaiting
	}
	if len(ev.RetainedKeys[role]) > 0 {
		return cutoverNeedCleanup
	}
	return cutoverComplete
}

// rolloutSettled 는 최신 revision 이 원하는 replica 를 모두 갱신·Ready 했고 옛 revision desired 가 0 인지다.
func rolloutSettled(rf RoleFacts) bool {
	dp := rf.Deployment
	if dp == nil || dp.ImagePullFailing {
		return false
	}
	if dp.UpdatedReplicas < dp.Replicas || dp.ReadyReplicas < dp.Replicas || dp.OldRevisionDesired != 0 {
		return false
	}
	for _, p := range rf.Pods {
		if dp.LatestRevision != "" && p.Revision != dp.LatestRevision {
			return false
		}
		if !p.Ready {
			return false
		}
	}
	return true
}

// roleConverged 는 일반 교체에서 역할이 목표 image 로 수렴했는지다.
func roleConverged(ev Evidence, s Snapshot, role Role, image string) bool {
	rf := s.Kubernetes.Roles[role]
	if rf.Deployment == nil || rf.Deployment.AgentImage != image || !rolloutSettled(rf) {
		return false
	}
	pub := ev.Published[role]
	if pub == nil {
		return len(rf.Pods) > 0
	}
	for _, p := range rf.Pods {
		if p.AckState != AckOK || p.AckGeneration != pub.Generation || p.AgentImage != image {
			return false
		}
	}
	return len(rf.Pods) > 0
}

// targetImage 는 spec pin 또는 최신 revision Ready leader Manager 의 image 다.
func targetImage(s Snapshot) (string, string) {
	if s.Options.AgentImage != "" {
		return s.Options.AgentImage, ""
	}
	if !s.Manager.ReadyLatestLeader || s.Manager.Image == "" {
		return "", "target image: manager is not the ready leader of the latest revision"
	}
	return s.Manager.Image, ""
}

// cutoverDesired 는 역할별 현행 Desired 의 게시 의도다. 활성 Receipt 가 있으면 그 host·port·mode, 아니면 Fresh 근거로 현재 최종 상태.
// desiredGeneration 은 1 이다.
func cutoverDesired(ev Evidence, s Snapshot) (map[Role]Publication, bool) {
	out := map[Role]Publication{}
	if c := s.Transition; c.Active() {
		var recs map[Role]Receipt
		if c.Writer != nil {
			recs = c.Writer.Published
		} else if c.BlueGreen != nil {
			recs = map[Role]Receipt{}
			for _, role := range Roles {
				if r, ok := c.BlueGreen.Published[role]; ok {
					recs[role] = r
				} else if r, ok := c.BlueGreen.TargetIPPublished[role]; ok {
					recs[role] = r
				}
			}
		}
		for _, role := range Roles {
			r, ok := recs[role]
			if !ok {
				// 활성 전환이 아직 그 역할을 게시하지 않았으면 현재 게시물을 쓴다
				if cur := ev.Published[role]; cur != nil && !cur.Broken && len(cur.Hosts) > 0 {
					r = Receipt{Hosts: cur.Hosts, Port: cur.Port, Mode: cur.Mode, ServerTLSMode: cur.ServerTLSMode}
				} else {
					return nil, false
				}
			}
			p := receiptPublication(r)
			p.ContractVersion, p.Generation = s.ContractVersion, 1
			out[role] = p
		}
		return out, true
	}
	// 안정 상태: Fresh 근거로 현재 최종 상태
	if ev.WriterState != WriterPresent || !ev.DiscoveryLive {
		return nil, false
	}
	w := ev.hostOf(ev.Writer)
	readers, _, ok := readerCandidates(ev, s.Options)
	if w == "" || !ok {
		return nil, false
	}
	out[RoleWriter] = Publication{ContractVersion: s.ContractVersion, Generation: 1, Hosts: []string{w}, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: s.Options.UserServerTLSMode}
	out[RoleReader] = Publication{ContractVersion: s.ContractVersion, Generation: 1, Hosts: readers, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: s.Options.UserServerTLSMode}
	return out, true
}

func cloneRollout(r *AgentRollout) *AgentRollout {
	out := *r
	if r.CutoverDesired != nil {
		out.CutoverDesired = map[Role]Publication{}
		for k, v := range r.CutoverDesired {
			v.Hosts = append([]string(nil), v.Hosts...)
			out.CutoverDesired[k] = v
		}
	}
	return &out
}

// reclaim 은 현재 (Contract, desiredGeneration) 을 제한 시간 안에 Ack 하지 못한 serving Pod 를 고른다.
// 안전 조건: 전환 닫힘, Contract 일치, 역할마다 Ready serving Pod 하나 이상 남김, ConfigMap 게시 시각을 앎.
// 다음 회수 가능 시각까지의 시간을 함께 돌려준다(NextTick 후보). 없으면 0.
func reclaim(ev Evidence, s Snapshot, topologyOpen bool) ([]PodRef, time.Duration) {
	if topologyOpen || ev.ContractMismatch || !ev.KubernetesKnown || s.Options.PodReclaimTimeout <= 0 {
		return nil, 0
	}
	var refs []PodRef
	var soonest time.Duration
	for _, role := range Roles {
		pub := ev.Published[role]
		if pub == nil || pub.PublishedAt.IsZero() {
			continue // 게시 시각을 모르면 그 역할 전체를 건너뛴다
		}
		pods := ev.Serving[role]
		// 1차: "역할마다 Ready serving Pod 하나 이상을 남김". Ack 여부와 무관하게 Ready 를 세고, 회수할 때마다 하나씩 줄여 마지막 하나는 남긴다.
		ready := 0
		for _, p := range pods {
			if p.Ready {
				ready++
			}
		}
		sorted := append([]PodFacts(nil), pods...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
		for _, p := range sorted {
			if p.AckState == AckOK && p.AckGeneration == pub.Generation {
				continue
			}
			base := p.CreatedAt
			if pub.PublishedAt.After(base) {
				base = pub.PublishedAt
			}
			deadline := base.Add(s.Options.PodReclaimTimeout)
			if s.Now.Before(deadline) {
				if wait := deadline.Sub(s.Now); soonest == 0 || wait < soonest {
					soonest = wait
				}
				continue
			}
			if p.Ready {
				if ready <= 1 {
					continue // 역할의 Ready serving Pod 를 하나는 남긴다
				}
				ready--
			}
			refs = append(refs, PodRef{Name: p.Name, UID: p.UID})
		}
	}
	return refs, soonest
}
