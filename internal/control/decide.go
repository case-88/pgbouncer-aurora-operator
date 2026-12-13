package control

import (
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Decide 는 한 tick 의 Snapshot 하나에서 Decision 하나를 계산한다. 순수 함수다 —
// 시계·난수·I/O 가 없고, 같은 Snapshot 이면 같은 Decision 이다. Snapshot 의 어떤 값도 고치지 않는다.
func Decide(s Snapshot) Decision {
	d := Decision{
		AgentImage: map[PgBouncerGroup]string{},
		Cutover:    map[PgBouncerGroup]CutoverAction{},
		Publish:    map[PgBouncerGroup]Publication{},
		Traffic:    map[PgBouncerGroup]bool{},
		Approval:   ApprovalRetain,
	}

	// 1·2단계: monitor 주기를 고르고 Evidence 를 만든다(refine 안에서 monitorEvery 가 주기를 고른다).
	ev := refine(s)
	t := Tick{
		Now: s.Now, ContractVersion: s.ContractVersion, Options: s.Options, Timing: s.Timing,
		Cursor: s.Transition, Collect: s.Collect, Evidence: ev,
	}

	// 3단계: 그룹 집합(spec 만으로), Blue/Green 준비 묶음, topology 시나리오 하나.
	// 묶음은 이 tick 의 안정 게시 TLS 와 관측 계획이 함께 쓰므로 시나리오보다 먼저 정한다.
	groups := specGroups(s.Options)
	bundle := prepareBundle(t)
	t.Collect.BlueGreen = bundle
	cursor, fallback := topology(s, t, groups, &d)
	if z := zoneRefresh(t); !z.IsZero() && (d.RefreshRDS.IsZero() || z.Before(d.RefreshRDS)) {
		d.RefreshRDS = z
	}
	createWhy := firstCreateImages(s, groups, &d)

	// 4단계: Agent 축. topology 시나리오가 끝난 뒤의 전환 여부를 넘긴다.
	topologyOpen := cursor.Active()
	agent := agentDecide(t, s.Approval, s.Manager, s.Kubernetes, topologyOpen, &d)
	d.Approval = agent.action
	if agent.cutoverDone {
		rebindReceipts(cursor, s.ContractVersion, s.Collect.AgentRollout.CutoverDesired)
	}
	// 그룹 생성 보류는 Blue/Green 창과 Agent 승인 중에만이다. writer 전환 창에서 막으면 Deployment 가 없는
	// 그룹의 첫 게시 창이 Ack 를 영원히 기다린다(§5.11 3단계, §5.12, D-97).
	d.HoldGroupCreate = (cursor.Active() && cursor.Transition == TransitionBlueGreen) || agent.rollout != nil

	// gate 전에 판단 목표를 남긴다. Ready 는 gate 가 지운 Publish 가 아니라 이 목표와 실제 게시를 비교한다(D-76).
	intents := make(map[PgBouncerGroup]Publication, len(d.Publish))
	for g, p := range d.Publish {
		intents[g] = p
	}

	// 5단계: gate 와 효과 마스킹.
	var reclaimNext time.Duration
	// 재결속 tick(cutoverDone) 도 AgentCutoverOnly 다 — 마지막 정리 tick 에 일반 workload 변경이 섞이지 않는다(§5.11c 6.5).
	cutoverReady := (agent.rollout != nil && len(agent.rollout.CutoverDesired) > 0) || agent.cutoverDone
	d.Gate = gate(s, ev, cutoverReady)
	if createWhy != "" {
		d.Gate.Reasons = append(d.Gate.Reasons, "first deployment not created: "+createWhy)
	}
	d.Gate.Reasons = append(d.Gate.Reasons, agent.reasons...)
	switch d.Gate.State {
	case GateOpen:
		d.Workload = true
		// 6단계: Pod 회수. 교체가 일시정지된 동안(D-83)에는 회수도 멈춘다.
		if !agent.paused {
			refs, soonest := reclaim(t, topologyOpen)
			d.Reclaim = refs
			reclaimNext = soonest
		}
	case GateAgentCutoverOnly:
		clear(d.Publish)
		d.Reclaim = nil
		// cutover 에 속하고 현행 key 가 고정 내용과 같은 그룹의 image patch 만 남긴다(§5.11 5단계).
		for g := range d.AgentImage {
			if _, ok := agent.rollout.CutoverDesired[g]; !ok || !s.Kubernetes.Groups[g].CutoverMatchesCurrent {
				delete(d.AgentImage, g)
			}
		}
	default:
		clear(d.Publish)
		clear(d.AgentImage)
		clear(d.Cutover)
		d.Reclaim = nil
	}
	for g, p := range d.Publish {
		if len(p.Hosts) == 0 {
			delete(d.Publish, g)
		}
	}
	verdicts, allBad := map[PgBouncerGroup]bool{}, false
	if ev.KubernetesKnown {
		verdicts, allBad = trafficVerdicts(t, groups)
		d.Traffic = verdicts
	}

	// 8단계: 관측 계획과 다음 tick.
	d.Observation = observationPlan(s, cursor, bundle)
	d.NextTick = s.Timing.ReconcileInterval
	if cursor.Active() {
		d.NextTick = s.Timing.ReconcileFastInterval
	}
	if reclaimNext > 0 && reclaimNext < d.NextTick {
		d.NextTick = reclaimNext
	}

	// 9단계: status.
	collect := s.Collect
	collect.BlueGreen = bundle
	collect.AgentApproval, collect.AgentRollout = agent.approval, agent.rollout
	// 표준 이름까지 넘어간 전환(Settle 에서 끝남)만 그 배포를 처리한 것으로 남긴다(D-111). blue 로 되돌린 전환은
	// 남기지 않는다 — AWS 는 실패한 배포를 그대로 두므로 사용자가 같은 배포로 다시 전환하면 다시 준비해야 한다.
	if bg := activeBlueGreen(s.Transition); bg != nil && !cursor.Active() && cursor.BlueGreen != nil &&
		cursor.Phase == PhaseSettle && cursor.Exit != ExitFailed {
		collect.LastDeployment = bg.DeploymentIdentifier
	}
	d.Status = StatusOut{
		Transition: cursor,
		Collect:    collect,
		Report:     report(s, ev, groups, d.Gate.State, verdicts, allBad),
		Conditions: conditions(s, t, groups, intents, cursor, fallback),
	}
	return d
}

// specGroups 는 spec 이 정한 그룹 전부다. writer 하나와 ReaderGroups 의 항목마다 하나, g.String() 오름차순이다.
func specGroups(o Options) []PgBouncerGroup {
	out := make([]PgBouncerGroup, 0, len(o.ReaderGroups)+1)
	out = append(out, writerGroup)
	for _, rg := range o.ReaderGroups {
		out = append(out, PgBouncerGroup{Role: RoleReader, Name: rg.Name})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// topology 는 시나리오 하나만 판단한다(3단계). 돌려주는 cursor 가 status 에 커밋된다.
// fallback 은 기본 reader 그룹이 writer 하나로 채워졌는지다(ReaderFallback condition).
func topology(s Snapshot, t Tick, groups []PgBouncerGroup, d *Decision) (*Cursor, bool) {
	prev := copyCursor(s.Transition)
	ev := t.Evidence
	// spec 거부·삭제 중·Contract 불일치에서는 새 시나리오를 열지도, 활성 cursor 를 전진시키지도 않는다.
	if len(s.CR.SpecRejected) > 0 || s.CR.Deleting || ev.ContractMismatch || cutoverActive(s.Collect.AgentRollout) {
		return prev, false
	}
	if prev.Active() {
		switch prev.Transition {
		case TransitionWriterChange:
			c := writerScenario(t, d)
			return c, publishedFallback(t, d)
		default:
			return bgScenario(t, groups, d), false
		}
	}
	// Blue/Green 입구가 writer 전환보다 먼저다. 전환 중 blue writer 의 잠김을 writer 교체로 읽지 않는다.
	if c := bgOpen(t, t.Collect.BlueGreen); c != nil {
		if c.Phase == PhaseSuspect {
			d.RefreshRDS = c.Since
		}
		return c, false
	}
	if c := openWriterChange(t, d); c != nil {
		return c, publishedFallback(t, d)
	}
	fallback := false
	for g, p := range readerPublications(t, groups) {
		d.Publish[g] = *p
	}
	if _, fb, ok := readerCandidates(t, defaultReaderGroup); ok && fb {
		fallback = true
	}
	// port 를 모르는 tick(source current 가 없는 회차)에는 writer 를 다시 쓰지 않는다. port 0 게시는 codec 이 거부한다.
	if cur := ev.Published[writerGroup]; cur != nil && !cur.Broken && len(cur.Hosts) > 0 && ev.Port != 0 {
		d.Publish[writerGroup] = writerPublication(t)
	}
	return prev, fallback
}

// publishedFallback 은 이번 tick 의 기본 reader 게시가 writer 하나로만 채워졌는지다.
func publishedFallback(t Tick, d *Decision) bool {
	p, ok := d.Publish[defaultReaderGroup]
	if !ok || len(p.Hosts) != 1 {
		return false
	}
	w := t.Evidence.Endpoints[t.Evidence.Writer]
	return w != "" && p.Hosts[0] == w
}

// gate 는 이번 tick 의 외부 효과 범위다(5단계). 위에서 먼저 맞는 것이 이긴다.
func gate(s Snapshot, ev Evidence, cutoverReady bool) Gate {
	switch {
	case s.CR.Deleting:
		return Gate{State: GateClosed, Reasons: []string{"CR is being deleted"}}
	case len(s.CR.SpecRejected) > 0:
		return Gate{State: GateClosed, Reasons: []string{"spec rejected"}}
	case !ev.KubernetesKnown:
		return Gate{State: GateClosed, Reasons: []string{"kubernetes facts unavailable"}}
	}
	for _, g := range SortedGroups(ev.Published) {
		if p := ev.Published[g]; p != nil && p.Broken {
			return Gate{State: GateClosed, Reasons: []string{"current desired key of " + g.String() + " cannot be decoded"}}
		}
	}
	// cutover 가 진행 중이면 불일치가 이미 사라진 마지막 정리 단계도 cutover 범위로만 연다 — 일반 workload 변경을 섞지 않는다(§5.11c 6.2).
	if cutoverReady {
		return Gate{State: GateAgentCutoverOnly}
	}
	if ev.ContractMismatch {
		return Gate{State: GateClosed, Reasons: []string{"agent contract mismatch: no approved cutover"}}
	}
	return Gate{State: GateOpen}
}

// report 는 사람이 읽는 현재 사실이다. 그룹 map 의 key 를 g.String() 으로 바꾸는 경계가 여기다.
func report(s Snapshot, ev Evidence, groups []PgBouncerGroup, gs GateState, verdicts map[PgBouncerGroup]bool, allBad bool) Report {
	r := Report{
		Writer:       ev.Endpoints[ev.Writer],
		Groups:       make(map[string]GroupReport, len(groups)),
		Published:    map[string]PublishedReport{},
		Health:       map[observation.Lane]map[string]HealthLabel{},
		AckedPods:    map[string][]string{},
		Gate:         gs,
		SelfResumed:  ev.SelfResumed,
		LastObserved: s.Now,
	}
	for _, g := range groups {
		gr := GroupReport{Role: g.Role, Name: g.Name, Deployment: GroupName(s.CR.Name, g), Service: GroupName(s.CR.Name, g)}
		if rg, ok := readerOptions(s.Options, g); ok {
			gr.Zone = rg.Zone
		}
		if p := ev.Published[g]; p != nil && !p.Broken {
			gr.Hosts = append([]string(nil), p.Hosts...)
			r.Published[g.String()] = PublishedReport{
				ContractVersion: s.ContractVersion, Generation: p.Generation,
				Hosts: gr.Hosts, RetainedContracts: ev.RetainedKeys[g],
			}
			var acked []string
			for _, pod := range ev.Serving[g] {
				if pod.AckState == AckOK && pod.AckGeneration == p.Generation {
					acked = append(acked, pod.Name)
				}
			}
			if len(acked) > 0 {
				sort.Strings(acked)
				r.AckedPods[g.String()] = acked
			}
		}
		if g.Role == RoleReader {
			gr.Traffic = verdicts[g]
			switch {
			case !ev.KubernetesKnown:
				gr.TrafficReason = "kubernetes facts unavailable; traffic labels unchanged"
			case allBad:
				gr.TrafficReason = "all reader groups are unreachable; keeping every group in service"
			case !ev.Traffic[g]:
				gr.TrafficReason = "no reachable host in the published list"
			default:
				gr.TrafficReason = "reachable host in the published list"
			}
		}
		r.Groups[g.String()] = gr
	}
	if len(ev.Health) > 0 {
		src := make(map[string]HealthLabel, len(ev.Health))
		for id, mh := range ev.Health {
			switch {
			case !mh.Known:
				src[id] = HealthUnknown
			case mh.Healthy:
				src[id] = HealthHealthy
			default:
				src[id] = HealthUnhealthy
			}
		}
		r.Health[observation.LaneSource] = src
	}
	if rs := ev.RDSSuccess; rs != nil {
		m := &MetadataReport{BlueGreenDeployment: rs.BlueGreen.DeploymentIdentifier, BlueGreenStatus: string(rs.BlueGreen.Status)}
		if rs.Cluster != nil {
			m.ClusterStatus = rs.Cluster.Status
		}
		writers := map[string]bool{}
		if rs.Cluster != nil {
			for _, cm := range rs.Cluster.Members {
				writers[cm.Identifier] = cm.IsWriter
			}
		}
		for _, in := range rs.Instances {
			m.Instances = append(m.Instances, InstanceReport{Name: in.Identifier, Status: in.Status, IsWriter: writers[in.Identifier]})
		}
		sort.Slice(m.Instances, func(i, j int) bool { return m.Instances[i].Name < m.Instances[j].Name })
		r.Metadata = m
	}
	return r
}

// conditions 는 다섯 condition 을 항상 만든다(9단계).
func conditions(s Snapshot, t Tick, groups []PgBouncerGroup, intents map[PgBouncerGroup]Publication, c *Cursor, fallback bool) []Condition {
	ev := t.Evidence
	out := make([]Condition, 0, 5)

	if len(s.CR.SpecRejected) == 0 {
		out = append(out, Condition{Type: CondSpecAccepted, Status: true, Reason: ReasonAccepted})
	} else {
		out = append(out, Condition{Type: CondSpecAccepted, Reason: ReasonSpecRejected, Message: strings.Join(s.CR.SpecRejected, "; ")})
	}

	if ev.ContractMismatch {
		out = append(out, Condition{Type: CondAgentCompatible, Reason: ReasonContractMismatch,
			Message: "a serving pod acknowledged a different contract or an unreadable ack"})
	} else {
		out = append(out, Condition{Type: CondAgentCompatible, Status: true, Reason: ReasonContractMatch})
	}

	out = append(out, readyCondition(t, groups, intents))

	if fallback {
		out = append(out, Condition{Type: CondReaderFallback, Status: true, Reason: ReasonWriterInReaders,
			Message: "no healthy reader in the default reader group; the writer serves reads"})
	} else {
		out = append(out, Condition{Type: CondReaderFallback, Reason: ReasonFallbackInactive})
	}

	if c.Active() {
		out = append(out, Condition{Type: CondTransitioning, Status: true, Reason: string(c.Transition),
			Message: string(c.Phase) + "/" + string(c.Step)})
	} else {
		out = append(out, Condition{Type: CondTransitioning, Reason: ReasonStable})
	}
	return out
}

func readyCondition(t Tick, groups []PgBouncerGroup, intents map[PgBouncerGroup]Publication) Condition {
	ev := t.Evidence
	if len(ev.SelfResumed) > 0 {
		return Condition{Type: CondReady, Reason: ReasonSelfResumed, Message: "self-resumed pods: " + strings.Join(ev.SelfResumed, ", ")}
	}
	if ev.ContractMismatch {
		return Condition{Type: CondReady, Reason: ReasonContractMismatch}
	}
	if !ev.Discovered || ev.WriterState != WriterPresent || !ev.KubernetesKnown {
		return Condition{Type: CondReady, Reason: ReasonEvidenceUnknown}
	}
	var pending []string
	for _, g := range groups {
		cur := ev.Published[g]
		if cur == nil {
			pending = append(pending, g.String())
			continue
		}
		if cur.Broken {
			return Condition{Type: CondReady, Reason: ReasonEvidenceUnknown}
		}
		if want, ok := intents[g]; ok && (want.Generation != cur.Generation || !sameContent(cur, ev.SettingsChanged[g], want, ev.SpecServerTLS[g])) {
			pending = append(pending, g.String())
			continue
		}
		if !converged(t, g, t.ContractVersion, cur.Generation) {
			pending = append(pending, g.String())
		}
	}
	if len(pending) > 0 {
		return Condition{Type: CondReady, Reason: ReasonPendingAck, Message: "not converged: " + strings.Join(pending, ", ")}
	}
	return Condition{Type: CondReady, Status: true, Reason: ReasonPublished}
}

// cutoverActive 는 저장된 승인이 clean cutover 중인지다. 그동안 topology 는 단계를 전진하지 않는다 —
// 불일치가 사라진 마지막 정리 tick 과 Receipt 재결속 tick 에도 새 topology 효과를 만들지 않는다(§5.11c 5.3·6.5).
func cutoverActive(r *AgentRollout) bool { return r != nil && len(r.CutoverDesired) > 0 }
