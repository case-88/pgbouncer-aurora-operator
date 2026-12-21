package control

import (
	"sort"
	"strconv"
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
	cursor, closedWhy := topology(s, t, groups, &d)
	d.ReaderRecovery = readerRecovery(s, t, cursor)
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
	cutoverReady := cutoverActive(agent.rollout) || agent.cutoverDone
	d.Gate = gate(s, ev, cutoverReady)
	if closedWhy != "" {
		d.Gate.Reasons = append(d.Gate.Reasons, closedWhy)
	}
	if createWhy != "" {
		d.Gate.Reasons = append(d.Gate.Reasons, "first deployment not created: "+createWhy)
	}
	d.Gate.Reasons = append(d.Gate.Reasons, agent.reasons...)
	switch d.Gate.State {
	case GateOpen:
		d.Workload = true
		// 6단계: Pod 회수.
		refs, soonest := reclaim(t, topologyOpen)
		d.Reclaim = refs
		reclaimNext = soonest
	case GateAgentCutoverOnly:
		clear(d.Publish)
		d.Reclaim = nil
		// cutover 에 속하고 현행 key 가 고정 내용과 같은 그룹, 그리고 고정 내용에 없는 첫 게시 전 그룹(Deployment 가
		// 있다)의 image patch 만 남긴다(§5.11 5단계). 첫 생성(Deployment 없음)은 cutover 동안 하지 않는다.
		// cutover 가 끝나는 tick 에는 rollout 이 nil 이다. 그 tick 에 남은 image 는 cutover 것이 아니므로(첫 생성뿐) 모두 지운다.
		var fixed map[PgBouncerGroup]Publication
		if agent.rollout != nil {
			fixed = agent.rollout.CutoverDesired
		}
		for g := range d.AgentImage {
			_, inCutover := fixed[g]
			keep := inCutover && s.Kubernetes.Groups[g].CutoverMatchesCurrent ||
				!inCutover && agent.rollout != nil && !agent.rollout.CutoverOpaque && awaitingFirstKey(ev, s.Kubernetes, g)
			if !keep {
				delete(d.AgentImage, g)
			}
		}
	default:
		clear(d.Publish)
		clear(d.AgentImage)
		clear(d.Cutover)
		d.Reclaim = nil
		// 예외 하나: PAUSE 가 걸려 있을 수 있는 Blue/Green 전환이면 writer 그룹의 RESUME 세대는 낸다(5단계 표).
		// spec 이 거부된 tick 이면 현행 key 의 내용을 이어 쓰게 한다(ReuseCurrent) — 이번 spec 으로 렌더하면 거부된
		// 설정이 writer key 로 나간다.
		if bgResumeUnderClosedGate(t, cursor, &d, len(s.CR.SpecRejected) > 0) {
			d.Gate.Reasons = append(d.Gate.Reasons, "blue/green resume obligation: writer RESUME published despite the closed gate")
		}
	}
	for g, p := range d.Publish {
		// 빈 목록은 추가 reader 그룹을 닫는 게시뿐이다(readerList).
		if len(p.Hosts) == 0 && (g.Role != RoleReader || g == defaultReaderGroup) {
			delete(d.Publish, g)
		}
	}
	verdicts, allBad := map[PgBouncerGroup]bool{}, false
	if ev.KubernetesKnown {
		verdicts, allBad = trafficVerdicts(t, groups)
		d.Traffic = verdicts
	}

	// 8단계: 관측 계획과 다음 tick.
	d.Observation = observationPlan(s, ev, cursor, bundle)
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
		Conditions: conditions(s, t, groups, intents, cursor),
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

// inSpec 은 그룹이 spec 이 정한 그룹 집합에 있는지다. writer 그룹은 언제나 있다.
func inSpec(o Options, g PgBouncerGroup) bool {
	if g.Role == RoleWriter {
		return g == writerGroup
	}
	_, ok := readerOptions(o, g)
	return ok
}

// stamp 는 cursor 에 적는 시각(Since·OpenedAt·EndedAt·RefreshAfter)이다. CR status 는 시각을 초 단위로 내림해
// 저장하므로(metav1.Time) 초 단위로 올림한 값을 적는다. 그래야 적은 tick 과 status 를 다시 읽은 tick 이 같은 값을
// 보고, "하한 뒤에 시작한 RDS 회차" 가 하한보다 앞서 시작한 회차를 받지 않는다. 만료는 최대 1초 늦어질 뿐이다.
func stamp(t time.Time) time.Time {
	r := t.Truncate(time.Second)
	if r.Before(t) {
		r = r.Add(time.Second)
	}
	return r
}

// topology 는 시나리오 하나만 판단한다(3단계). 돌려주는 cursor 가 status 에 커밋된다.
// closedWhy 는 Manager 가 만들 수 없는 모양의 cursor 를 실패로 닫았을 때의 이유다(Gate.Reasons 로 나간다).
func topology(s Snapshot, t Tick, groups []PgBouncerGroup, d *Decision) (*Cursor, string) {
	prev := copyCursor(s.Transition)
	ev := t.Evidence
	// spec 거부·삭제 중·Contract 불일치에서는 새 시나리오를 열지도, 활성 cursor 를 전진시키지도 않는다.
	if len(s.CR.SpecRejected) > 0 || s.CR.Deleting || ev.ContractMismatch || cutoverActive(s.Collect.AgentRollout) {
		return prev, ""
	}
	if prev.Active() {
		if why := malformedCursor(prev); why != "" {
			prev.Exit, prev.EndedAt = ExitFailed, stamp(t.Now)
			return prev, "transition closed as failed: " + why
		}
		switch prev.Transition {
		case TransitionWriterChange:
			return writerScenario(t, d), ""
		default:
			return bgScenario(t, groups, d), ""
		}
	}
	// Blue/Green 입구가 writer 전환보다 먼저다. 전환 중 blue writer 의 잠김을 writer 교체로 읽지 않는다.
	if c := bgOpen(t, t.Collect.BlueGreen); c != nil {
		if c.Phase == PhaseSuspect {
			d.RefreshRDS = c.Since
		}
		return c, ""
	}
	if c := openWriterChange(t, d); c != nil {
		return c, ""
	}
	// 마지막 회차가 실패한 tick 에는 writer 창을 열 수 없다. 그 전의 성공값이 게시된 writer 와 다른 writer 를 가리키면
	// reader 목록도 그대로 둔다 — 창 없이 reader 쪽만 옮기지 않는다.
	wcur := ev.Published[writerGroup]
	writerMoved := wcur != nil && !wcur.Broken && len(wcur.Hosts) > 0 && wcur.Hosts[0] != ev.Endpoints[ev.Writer]
	if ev.DiscoveryLive || !writerMoved {
		for g, p := range readerPublications(t, groups) {
			d.Publish[g] = *p
		}
	}
	// port 를 모르는 tick(source current 가 없는 회차)에는 writer 를 다시 쓰지 않는다. port 0 게시는 codec 이 거부한다.
	if wcur != nil && !wcur.Broken && len(wcur.Hosts) > 0 && ev.Port != 0 {
		d.Publish[writerGroup] = writerPublication(t)
	}
	return prev, ""
}

// malformedCursor 는 활성 cursor 가 Manager 가 만들 수 없는 모양인지와 그 이유다 — 종류에 맞는 payload 가 없거나,
// 그 종류가 갖지 않는 (Phase, Step) 에 있거나, writer 창에 게시할 writer Receipt 가 없거나, 모르는 종류다(status 손
// 편집이 만드는 모양이다). 어느 시나리오도 이런 cursor 를 전진시키지 못하므로 열어 두면 failover 추종·회수·교체가
// 함께 멈춘다. 빈 값이면 정상이다.
func malformedCursor(c *Cursor) string {
	switch c.Transition {
	case TransitionWriterChange:
		if c.Writer == nil {
			return "writer change cursor has no writer payload"
		}
		if !(c.Phase == PhaseSwitch && (c.Step == StepStarted || c.Step == StepDone)) &&
			!(c.Phase == PhaseSettle && c.Step == StepStarted) {
			return "writer change cursor is at unknown step " + string(c.Phase) + "/" + string(c.Step)
		}
		// newWriterWindow 는 언제나 host 하나와 port 를 담은 writer Receipt 를 남긴다. 없으면 Switch/Started 가
		// 수렴을 확인할 게시가 없어 끝나지 않는다.
		if r, ok := c.Writer.Published[writerGroup]; !ok || len(r.Hosts) == 0 || r.Port == 0 {
			return "writer change cursor has no writer receipt"
		}
		return ""
	case TransitionBlueGreen:
		if c.BlueGreen == nil {
			return "blue/green cursor has no blue/green payload"
		}
		// 활성 Blue/Green cursor 의 자리는 Confirm·Suspect·Settle 의 Started 와 Switch·Resume 의 Started·Done 뿐이다.
		// Settle/Done 은 EndedAt 과 함께 적으므로 활성이 아니다. bgScenario 는 그 밖의 자리를 전진시키지 못한다.
		switch c.Phase {
		case PhaseConfirm, PhaseSuspect, PhaseSettle:
			if c.Step == StepStarted {
				return ""
			}
		case PhaseSwitch, PhaseResume:
			if c.Step == StepStarted || c.Step == StepDone {
				return ""
			}
		}
		return "blue/green cursor is at unknown step " + string(c.Phase) + "/" + string(c.Step)
	}
	return "unknown transition kind " + strconv.Quote(string(c.Transition))
}

// readerFallback 은 기본 reader 그룹의 현행 게시가 지금 writer 하나뿐인지다(ReaderFallback condition).
// 이번 tick 의 게시 의도가 아니라 실제 게시(현행 key)를 본다 — 게시하지 않는 tick(창 안·gate 가 닫힌 tick)에도
// 실제로 writer 가 읽기를 받는 동안은 참이고, 의도만 바뀐 tick 에 흔들리지 않는다.
func readerFallback(ev Evidence) bool {
	p := ev.Published[defaultReaderGroup]
	w := ev.Endpoints[ev.Writer]
	return w != "" && p != nil && !p.Broken && len(p.Hosts) == 1 && p.Hosts[0] == w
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
		} else if len(ev.RetainedKeys[g]) > 0 {
			// 현행 key 가 없거나 해석할 수 없어도 보존 중인 옛 Contract key 는 보여 준다.
			r.Published[g.String()] = PublishedReport{RetainedContracts: ev.RetainedKeys[g]}
		}
		if g.Role == RoleReader {
			gr.Traffic = verdicts[g]
			switch {
			case !ev.KubernetesKnown:
				gr.TrafficReason = "kubernetes facts unavailable; traffic labels unchanged"
			case ev.Published[g] == nil && len(ev.RetainedKeys[g]) > 0:
				gr.TrafficReason = "contract cutover has not reached this group; traffic labels unchanged"
			case ev.writerBlocked[g]:
				gr.TrafficReason = "additional reader group still lists a writer"
			case ev.closed(g):
				gr.TrafficReason = "no reader to list; the list is empty so that no connection reaches the writer"
			case ev.waitingForReaderReload(g):
				gr.TrafficReason = "waiting for the excluded reader pods to acknowledge the current configuration"
			case allBad:
				gr.TrafficReason = "no eligible reader group is reachable; keeping this group in service"
			case ev.unmatched[g]:
				gr.TrafficReason = "no reader matches the group's zone, include and exclude settings"
			case !ev.Traffic[g]:
				gr.TrafficReason = "no reachable host in the published list"
			default:
				gr.TrafficReason = "reachable host in the published list"
			}
		}
		r.Groups[g.String()] = gr
	}
	if len(ev.Health) > 0 {
		r.Health[observation.LaneSource] = healthLabels(ev.Health)
	}
	if len(ev.TargetHealth) > 0 {
		r.Health[observation.LaneTarget] = healthLabels(ev.TargetHealth)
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

// healthLabels 는 lane 하나의 member 별 표시 상태다.
func healthLabels(health map[string]MemberHealth) map[string]HealthLabel {
	out := make(map[string]HealthLabel, len(health))
	for id, mh := range health {
		switch {
		case !mh.Known:
			out[id] = HealthUnknown
		case mh.Healthy:
			out[id] = HealthHealthy
		default:
			out[id] = HealthUnhealthy
		}
	}
	return out
}

// conditions 는 다섯 condition 을 항상 만든다(9단계).
func conditions(s Snapshot, t Tick, groups []PgBouncerGroup, intents map[PgBouncerGroup]Publication, c *Cursor) []Condition {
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

	out = append(out, readyCondition(t, groups, intents, c))

	if readerFallback(ev) {
		out = append(out, Condition{Type: CondReaderFallback, Status: true, Reason: ReasonWriterInReaders,
			Message: "the default reader group currently lists only the writer"})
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

func readyCondition(t Tick, groups []PgBouncerGroup, intents map[PgBouncerGroup]Publication, c *Cursor) Condition {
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
	if why := handoverStalled(t, c); why != "" {
		return Condition{Type: CondReady, Reason: ReasonHandoverStalled, Message: why}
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
func cutoverActive(r *AgentRollout) bool {
	return r != nil && (r.CutoverOpaque || len(r.CutoverDesired) > 0)
}
