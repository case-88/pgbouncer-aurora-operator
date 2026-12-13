// §5.11 · internal/control · Decide
//
// 한 tick 의 판단을 정확히 한 번 계산한다. 순서: Evidence → 주도 시나리오 하나 → Agent 축 → gate → plan·NextTick → status.
package control

import (
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Decide 는 Snapshot 에서 Decision 을 만든다. 순수 함수다.
func Decide(s Snapshot) Decision {
	d := Decision{AgentImage: map[Role]string{}, Cutover: map[Role]CutoverAction{}, Publish: map[Role]Publication{}, Approval: ApprovalRetain}
	o := s.Options

	// 준비 모드·전환 여부에 따른 monitor 주기(Freshness 창의 기준)
	prev := s.Transition
	bundle := (*BlueGreenCollect)(nil)
	monitorEvery := s.Timing.MonitorInterval
	if prev.Active() {
		monitorEvery = s.Timing.MonitorFastInterval
	}
	ev := refine(s, monitorEvery)
	if o.BlueGreenEnabled && !prev.Active() {
		if bundle = prepareBundle(ev, o, s.Collect.BlueGreen); bundle != nil && monitorEvery == s.Timing.MonitorInterval {
			monitorEvery = s.Timing.MonitorPreparedInterval
			ev = refine(s, monitorEvery)
		}
	} else if prev.Active() && prev.Transition == TransitionBlueGreen && s.Collect.BlueGreen != nil {
		bundle = s.Collect.BlueGreen // D 를 마무리하는 동안 D 의 묶음을 유지한다
	}
	freshProbe := func(p observation.Probe) bool {
		return p.Last != nil && s.Now.Sub(p.Last.ObservedAt) <= monitorWindow(monitorEvery, s.Timing.PostgresTimeout)
	}

	// 1. topology 주도 시나리오 하나
	var cursor *Cursor
	spec := len(s.CR.SpecRejected) == 0 && !s.CR.Deleting
	switch {
	case prev.Active() && prev.Transition == TransitionBlueGreen:
		cursor = bgScenario(ev, o, s, &d, freshProbe)
	case prev.Active() && prev.Transition == TransitionWriterChange:
		cursor = writerScenario(ev, o, s, &d)
	default:
		cursor = prev // 종착 기록은 그대로 남는다
		if spec && ev.KubernetesKnown {
			if c := bgOpen(ev, s, bundle); c != nil && !ev.ContractMismatch {
				cursor = c
			} else if c := openWriterChange(ev, o, s, &d); c != nil && !ev.ContractMismatch {
				cursor = c
			} else if !ev.ContractMismatch {
				stableReader(ev, o, s, &d, bundle)
			}
		}
	}
	topologyOpen := cursor.Active()

	// 2. Agent 축
	ag := agentDecide(ev, s, topologyOpen, &d)
	d.Approval = ag.action
	collect := s.Collect
	collect.AgentApproval, collect.AgentRollout = ag.approval, ag.rollout
	if ag.cutoverDone && cursor.Active() {
		cursor = rebindReceipts(cursor, ev, s.ContractVersion)
	}
	if bundle != nil {
		collect.BlueGreen = bundle
	} else if o.BlueGreenEnabled && deploymentAbsent(ev) && !topologyOpen {
		collect.BlueGreen = nil
	}
	if cursor != nil && !cursor.Active() && cursor.Transition == TransitionBlueGreen && cursor.BlueGreen != nil && len(cursor.BlueGreen.TargetIPPublished) > 0 && (prev == nil || prev.Active()) {
		collect.LastDeployment = cursor.BlueGreen.DeploymentIdentifier
	}

	// 3. gate
	d.Gate = gate(ev, s, ag)
	d.Workload = spec && ev.KubernetesKnown && !ev.ContractMismatch && d.Gate.State == GateOpen
	// 첫 생성: 역할 Deployment 가 아직 없으면 "보존할 현재 image" 가 없다. 만드는 것은 교체가 아니므로 정책과 무관하게
	// 목표 image(spec pin 또는 최신 Ready leader Manager)를 준다. 근거가 없으면 만들지 않고 이유를 남긴다(D-54).
	if d.Workload {
		for _, role := range Roles {
			if _, granted := d.AgentImage[role]; granted {
				continue
			}
			if rf, ok := s.Kubernetes.Roles[role]; ok && rf.Deployment == nil {
				if img, why := targetImage(s); img != "" {
					d.AgentImage[role] = img
				} else {
					d.Gate.Reasons = append(d.Gate.Reasons, "initial agent image: "+why)
				}
			}
		}
	}
	if d.Gate.State != GateOpen {
		d.Publish = map[Role]Publication{}
		if d.Gate.State == GateClosed {
			d.AgentImage, d.Cutover = map[Role]string{}, map[Role]CutoverAction{}
		} else {
			// AgentCutoverOnly: cutover 역할 외의 image patch 는 없다
			for role := range d.AgentImage {
				if _, ok := d.Cutover[role]; !ok && !cutoverImageAllowed(ev, s, role) {
					delete(d.AgentImage, role)
				}
			}
		}
	}
	for role, p := range d.Publish {
		if len(p.Hosts) == 0 {
			delete(d.Publish, role)
		}
	}
	var soonest time.Duration
	if d.Gate.State == GateOpen {
		d.Reclaim, soonest = reclaim(ev, s, topologyOpen)
	}

	// 4. plan·NextTick
	phase := observation.PhaseNormal
	if cursor.Active() && cursor.Transition == TransitionBlueGreen {
		switch cursor.Phase {
		case PhaseConfirm, PhaseSuspect:
			phase = observation.PhasePrepare
		case PhaseSwitch, PhaseResume:
			phase = observation.PhaseSwitch
		case PhaseSettle:
			phase = observation.PhaseSettle
		}
	} else if bundle != nil {
		phase = observation.PhasePrepare
	}
	d.Observation = buildPlan(s, bundle, phase, cursor.Active())
	d.NextTick = s.Timing.ReconcileInterval
	if cursor.Active() {
		d.NextTick = s.Timing.ReconcileFastInterval
	}
	if soonest > 0 && soonest < d.NextTick {
		d.NextTick = soonest
	}

	// 5. status
	d.Status = StatusOut{Transition: cursor, Collect: collect, Report: report(ev, s, d, cursor), Conditions: conditions(ev, s, d, cursor)}
	return d
}

// stableReader 는 안정 상태의 reader 게시와 준비 모드 TLS 게시다. writer 는 현재 게시가 writer 와 같을 때 TLS 만 맞춘다.
func stableReader(ev Evidence, o Options, s Snapshot, d *Decision, bundle *BlueGreenCollect) {
	tls := o.UserServerTLSMode
	if bundle != nil {
		tls = tlsRequire
	}
	if p, _ := readerPublication(ev, o, ev.Published[RoleReader], s.ContractVersion); p != nil {
		p.ServerTLSMode = tls
		d.Publish[RoleReader] = *p
	}
	if ev.WriterState == WriterPresent && !ev.writerVeto(ev.Writer) {
		if h := ev.hostOf(ev.Writer); h != "" {
			d.Publish[RoleWriter] = Publication{ContractVersion: s.ContractVersion, Hosts: []string{h}, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: tls}
		}
	}
}

// rebindReceipts 는 cutover 완료 tick 에 활성 Receipt 의 host·port·mode 를 유지한 채 게시 목표를 현행 Contract·desiredGeneration=1 로 다시 묶는다.
func rebindReceipts(c *Cursor, ev Evidence, version int32) *Cursor {
	out := cloneCursor(c)
	rebind := func(recs map[Role]Receipt) {
		for role, r := range recs {
			r.ContractVersion, r.Generation = version, 1
			if pub := ev.Published[role]; pub != nil {
				r.Generation = pub.Generation
			}
			r.ConvergedGeneration = 0
			if converged(ev, role, r.ContractVersion, r.Generation) {
				r.ConvergedGeneration = r.Generation
			}
			recs[role] = r
		}
	}
	if out.Writer != nil {
		rebind(out.Writer.Published)
	}
	if out.BlueGreen != nil {
		rebind(out.BlueGreen.TargetIPPublished)
		rebind(out.BlueGreen.Published)
	}
	return out
}

// gate 는 이번 tick 의 외부 효과 범위다.
func gate(ev Evidence, s Snapshot, ag agentOutcome) Gate {
	var reasons []string
	if s.CR.Deleting {
		reasons = append(reasons, "CR deleting")
	}
	if len(s.CR.SpecRejected) > 0 {
		reasons = append(reasons, "SpecRejected")
	}
	if !ev.KubernetesKnown {
		reasons = append(reasons, "Kubernetes observation incomplete")
	}
	for role, p := range ev.Published {
		if p != nil && p.Broken {
			reasons = append(reasons, string(role)+" current Desired broken")
		}
	}
	if len(reasons) > 0 {
		return Gate{State: GateClosed, Reasons: reasons}
	}
	if ev.ContractMismatch {
		if ag.rollout != nil && len(ag.rollout.CutoverDesired) > 0 {
			return Gate{State: GateAgentCutoverOnly, Reasons: []string{"ContractMismatch: approved clean cutover"}}
		}
		return Gate{State: GateClosed, Reasons: append([]string{"ContractMismatch: no approved cutover"}, ag.reasons...)}
	}
	return Gate{State: GateOpen, Reasons: ag.reasons}
}

// cutoverImageAllowed 는 AgentCutoverOnly 에서 그 역할의 image patch 가 cutover 의 일부인지다(새 key 가 이미 있어야 한다).
func cutoverImageAllowed(ev Evidence, s Snapshot, role Role) bool {
	return ev.Published[role] != nil
}

// buildPlan 은 ObservationPlan 이다. Credentials 는 비어 있다.
func buildPlan(s Snapshot, bundle *BlueGreenCollect, phase observation.Phase, transition bool) observation.ObservationPlan {
	o, t := s.Options, s.Timing
	plan := observation.ObservationPlan{
		Phase: phase,
		Source: observation.DiscoverySpec{Lane: observation.LaneSource,
			Writer:         observation.Endpoint{Host: o.ClusterName + ".cluster-" + o.EndpointDomain, Port: o.Port},
			Reader:         observation.Endpoint{Host: o.ClusterName + ".cluster-ro-" + o.EndpointDomain, Port: o.Port},
			EndpointDomain: o.EndpointDomain, Mode: observation.ModeNormal, Every: t.DiscoveryInterval},
		Monitor:  observation.MonitorPolicy{Every: t.MonitorInterval, MissingThreshold: o.MissingThreshold, MissingAfter: o.MissingAfter},
		Database: o.Database, SSLMode: o.SSLMode, Timeout: t.PostgresTimeout, Lifetime: t.PostgresConnectInterval,
	}
	if o.BlueGreenEnabled {
		plan.Metadata = &observation.MetadataSpec{Function: t.MetadataFunction, Every: t.MetadataInterval, Source: plan.Source.Writer}
	}
	if bundle != nil {
		plan.Source.Mode, plan.Source.DeploymentIdentifier = observation.ModeBlueGreen, bundle.DeploymentIdentifier
		plan.Target = &observation.DiscoverySpec{Lane: observation.LaneTarget,
			Writer:         observation.Endpoint{Host: bundle.Target.WriterEndpoint, Port: int(bundle.Target.Port)},
			Reader:         observation.Endpoint{Host: bundle.Target.ReaderEndpoint, Port: int(bundle.Target.Port)},
			EndpointDomain: o.EndpointDomain, Mode: observation.ModeBlueGreen, Every: t.DiscoveryInterval, DeploymentIdentifier: bundle.DeploymentIdentifier}
		if plan.Target.Reader.Host == "" {
			plan.Target.Reader = plan.Target.Writer
		}
		plan.Monitor.Every = t.MonitorPreparedInterval
		if plan.Metadata != nil {
			plan.Metadata.Every = t.MetadataPrepared
			plan.Metadata.Target = &observation.Endpoint{Host: bundle.Target.WriterEndpoint, Port: int(bundle.Target.Port)}
		}
	}
	if transition {
		plan.Monitor.Every = t.MonitorFastInterval
		if plan.Metadata != nil {
			plan.Metadata.Every = t.MetadataFast
		}
	}
	return plan
}

// report 는 표시용 사실이다.
func report(ev Evidence, s Snapshot, d Decision, cursor *Cursor) Report {
	r := Report{Writer: ev.hostOf(ev.Writer), Published: map[Role]PublishedReport{}, Health: map[observation.Lane]map[string]string{}, AckedPods: map[Role][]string{}, Gate: d.Gate.State, SelfResumed: ev.SelfResumed, LastObserved: s.Now}
	if p := ev.Published[RoleReader]; p != nil {
		r.Readers = p.Hosts
	}
	for role, p := range ev.Published {
		if p == nil {
			continue
		}
		r.Published[role] = PublishedReport{ContractVersion: s.ContractVersion, Generation: p.Generation, Hosts: p.Hosts, RetainedContracts: ev.RetainedKeys[role]}
		r.AckedPods[role] = ackedPods(ev, role)
	}
	lanes := map[observation.Lane]map[string]MemberHealth{observation.LaneSource: ev.Health}
	if ev.Target != nil {
		lanes[observation.LaneTarget] = ev.TargetHealth
	}
	for lane, hs := range lanes {
		r.Health[lane] = map[string]string{}
		for id, h := range hs {
			switch {
			case !h.Known:
				r.Health[lane][id] = "unknown"
			case h.Healthy && h.Reachable:
				r.Health[lane][id] = "healthy"
			case h.Reachable:
				r.Health[lane][id] = "reachable"
			default:
				r.Health[lane][id] = "unreachable"
			}
		}
	}
	if ev.RDSSuccess != nil {
		m := &MetadataReport{}
		if ev.RDSSuccess.Cluster != nil {
			m.ClusterStatus = ev.RDSSuccess.Cluster.Status
		}
		for _, in := range ev.RDSSuccess.Instances {
			m.Instances = append(m.Instances, InstanceReport{Name: in.Identifier, Status: in.Status})
		}
		if ev.RDSSuccess.Cluster != nil {
			for _, mb := range ev.RDSSuccess.Cluster.Members {
				for i := range m.Instances {
					if m.Instances[i].Name == mb.Identifier {
						m.Instances[i].IsWriter = mb.IsWriter
					}
				}
			}
		}
		if bg := deploymentSeen(ev); bg != nil {
			m.BlueGreenDeployment, m.BlueGreenStatus = bg.DeploymentIdentifier, string(bg.Status)
		}
		r.Metadata = m
	}
	return r
}

// conditions 는 다섯 condition 이다.
func conditions(ev Evidence, s Snapshot, d Decision, cursor *Cursor) []Condition {
	var out []Condition
	// SpecAccepted
	if len(s.CR.SpecRejected) > 0 {
		out = append(out, Condition{Type: "SpecAccepted", Status: false, Reason: "SpecRejected", Message: strings.Join(s.CR.SpecRejected, "; ")})
	} else {
		out = append(out, Condition{Type: "SpecAccepted", Status: true, Reason: "Accepted"})
	}
	// AgentCompatible
	if ev.ContractMismatch {
		out = append(out, Condition{Type: "AgentCompatible", Status: false, Reason: "ContractMismatch"})
	} else {
		out = append(out, Condition{Type: "AgentCompatible", Status: true, Reason: "ContractMatch"})
	}
	// Ready
	ready := Condition{Type: "Ready", Status: true, Reason: "Published"}
	switch {
	case len(ev.SelfResumed) > 0:
		ready = Condition{Type: "Ready", Status: false, Reason: "SelfResumed", Message: strings.Join(ev.SelfResumed, ",")}
	case ev.ContractMismatch:
		ready = Condition{Type: "Ready", Status: false, Reason: "ContractMismatch"}
	case !ev.KubernetesKnown || !ev.Discovered || ev.WriterState != WriterPresent:
		ready = Condition{Type: "Ready", Status: false, Reason: "EvidenceUnknown", Message: strings.Join(d.Gate.Reasons, "; ")}
	default:
		for _, role := range Roles {
			if p := ev.Published[role]; p == nil || !converged(ev, role, s.ContractVersion, p.Generation) {
				ready = Condition{Type: "Ready", Status: false, Reason: "PendingAck", Message: string(role)}
				break
			}
		}
	}
	out = append(out, ready)
	// ReaderFallback: 이번 tick 의 reader 게시 의도(없으면 현재 게시)에 writer 가 들어가 있는가
	fallback := false
	var hosts []string
	if p, ok := d.Publish[RoleReader]; ok {
		hosts = p.Hosts
	} else if p := ev.Published[RoleReader]; p != nil {
		hosts = p.Hosts
	}
	if ev.WriterState == WriterPresent {
		p := &PublishedFacts{Hosts: hosts}
		for _, h := range p.Hosts {
			if h == ev.hostOf(ev.Writer) && !s.Options.WriterIsAlsoReader {
				fallback = true
			}
		}
	}
	if fallback {
		out = append(out, Condition{Type: "ReaderFallback", Status: true, Reason: "WriterInReaderPool"})
	} else {
		out = append(out, Condition{Type: "ReaderFallback", Status: false, Reason: "FallbackInactive"})
	}
	// Transitioning
	if cursor.Active() {
		out = append(out, Condition{Type: "Transitioning", Status: true, Reason: string(cursor.Transition), Message: string(cursor.Phase) + "/" + string(cursor.Step)})
	} else {
		out = append(out, Condition{Type: "Transitioning", Status: false, Reason: "Stable"})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Type < out[j].Type })
	return out
}
