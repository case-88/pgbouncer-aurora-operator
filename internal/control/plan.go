package control

import (
	"sort"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// observationPlan 은 이 tick 이 Coordinator 에 넘길 관측 계획이다(§5.11 8단계). Credentials 는 runtime 이 채운다.
// member 별 이름·IP·기대 신원은 Coordinator 가 generation 에서 투영한다 — control 은 lane 의 연결 재료·모드·주기·
// 시작 기준과 투영 구간(Phase)만 정한다.
func observationPlan(s Snapshot, ev Evidence, c *Cursor, bundle *BlueGreenCollect) observation.ObservationPlan {
	o, tm := s.Options, s.Timing
	bg := activeBlueGreen(c)
	p := observation.ObservationPlan{
		Phase: planPhase(c, bundle),
		Source: observation.DiscoverySpec{
			Lane:           observation.LaneSource,
			Writer:         observation.Endpoint{Host: clusterEndpoint(o, false), Port: o.Port},
			Reader:         observation.Endpoint{Host: clusterEndpoint(o, true), Port: o.Port},
			EndpointDomain: o.EndpointDomain,
			Mode:           observation.ModeNormal,
			Every:          tm.DiscoveryInterval,
		},
		Monitor: observation.MonitorPolicy{
			Every: monitorEveryFor(c, bundle, tm), MissingThreshold: o.MissingThreshold, MissingAfter: o.MissingAfter,
		},
		Database: o.Database,
		SSLMode:  o.SSLMode,
	}
	switch {
	case bg != nil:
		// 활성 전환 D: source 기준과 target 좌표는 cursor 가 소유한다. collect 가 다른 배포(E)여도 섞지 않는다.
		p.Source.Mode = observation.ModeBlueGreen
		p.Source.DeploymentIdentifier = bg.DeploymentIdentifier
		p.Source.StartGeneration = cachedGeneration(bg.SourceStart)
		t := targetSpec(o, tm, bg.DeploymentIdentifier, bg.TargetWriterEndpoint, bg.TargetReaderEndpoint, bg.TargetPort)
		if bundle != nil && bundle.DeploymentIdentifier == bg.DeploymentIdentifier {
			t.StartGeneration = cachedGeneration(bundle.Target.Start)
		}
		p.Target = &t
		// target lane 이 신선하지 않으면(green 임시 cluster endpoint 가 사라졌다) settle 좌표를 source current 로 만든다.
		// 재시작 뒤에는 target slot 에 Current 가 없어 target 쪽 좌표가 아예 생기지 않는다(D-128). 좌표는 관측일 뿐이고,
		// 그 좌표로 인계하려면 canonicalHandover 가 전환 완료 근거와 신원을 따로 확인한다.
		p.SettleViaSource = p.Phase == observation.PhaseSettle && !ev.TargetCurrentFresh &&
			startNamed(ev.SourceCurrent, startNames(bg.SourceStart))
	case bundle != nil:
		p.Source.Mode = observation.ModeBlueGreen
		p.Source.DeploymentIdentifier = bundle.DeploymentIdentifier
		p.Source.StartGeneration = cachedGeneration(bundle.Source.Start)
		t := targetSpec(o, tm, bundle.DeploymentIdentifier, bundle.Target.WriterEndpoint, bundle.Target.ReaderEndpoint, bundle.Target.Port)
		t.StartGeneration = cachedGeneration(bundle.Target.Start)
		p.Target = &t
	}
	// metadata 함수는 Blue/Green 기능이 켜졌거나 활성 전환이 있으면 묻는다. 함수 이름이 없으면 묻지 않는다.
	if tm.MetadataFunction != "" && (o.BlueGreenEnabled || bg != nil) {
		m := &observation.MetadataSpec{Function: tm.MetadataFunction, Every: metadataEveryFor(c, bundle, tm), Source: p.Source.Writer}
		if p.Target != nil {
			te := p.Target.Writer
			m.Target = &te
		}
		p.Metadata = m
	}
	return p
}

func activeBlueGreen(c *Cursor) *BlueGreenPayload {
	if c.Active() && c.Transition == TransitionBlueGreen {
		return c.BlueGreen
	}
	return nil
}

// planPhase 는 §5.11 8단계의 투영 구간 표다. settle 은 Settle 단계보다 먼저 시작한다 —
// 한방은 Switch/Done, 두방은 Resume/Done 이 target IP 게시 경계다.
func planPhase(c *Cursor, bundle *BlueGreenCollect) observation.Phase {
	if bg := activeBlueGreen(c); bg != nil {
		switch c.Phase {
		case PhaseConfirm, PhaseSuspect:
			return observation.PhasePrepare
		case PhaseSwitch:
			if c.Step == StepDone && bg.OneShot {
				return observation.PhaseSettle
			}
			return observation.PhaseSwitch
		case PhaseResume:
			if c.Step == StepDone {
				return observation.PhaseSettle
			}
			return observation.PhaseSwitch
		case PhaseSettle:
			return observation.PhaseSettle
		}
	}
	if bundle != nil {
		return observation.PhasePrepare
	}
	return observation.PhaseNormal
}

func monitorEveryFor(c *Cursor, bundle *BlueGreenCollect, tm Timing) time.Duration {
	switch {
	case c.Active():
		return tm.MonitorFastInterval
	case bundle != nil:
		return tm.MonitorPreparedInterval
	default:
		return tm.MonitorInterval
	}
}

func metadataEveryFor(c *Cursor, bundle *BlueGreenCollect, tm Timing) time.Duration {
	switch {
	case c.Active():
		return tm.MetadataFast
	case bundle != nil:
		return tm.MetadataPrepared
	default:
		return tm.MetadataInterval
	}
}

// clusterEndpoint 는 source 표준 cluster endpoint 다. "<ClusterName>.cluster[-ro]-<EndpointDomain>".
func clusterEndpoint(o Options, reader bool) string {
	if o.ClusterName == "" || o.EndpointDomain == "" {
		return ""
	}
	if reader {
		return o.ClusterName + ".cluster-ro-" + o.EndpointDomain
	}
	return o.ClusterName + ".cluster-" + o.EndpointDomain
}

func targetSpec(o Options, tm Timing, id, writer, reader string, port int32) observation.DiscoverySpec {
	return observation.DiscoverySpec{
		Lane:                 observation.LaneTarget,
		Writer:               observation.Endpoint{Host: writer, Port: int(port)},
		Reader:               observation.Endpoint{Host: reader, Port: int(port)},
		EndpointDomain:       o.EndpointDomain,
		Mode:                 observation.ModeBlueGreen,
		Every:                tm.DiscoveryInterval,
		DeploymentIdentifier: id,
	}
}

// cachedGeneration 은 status 에 보존한 baseline 을 관측 generation 으로 되살린다. 관측 시각은 원래 값 그대로다.
func cachedGeneration(sg *StartGeneration) *observation.Generation {
	if sg == nil {
		return nil
	}
	top := observation.Topology{Writer: sg.Writer, Readers: append([]string(nil), sg.Readers...), Port: int(sg.Port),
		Endpoints: make(map[string]string, len(sg.Endpoints))}
	if sg.Writer != "" {
		top.WriterCount = 1
		top.Rows = append(top.Rows, observation.ReplicaRow{ServerID: sg.Writer, Role: observation.RoleWriter})
	}
	for _, r := range sg.Readers {
		top.Rows = append(top.Rows, observation.ReplicaRow{ServerID: r, Role: observation.RoleReader})
	}
	for id, h := range sg.Endpoints {
		top.Endpoints[id] = h
	}
	ips := make(map[string]observation.MemberIP, len(sg.MemberIPs))
	for h, ip := range sg.MemberIPs {
		ips[h] = observation.MemberIP{Address: ip}
	}
	return &observation.Generation{Number: sg.Number, Topology: top, ObservedAt: sg.ObservedAt, MemberIPs: ips,
		Source: observation.GenerationCached}
}

// startBaseline 은 live generation 에서 내구 baseline 을 만든다(§5.11b 4.2). gen 이 nil 이거나 cached 면 nil 이다.
// resolve 에 실패한 hostname 은 MemberIPs 에 넣지 않는다. ObservedAt 은 관측 시각 그대로다.
func startBaseline(gen *observation.Generation) *StartGeneration {
	if gen == nil || gen.Source != observation.GenerationLive {
		return nil
	}
	top := gen.Topology
	sg := &StartGeneration{Number: gen.Number, ObservedAt: gen.ObservedAt, Writer: top.Writer,
		Readers: append([]string(nil), top.Readers...), Endpoints: make(map[string]string, len(top.Endpoints)),
		MemberIPs: map[string]string{}, Port: int32(top.Port)}
	sort.Strings(sg.Readers)
	for id, h := range top.Endpoints {
		sg.Endpoints[id] = h
	}
	for h, ip := range gen.MemberIPs {
		if ip.Address != "" {
			sg.MemberIPs[h] = ip.Address
		}
	}
	return sg
}
