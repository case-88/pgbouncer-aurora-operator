package control

import (
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// bgEnv 는 world(source) 위에 target lane·metadata·RDS 배포를 얹은 세상이다.
type bgEnv struct {
	w       *world
	collect Collect
	green   []string // [0] 이 green writer
	// metadata 함수가 답하는 상태와 출처. status 가 빈 값이면 Present=false 다.
	status observation.SwitchStatus
	from   observation.Lane
	// greenWritable: green writer 가 쓰기 가능하다. blueLocked: blue writer 가 읽기 전용이다.
	greenWritable, blueLocked bool
	// noSuspend·noDrop: suspendBlueWriteConnections·dropBlueConnections 를 끈다(기본은 둘 다 켜짐).
	noSuspend, noDrop bool
	// handedOver: source 표준 이름이 green IP 로 resolve 되고 그 이름 probe 가 green member 에 닿는다.
	handedOver bool
	deployment bool // RDS 가 배포를 확인했다. false 면 "없음" 을 성공적으로 답한다
	// movedWriterIP 가 있으면 green writer 가 그 IP 로 resolve 된다(전환 중 IP 변경).
	movedWriterIP string
	// unsupported: 두 lane 모두 metadata 함수를 지원하지 않는다(Suspect 경로).
	unsupported bool
	// rdsRound 가 있으면 RDS 성공 회차를 이것으로 바꾼다.
	rdsRound *observation.RDSRound
	// dupTargetIP: 인계 뒤 source 이름 둘이 같은 green IP 로 resolve 된다.
	dupTargetIP bool
	// nameUnknown: source 이름 좌표 probe 가 아직 없다(Known=false).
	nameUnknown bool
	// badName 에 든 source 이름(index)은 인계 뒤에도 blue member 에 닿는다(그 이름만 인계 증거 ⑤ 실패).
	badName map[int]bool
	// sharedReaderIP: target member green[2] 가 green[1] 과 같은 IP 로 resolve 된다.
	sharedReaderIP bool
	// steady 가 있으면 blue·green writer probe 의 지금 쓰기 상태가 그 시간 전에 시작됐다 — Edges 에 그때 끝난 반대
	// 상태 구간의 마지막 표본을 둔다(Edges 는 구간마다 마지막 표본만 남긴다).
	steady time.Duration
	// greenGone: 이름 교체로 green member 의 신원이 바뀌어 target probe 가 모두 도달 실패다. 그 전에 본 마지막 응답은
	// 읽기 전용이었다(steady 전).
	greenGone bool
	// ipUnknown 에 든 target member(index)는 IP 좌표 probe 결과가 아직 없다(member id 가 바뀌어 probe 를 새로 만드는 중).
	ipUnknown map[int]bool
	// ipIdentity 는 target member(index)의 IP 좌표가 답하는 신원을 바꾼다.
	ipIdentity map[int]string
	// nameStuck 에 든 target member(index)의 이름 좌표는 DNS 지연 중 옛 blue 에 붙은 연결을 재사용해 -old1 로 답한 지
	// 오래다 — 실패가 unhealthy 조건을 넘었다. ipDown 에 든 member 의 IP 좌표는 연결에 실패한 지 오래다.
	nameStuck, ipDown map[int]bool
	// srcNameIdentity·srcIPIdentity 는 source current 가 green 일 때(tempNames) source lane 의 그 member(index) 이름·IP
	// 좌표가 답하는 신원을 바꾼다. 이름 좌표 연결이 옛 blue 에 붙어 재사용되거나, IP 가 옛 회차 결과인 경우다 — target lane
	// 없이 인계할 때 ⑤·⑥ 이 각각 필요한지 본다.
	srcNameIdentity, srcIPIdentity map[int]string
	// renamed 에 든 member(index)는 인스턴스 이름 교체가 끝났다. target member id 가 원래(blue) 이름이 되고
	// (예: orders-0-green-xxxx → orders-0), 옛 blue IP 는 -old1 신원으로 답한다.
	renamed map[int]bool
	// staleDNS 에 든 member(index)는 이름 교체 직후 원래 이름이 아직 옛 blue IP 로 풀린다(몇 초~십수 초). 그 이름과 그
	// IP 로 닿는 곳은 옛 blue 라 -old1 신원으로 답한다(라이브 2026-12-14 03:52:57).
	staleDNS map[int]bool
	// tempNames: source cluster endpoint 가 green 을 가리킨다. source current 의 member 는 green member 다 — 이름 교체 전이면
	// 임시 이름, 끝났으면 원래 이름이다. 그 이름 좌표는 green member 에 닿는다(라이브 관측 2026-12-14).
	tempNames bool
	// targetDead: green 임시 cluster endpoint 가 사라져 target lane 회차가 실패한다. 마지막 성공 회차는 낡은 채 남는다.
	// targetGone: 재시작 뒤라 target slot 에 Current 가 아예 없다(Start 만 심긴다).
	targetDead, targetGone bool
	// noSourceStart: source slot 에 아직 Start 가 없다(준비 모드의 첫 완성 회차 전).
	noSourceStart bool
	// startTemp: source slot 의 Start 가 green 임시 이름의 회차다(전환이 시작된 뒤 slot 이 Start 를 잡았다).
	startTemp bool
	// plan 은 직전 tick 의 관측 계획이다. SettleViaSource 면 Coordinator 처럼 source current 의 IP 좌표를 만든다.
	plan observation.ObservationPlan
}

func targetInstances(ids []string) []observation.Instance {
	out := make([]observation.Instance, len(ids))
	for i, id := range ids {
		out[i] = observation.Instance{Identifier: id}
	}
	return out
}

func (e *bgEnv) gip(i int) string {
	if e.staleDNS[i] {
		return blueIP(i)
	}
	if i == 0 && e.movedWriterIP != "" {
		return e.movedWriterIP
	}
	if i == 2 && e.sharedReaderIP {
		return greenIP(1)
	}
	return greenIP(i)
}

// tid 는 target member i 의 server_id 다. 이름 교체가 끝난 member 는 원래(blue) 이름이다.
func (e *bgEnv) tid(i int) string {
	if e.renamed[i] {
		return e.blue()[i]
	}
	return e.green[i]
}

func (e *bgEnv) blue() []string {
	return append([]string{e.w.writer}, e.w.readers...)
}

// answer 는 member i 의 이름이나 IP 로 닿은 인스턴스가 답하는 신원이다. 원래 이름이 아직 옛 blue 로 풀리면 -old1 이다.
func (e *bgEnv) answer(i int) string {
	if e.staleDNS[i] {
		return e.blue()[i] + "-old1"
	}
	return e.tid(i)
}

const greenDomainHost = ".c9x1.rds"

func blueIP(i int) string  { return "10.0.0." + string(rune('1'+i)) }
func greenIP(i int) string { return "10.0.1." + string(rune('1'+i)) }

func newBG() *bgEnv {
	w := stableWorld()
	w.published = map[PgBouncerGroup]*PublishedFacts{
		writerGroup:        {Generation: 1, Hosts: []string{host("orders-1")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"},
		defaultReaderGroup: {Generation: 1, Hosts: []string{host("orders-2"), host("orders-3")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"},
	}
	w.acked = map[PgBouncerGroup]int64{writerGroup: 1, defaultReaderGroup: 1}
	return &bgEnv{w: w, green: []string{"orders-1-green", "orders-2-green"}, status: observation.SwitchAvailable,
		from: observation.LaneTarget, deployment: true}
}

func (e *bgEnv) snapshot() Snapshot {
	s := e.w.snapshot()
	now := e.w.now
	seen := now.Add(-50 * time.Millisecond)
	s.Collect = e.collect
	s.Options.BlueGreenEnabled = true
	s.Options.SwitchTimeout, s.Options.SwitchResumeTimeout = 2*time.Minute, 30*time.Second
	s.Options.SuspendBlueWriteConnections, s.Options.DropBlueConnections = !e.noSuspend, !e.noDrop
	s.Timing.MetadataFunction = "rds_tools.show_topology"
	s.Timing.MetadataInterval, s.Timing.MetadataPrepared, s.Timing.MetadataFast = time.Minute, time.Second, 100*time.Millisecond

	// source: blue 이름과 그 IP. 인계 뒤에는 같은 이름이 green IP 로 resolve 된다.
	blue := e.blue()
	src := s.Discovery[observation.LaneSource]
	src.DeploymentIdentifier = "bgd-1"
	cur := *src.Current
	cur.MemberIPs = map[string]observation.MemberIP{}
	startIPs := map[string]observation.MemberIP{}
	for i, id := range blue {
		startIPs[host(id)] = observation.MemberIP{Address: blueIP(i)}
		ip := blueIP(i)
		if e.handedOver && i < len(e.green) && !e.staleDNS[i] {
			ip = greenIP(i)
			if e.dupTargetIP {
				ip = greenIP(0)
			}
		}
		cur.MemberIPs[host(id)] = observation.MemberIP{Address: ip}
	}
	start := cur
	start.MemberIPs = startIPs
	src.Start = &start
	greenGen := func() observation.Generation {
		g := cur
		g.Topology = observation.Topology{Writer: e.tid(0), WriterCount: 1, Port: 5432, Endpoints: map[string]string{}}
		g.MemberIPs = map[string]observation.MemberIP{}
		for i := range e.green {
			id := e.tid(i)
			if i > 0 {
				g.Topology.Readers = append(g.Topology.Readers, id)
			}
			g.Topology.Endpoints[id] = host(id)
			g.MemberIPs[host(id)] = observation.MemberIP{Address: e.gip(i)}
		}
		return g
	}
	if e.startTemp {
		g := greenGen()
		src.Start = &g
	}
	if e.noSourceStart {
		src.Start = nil
	}
	if e.tempNames {
		cur = greenGen()
	}
	src.Current = &cur
	s.Discovery[observation.LaneSource] = src

	// target: green topology 와 IP. 사라진 green 임시 cluster endpoint 로는 회차가 실패하고 마지막 성공만 낡은 채 남는다.
	tgen := greenGen()
	tgen.Number, tgen.ObservedAt, tgen.Source = 3, seen, observation.GenerationLive
	td := observation.Discovery{Lane: observation.LaneTarget, DeploymentIdentifier: "bgd-1", Current: &tgen,
		LatestAttempt: observation.Attempt{StartedAt: seen, ObservedAt: seen, Checked: true}}
	if e.targetDead || e.targetGone {
		tgen.ObservedAt = now.Add(-30 * time.Second)
		td.LatestAttempt.Checked = false
	}
	if e.targetGone {
		td.Current = nil
	}
	s.Discovery[observation.LaneTarget] = td

	probe := func(lane observation.Lane, member string, kind observation.CoordinateKind, addr, expect, identity string, ro bool) {
		k := observation.ProbeKey{Lane: lane, Member: member, Coordinate: observation.Coordinate{Kind: kind, Address: addr}}
		// 실제 monitor 처럼 기대한 신원으로 답했을 때만 도달이다. 신원이 다르면 방금 시작한 실패 구간이다.
		ok := identity == expect
		last := observation.ProbeResult{ObservedAt: seen, Reachable: ok, ReadOnly: ro, InRecovery: ro, Identity: identity}
		lv := observation.Level{Reachable: true, Count: 100, Since: now.Add(-time.Hour)}
		if !ok {
			lv = observation.Level{Count: 1, Since: seen}
		}
		p := observation.Probe{Key: k, ExpectedIdentity: expect, ObservedAt: seen, Last: &last, Level: lv}
		if e.steady > 0 && (member == e.w.writer || member == e.green[0]) {
			prev := last
			prev.ObservedAt, prev.ReadOnly, prev.InRecovery = now.Add(-e.steady), !ro, !ro
			p.Edges = []observation.ProbeResult{prev, last}
		}
		if lane == observation.LaneTarget && e.greenGone {
			// 마지막 응답(읽기 전용)은 Edges 에 남고, 응답하지 못한 결과는 Edges 에 들어가지 않는다.
			before := last
			before.ObservedAt, before.ReadOnly, before.InRecovery = now.Add(-e.steady), true, true
			p.Edges = []observation.ProbeResult{before}
			p.Last = &observation.ProbeResult{ObservedAt: seen, Identity: strings.TrimSuffix(member, "-green")}
			p.Level = observation.Level{Count: 100, Since: now.Add(-e.steady)}
		}
		s.Probes[k] = p
	}
	// failLong 은 그 좌표의 실패가 unhealthy 조건을 넘은 지 오래라고 둔다.
	failLong := func(lane observation.Lane, member string, kind observation.CoordinateKind, addr string) {
		k := observation.ProbeKey{Lane: lane, Member: member, Coordinate: observation.Coordinate{Kind: kind, Address: addr}}
		p := s.Probes[k]
		p.Level = observation.Level{Count: 100, Since: now.Add(-time.Minute)}
		s.Probes[k] = p
	}
	for i := range e.green {
		id := e.tid(i)
		ro := i > 0 || !e.greenWritable
		ident := e.answer(i)
		if v := e.ipIdentity[i]; v != "" {
			ident = v
		}
		if e.ipDown[i] {
			ident = "" // 연결 실패는 신원이 없다
		}
		if !e.ipUnknown[i] {
			probe(observation.LaneTarget, id, observation.CoordinateIP, e.gip(i), id, ident, ro)
			if e.ipDown[i] {
				failLong(observation.LaneTarget, id, observation.CoordinateIP, e.gip(i))
			}
		}
		nameIdent := e.answer(i)
		if e.nameStuck[i] {
			nameIdent = e.blue()[i] + "-old1"
		}
		probe(observation.LaneTarget, id, observation.CoordinateName, host(id), id, nameIdent, ro)
		if e.nameStuck[i] {
			failLong(observation.LaneTarget, id, observation.CoordinateName, host(id))
		}
	}
	if e.tempNames {
		for i := range e.green {
			id, ro := e.tid(i), i > 0 || !e.greenWritable
			nameIdent, ipIdent := e.answer(i), e.answer(i)
			if v := e.srcNameIdentity[i]; v != "" {
				nameIdent = v
			}
			if v := e.srcIPIdentity[i]; v != "" {
				ipIdent = v
			}
			probe(observation.LaneSource, id, observation.CoordinateName, host(id), id, nameIdent, ro)
			if e.plan.SettleViaSource {
				probe(observation.LaneSource, id, observation.CoordinateIP, e.gip(i), id, ipIdent, ro)
			}
		}
	}
	for i, id := range blue {
		if e.tempNames && e.renamed[i] {
			continue // source current 가 이름 교체를 마친 green 이다. 그 member 의 좌표는 위에서 만들었다
		}
		ro := i > 0 || e.blueLocked
		ident := id
		if e.renamed[i] {
			ident = id + "-old1" // 이름 교체 뒤 옛 blue 는 -old1 이다
		}
		probe(observation.LaneSource, id, observation.CoordinateIP, blueIP(i), id, ident, ro)
		if e.nameUnknown {
			// world.snapshot 이 만든 이름 좌표 probe 를 지운다. 남겨 두면 좌표가 Known=true 로 읽힌다.
			delete(s.Probes, observation.ProbeKey{Lane: observation.LaneSource, Member: id,
				Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: host(id)}})
			continue
		}
		if e.handedOver && i < len(e.green) && !e.badName[i] {
			// settle 투영: 표준 이름이 green member 에 닿는다.
			probe(observation.LaneSource, id, observation.CoordinateName, host(id), e.tid(i), e.tid(i), i > 0 || !e.greenWritable)
		} else {
			nameIdent := id
			if e.staleDNS[i] {
				nameIdent = id + "-old1" // 원래 이름이 아직 옛 blue 로 풀린다
			}
			probe(observation.LaneSource, id, observation.CoordinateName, host(id), id, nameIdent, ro)
		}
	}

	if e.status != "" {
		s.Metadata = &observation.Metadata{StartedAt: seen, ObservedAt: seen, Checked: true, From: e.from, Present: true,
			Status: e.status, TargetEndpoint: "orders-green.cluster-x", TargetPort: 5432,
			Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportYes, observation.LaneTarget: observation.SupportYes}}
	}
	if e.unsupported {
		s.Metadata = &observation.Metadata{StartedAt: seen, ObservedAt: seen, Checked: true,
			Support: map[observation.Lane]observation.Support{observation.LaneSource: observation.SupportNo, observation.LaneTarget: observation.SupportNo}}
	}
	bg := observation.BlueGreen{Checked: true}
	if e.deployment {
		bg = observation.BlueGreen{Checked: true, Exists: true, DeploymentIdentifier: "bgd-1",
			TargetWriterEndpoint: "orders-green.cluster-x", TargetReaderEndpoint: "orders-green.cluster-ro-x", TargetPort: 5432,
			Status: observation.DeploymentAvailable, TargetInstances: targetInstances(e.green)}
	}
	s.RDS = &observation.RDS{LastSuccess: &observation.RDSRound{StartedAt: now.Add(-time.Minute), ObservedAt: now.Add(-time.Minute), BlueGreen: bg}}
	if e.rdsRound != nil {
		s.RDS = &observation.RDS{LastSuccess: e.rdsRound}
	}
	return s
}

// step 은 한 tick 을 돌리고, 게시를 key 에 반영하고(ack 면 Pod 도 Ack), status 를 다음 입력으로 옮긴다.
func (e *bgEnv) step(t *testing.T, ack bool) Decision {
	t.Helper()
	d := Decide(e.snapshot())
	c := d.Status.Transition
	if c != nil {
		t.Logf("%s/%s exit=%q ended=%v plan=%s publish=%d", c.Phase, c.Step, c.Exit, !c.EndedAt.IsZero(), d.Observation.Phase, len(d.Publish))
	}
	for _, g := range SortedGroups(d.Publish) {
		p := d.Publish[g]
		t.Logf("  %s gen=%d hosts=%v mode=%s tls=%q", g, p.Generation, p.Hosts, p.Mode, p.ServerTLSMode)
	}
	e.w.commit(d, ack, 100*time.Millisecond)
	e.collect = d.Status.Collect
	e.plan = d.Observation
	return d
}

func phaseOf(d Decision) string {
	c := d.Status.Transition
	if c == nil {
		return "none"
	}
	return string(c.Phase) + "/" + string(c.Step)
}

func TestBlueGreenTwoWay(t *testing.T) {
	e := newBG()
	// 준비: 묶음이 생기고 host 는 그대로, TLS 만 require 로 낮춘다.
	d := e.step(t, true)
	b := d.Status.Collect.BlueGreen
	if b == nil || b.Source.Start == nil || len(b.Source.Start.MemberIPs) != 3 || b.Target.Start != nil {
		t.Fatalf("prepare bundle = %+v", b)
	}
	if p := d.Publish[writerGroup]; p.ServerTLSMode != TLSRequire || p.Hosts[0] != host("orders-1") {
		t.Fatalf("prepare publish = %+v", p)
	}
	if d.Observation.Phase != observation.PhasePrepare || d.Observation.Target == nil || d.Observation.Source.StartGeneration == nil {
		t.Fatalf("prepare plan = %+v", d.Observation)
	}

	e.status = observation.SwitchInitiated
	d = e.step(t, true)
	if phaseOf(d) != "Confirm/Started" || len(d.Publish) != 0 || d.Status.Transition.BlueGreen.SourceStart == nil {
		t.Fatalf("confirm: %s publish=%v", phaseOf(d), d.Publish)
	}

	e.status, e.blueLocked = observation.SwitchInProgress, true
	d = e.step(t, true)
	w, r := d.Publish[writerGroup], d.Publish[defaultReaderGroup]
	if phaseOf(d) != "Switch/Started" || w.Mode != ModePauseReloadKillResume || w.Hosts[0] != greenIP(0) || w.ServerTLSMode != TLSRequire {
		t.Fatalf("switch writer: %s %+v", phaseOf(d), w)
	}
	if r.Mode.Pauses() || r.Hosts[0] != greenIP(1) {
		t.Fatalf("switch reader must not pause: %+v", r)
	}

	d = e.step(t, true)
	if phaseOf(d) != "Switch/Done" || d.Observation.Phase != observation.PhaseSwitch {
		t.Fatalf("switch done: %s plan=%s", phaseOf(d), d.Observation.Phase)
	}
	d = e.step(t, true) // green 이 아직 닫혀 있다
	if phaseOf(d) != "Switch/Done" {
		t.Fatalf("must wait for green writer: %s", phaseOf(d))
	}

	e.greenWritable = true
	d = e.step(t, true)
	if phaseOf(d) != "Resume/Started" || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("resume: %s %+v", phaseOf(d), d.Publish[writerGroup])
	}
	d = e.step(t, true)
	if phaseOf(d) != "Resume/Done" || d.Observation.Phase != observation.PhaseSettle {
		t.Fatalf("resume done: %s plan=%s", phaseOf(d), d.Observation.Phase)
	}
	d = e.step(t, true) // 인계 증거가 아직 없다
	if phaseOf(d) != "Resume/Done" {
		t.Fatalf("must wait for handover evidence: %s", phaseOf(d))
	}

	e.handedOver = true
	d = e.step(t, true)
	w = d.Publish[writerGroup]
	if phaseOf(d) != "Settle/Started" || w.Hosts[0] != host("orders-1") || w.ServerTLSMode != "" || w.Mode != ModeReload {
		t.Fatalf("settle: %s %+v", phaseOf(d), w)
	}
	d = e.step(t, true) // 완료 확인 전
	if phaseOf(d) != "Settle/Started" || d.RefreshRDS.IsZero() {
		t.Fatalf("must wait for completion with an RDS pull: %s refresh=%v", phaseOf(d), d.RefreshRDS)
	}
	e.status = observation.SwitchCompleted
	d = e.step(t, true)
	c := d.Status.Transition
	if phaseOf(d) != "Settle/Done" || c.EndedAt.IsZero() || c.Exit != ExitNormal || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("settle done: %s exit=%q last=%q", phaseOf(d), c.Exit, d.Status.Collect.LastDeployment)
	}
	// 끝낸 배포는 다시 준비하지 않는다: TLS 가 사용자 값으로 돌아온다.
	d = e.step(t, true)
	if d.Status.Collect.BlueGreen != nil || d.Observation.Phase != observation.PhaseNormal {
		t.Fatalf("finished deployment must not be prepared again: %+v plan=%s", d.Status.Collect.BlueGreen, d.Observation.Phase)
	}
}

func TestBlueGreenOneShot(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status, e.greenWritable = observation.SwitchInitiated, true
	e.step(t, true)
	e.status = observation.SwitchInProgress
	d := e.step(t, true)
	if w := d.Publish[writerGroup]; phaseOf(d) != "Switch/Started" || w.Mode != ModeReloadKill || !d.Status.Transition.BlueGreen.OneShot {
		t.Fatalf("one shot switch: %s %+v", phaseOf(d), w)
	}
	d = e.step(t, true)
	if phaseOf(d) != "Switch/Done" || d.Observation.Phase != observation.PhaseSettle {
		t.Fatalf("one shot switch done: %s plan=%s", phaseOf(d), d.Observation.Phase)
	}
	e.handedOver = true
	d = e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("one shot must skip Resume: %s", phaseOf(d))
	}
}

func TestBlueGreenFailureResumesFirst(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	e.step(t, true)
	e.step(t, true) // Switch/Done
	e.status = observation.SwitchFailed
	d := e.step(t, false) // resume 만 게시한다. 이 tick 의 게시는 key 에 쓰인다
	c := d.Status.Transition
	if c.Exit != ExitFailed || !c.EndedAt.IsZero() || len(d.Publish) != 1 || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("first failure tick: exit=%q ended=%v publish=%v", c.Exit, !c.EndedAt.IsZero(), d.Publish)
	}
	d = e.step(t, false) // resume 가 key 에 있다 → blue 이름으로 닫는다
	if w := d.Publish[writerGroup]; w.Hosts[0] != host("orders-1") || w.ServerTLSMode != "" {
		t.Fatalf("rollback publish: %+v", w)
	}
	if !d.Status.Transition.EndedAt.IsZero() {
		t.Fatal("must not end before the blue publication is durable")
	}
	d = e.step(t, false)
	c = d.Status.Transition
	if c.EndedAt.IsZero() || c.Exit != ExitFailed || d.Status.Collect.LastDeployment != "" {
		t.Fatalf("rollback end: exit=%q ended=%v last=%q", c.Exit, !c.EndedAt.IsZero(), d.Status.Collect.LastDeployment)
	}
	// AWS 는 실패한 배포를 남긴다. 되돌린 배포는 처리한 것으로 치지 않으므로 다시 준비해 같은 배포의 재시도를 받는다(D-111).
	e.status, e.blueLocked = observation.SwitchAvailable, false
	d = e.step(t, true)
	if b := d.Status.Collect.BlueGreen; b == nil || b.DeploymentIdentifier != "bgd-1" {
		t.Fatalf("a rolled-back deployment must be prepared again: %+v", b)
	}
	if w := d.Publish[writerGroup]; w.ServerTLSMode != TLSRequire {
		t.Fatalf("prepare mode must return for the retry: %+v", w)
	}
}

func TestBlueGreenConfirmTimeoutRestoresTLS(t *testing.T) {
	e := newBG()
	e.step(t, true)
	want := map[PgBouncerGroup][]string{
		writerGroup:        {host("orders-1")},
		defaultReaderGroup: {host("orders-2"), host("orders-3")},
	}
	for g := range want {
		if p := e.w.published[g]; p.ServerTLSMode != TLSRequire {
			t.Fatalf("setup: %s must be prepared with TLS require: %+v", g, p)
		}
	}
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.w.now = e.w.now.Add(3 * time.Minute)
	d := e.step(t, false)
	c := d.Status.Transition
	if c.Exit != ExitTimeout || !c.EndedAt.IsZero() {
		t.Fatalf("timeout cancel tick: exit=%q ended=%v", c.Exit, !c.EndedAt.IsZero())
	}
	for g, hosts := range want {
		p, ok := d.Publish[g]
		if !ok || p.ServerTLSMode != "" || !reflect.DeepEqual(p.Hosts, hosts) {
			t.Fatalf("timeout cancel tick: %s must return to the user TLS on the same hosts: published=%v %+v", g, ok, p)
		}
	}
	d = e.step(t, false)
	c = d.Status.Transition
	if c.EndedAt.IsZero() || d.Status.Collect.LastDeployment != "" {
		t.Fatalf("cancel end: ended=%v last=%q", !c.EndedAt.IsZero(), d.Status.Collect.LastDeployment)
	}
}

func TestBlueGreenSourceFallbackIsNotRegression(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInProgress
	e.step(t, true) // Confirm
	e.status, e.from = observation.SwitchAvailable, observation.LaneSource
	d := e.step(t, true)
	c := d.Status.Transition
	if c.Exit != "" || c.BlueGreen.LastTargetStatus != observation.SwitchInProgress {
		t.Fatalf("a source result must not count as regression: exit=%q last=%q", c.Exit, c.BlueGreen.LastTargetStatus)
	}
	e.from = observation.LaneTarget
	d = e.step(t, false)
	if d.Status.Transition.Exit != ExitFailed {
		t.Fatalf("a target regression must fail: exit=%q", d.Status.Transition.Exit)
	}
}

func TestBlueGreenUnknownRDSKeepsBundle(t *testing.T) {
	e := newBG()
	e.step(t, true)
	s := e.snapshot()
	s.RDS = &observation.RDS{LastSuccess: &observation.RDSRound{BlueGreen: observation.BlueGreen{Checked: false}}}
	if d := Decide(s); d.Status.Collect.BlueGreen == nil {
		t.Fatal("an unchecked RDS round must keep the bundle")
	}
	e.deployment = false
	if d := e.step(t, true); d.Status.Collect.BlueGreen != nil {
		t.Fatal("a confirmed absence must clear the bundle")
	}
}

// 평상시 계획은 source cluster endpoint 와 주기·부재 임계값을 싣는다. 비어 있으면 Coordinator 가 아무것도 관측하지 않는다.
func TestObservationPlanNormal(t *testing.T) {
	s := stableWorld().snapshot()
	// 기본값(3회, 30초)과 다른 값이어야 옵션을 그대로 옮기는지 가린다.
	s.Options.MissingThreshold, s.Options.MissingAfter = 5, 45*time.Second
	p := Decide(s).Observation
	t.Logf("plan source=%+v monitor=%+v phase=%s", p.Source.Writer, p.Monitor, p.Phase)
	if p.Phase != observation.PhaseNormal || p.Source.Writer.Host != "orders.cluster-"+testDomain ||
		p.Source.Reader.Host != "orders.cluster-ro-"+testDomain || p.Source.Mode != observation.ModeNormal ||
		p.Source.Every != 3*time.Second || p.Monitor.Every != 10*time.Second || p.Monitor.MissingThreshold != 5 ||
		p.Monitor.MissingAfter != 45*time.Second || p.Target != nil {
		t.Fatalf("normal plan = %+v", p)
	}
}

// 재시작: cursor 는 배포 D, collect 는 이미 E. source 기준은 cursor 의 SourceStart, target 기준은 싣지 않는다.
func TestObservationPlanKeepsCursorDeployment(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	d := e.step(t, true)
	cursorStart := d.Status.Transition.BlueGreen.SourceStart
	s := e.snapshot()
	s.Collect.BlueGreen = &BlueGreenCollect{DeploymentIdentifier: "bgd-2",
		Target: TargetLaneCollect{WriterEndpoint: "other-green", Port: 5432, Start: &StartGeneration{Number: 99}}}
	p := observationPlan(s, refine(s), d.Status.Transition, s.Collect.BlueGreen)
	if p.Source.DeploymentIdentifier != "bgd-1" || p.Source.StartGeneration == nil ||
		p.Source.StartGeneration.Number != cursorStart.Number || p.Source.StartGeneration.Source != observation.GenerationCached {
		t.Fatalf("source baseline must come from the cursor: %+v", p.Source)
	}
	if p.Target == nil || p.Target.Writer.Host != "orders-green.cluster-x" || p.Target.StartGeneration != nil {
		t.Fatalf("target must use the cursor coordinates without E's baseline: %+v", p.Target)
	}
}

// twoWayToSwitchDone 은 두방 전환을 Switch/Done 까지 진행한다.
func twoWayToSwitchDone(t *testing.T, e *bgEnv) {
	t.Helper()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	e.step(t, true)
	if d := e.step(t, true); phaseOf(d) != "Switch/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
}

// 전환 중에 spec 에 더한 reader 그룹은 전환에 끼우지 않는다. 기존 그룹만으로 끝까지 간다(5.11b:749·917).
func TestBlueGreenGroupAddedMidSwitchIsLeftOut(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	added := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	e.w.groups = append(e.w.groups, ReaderGroupOptions{Name: "analytics"})
	e.greenWritable = true
	for i, want := range []string{"Resume/Started", "Resume/Done"} {
		d := e.step(t, true)
		if phaseOf(d) != want {
			t.Fatalf("step %d: %s, want %s", i, phaseOf(d), want)
		}
		if _, ok := d.Publish[added]; ok {
			t.Fatalf("a group added mid-switch must not be published: %+v", d.Publish[added])
		}
	}
	e.handedOver = true
	if d := e.step(t, true); phaseOf(d) != "Settle/Started" {
		t.Fatalf("settle: %s", phaseOf(d))
	} else if _, ok := d.Publish[added]; ok {
		t.Fatalf("a group added mid-switch must not get a canonical publication: %+v", d.Publish[added])
	}
	e.status = observation.SwitchCompleted
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Done" || d.Status.Transition.Exit != ExitNormal {
		t.Fatalf("must finish normally without the new group: %s exit=%q", phaseOf(d), d.Status.Transition.Exit)
	}
}

// Kubernetes 사실을 모르는 tick 에는 단계를 움직이지 않고 Receipt 도 새로 만들지 않는다.
func TestBlueGreenHoldsWithoutKubernetes(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	// snapshot 은 e.w.transition 포인터를 그대로 싣는다. Decide 가 그 값을 고쳐도 드러나도록 깊은 사본과 견준다.
	before := copyCursor(e.w.transition)
	s := e.snapshot()
	s.Kubernetes = nil
	d := Decide(s)
	if c := d.Status.Transition; !reflect.DeepEqual(c, before) {
		t.Fatalf("cursor changed without kubernetes facts:\n got %+v payload=%+v\nwant %+v payload=%+v",
			c, c.BlueGreen, before, before.BlueGreen)
	}
	if !reflect.DeepEqual(e.w.transition, before) {
		t.Fatalf("Decide changed the snapshot cursor: %+v payload=%+v", e.w.transition, e.w.transition.BlueGreen)
	}
}

// RESUME 의무는 RESUME 세대가 실제 key 에 닿은 뒤에만 지운다. 닿기 전에 실패가 오면 RESUME 을 먼저 낸다(5.11b:840).
func TestBlueGreenResumeObligationWaitsForDurableResume(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	d := Decide(e.snapshot()) // Resume/Started. 이 게시는 key 에 닿지 않았다(효과 실패)
	if phaseOf(d) != "Resume/Started" || !d.Status.Transition.BlueGreen.ResumeObligation {
		t.Fatalf("resume tick: %s obligation=%v", phaseOf(d), d.Status.Transition.BlueGreen.ResumeObligation)
	}
	e.w.transition, e.collect = d.Status.Transition, d.Status.Collect
	e.w.now = e.w.now.Add(100 * time.Millisecond)
	e.status = observation.SwitchFailed
	d = e.step(t, false)
	if w := d.Publish[writerGroup]; w.Mode != ModeResume || w.Hosts[0] != greenIP(0) {
		t.Fatalf("failure before a durable RESUME must publish RESUME first, got %+v", w)
	}
}

// target IP 를 게시한 reader 그룹의 traffic 은 target lane 의 IP probe 로 판정한다.
func TestBlueGreenTrafficOnTargetIPs(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	ev := refine(e.snapshot())
	if !ev.Traffic[defaultReaderGroup] {
		t.Fatalf("reader group on reachable target IPs must take traffic: hosts=%v", ev.Published[defaultReaderGroup].Hosts)
	}
}

// source current 가 없어 port 를 모르는 tick 에는 writer 를 다시 쓰지 않는다(port 0 게시는 codec 이 거부한다).
func TestStableWriterSkipsUnknownPort(t *testing.T) {
	s := stableWorld().snapshot()
	src := s.Discovery[observation.LaneSource]
	src.Current = nil
	s.Discovery[observation.LaneSource] = src
	d := Decide(s)
	if p, ok := d.Publish[writerGroup]; ok {
		t.Fatalf("writer must not be republished without a port: %+v", p)
	}
}

// RESUME 뒤 green writer IP 가 바뀌면 writer 의 target IP 를 갱신한다(5.11b:913).
func TestBlueGreenWriterIPRefreshAfterResume(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	e.step(t, true) // Resume/Started
	if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.movedWriterIP = "10.0.9.9"
	d := e.step(t, true)
	if w := d.Publish[writerGroup]; w.Hosts[0] != "10.0.9.9" || w.Mode == ModeResume || w.Mode.Pauses() {
		t.Fatalf("writer must follow the moved green IP without pausing: %+v", w)
	}
	// 두 번째 변화도 따라간다. 첫 갱신 뒤 최신 Receipt 는 갱신 세대이므로 RESUME 가드에 다시 걸리지 않는다.
	e.step(t, true)
	e.movedWriterIP = "10.0.9.10"
	d = e.step(t, true)
	if w := d.Publish[writerGroup]; w.Hosts[0] != "10.0.9.10" {
		t.Fatalf("writer must follow a second green IP move: %+v", w)
	}
}

// writer 쓰기 개방과 green writer IP 변화가 같은 tick 에 보이면, RESUME 이 경계를 넘을 때까지 host 를 바꾸지 않고
// 그 뒤 더 큰 번호로 새 IP 를 게시한다. resume 세대는 Agent 가 파일을 쓰지 않으므로 거기 실린 host 는 적용되지 않는다.
func TestBlueGreenWriterIPMoveWithResumeSameTick(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	e.movedWriterIP = "10.0.9.9"
	d := e.step(t, true) // Resume/Started
	w := d.Publish[writerGroup]
	if w.Mode != ModeResume {
		t.Fatalf("setup: writer must publish RESUME: %+v", w)
	}
	if w.Hosts[0] == "10.0.9.9" {
		t.Fatalf("RESUME must not carry the moved host: %+v", w)
	}
	resumeGen := w.Generation
	var moved Publication
	for i := 0; i < 4; i++ {
		d = e.step(t, true)
		if p := d.Publish[writerGroup]; len(p.Hosts) > 0 && p.Hosts[0] == "10.0.9.9" {
			moved = p
			break
		}
	}
	if moved.Generation <= resumeGen || moved.Mode == ModeResume {
		t.Fatalf("after RESUME the writer must move with a larger generation: resume=%d moved=%+v", resumeGen, moved)
	}
}

// 표준 이름을 게시한 뒤(Settle)에는 실패 신호로 blue 로 되돌리지 않는다(1차 설계 "Settle/* — 실패를 이 경로로 처리하지
// 않음", D-131). 되돌리면 이미 green 을 가리키는 이름이나 인계 증거 없이 고른 reader 를 게시한다. 완료 확인을 기다려 끝낸다.
func TestBlueGreenSettleIgnoresFailure(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	e.step(t, true)
	e.step(t, true)
	e.handedOver = true
	var d Decision
	for i := 0; i < 4; i++ {
		d = e.step(t, true)
		if phaseOf(d) == "Settle/Started" {
			break
		}
	}
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	settled := d.Status.Transition.BlueGreen.Published
	e.status = observation.SwitchFailed
	for i := 0; i < 4; i++ {
		d = e.step(t, true)
		c := d.Status.Transition
		if c.Exit == ExitFailed || phaseOf(d) != "Settle/Started" {
			t.Fatalf("a failure signal after the canonical names must not roll back: %s exit=%q", phaseOf(d), c.Exit)
		}
		for g, r := range c.BlueGreen.Published {
			if !reflect.DeepEqual(r.Hosts, settled[g].Hosts) {
				t.Fatalf("group %s republished %v, want the canonical %v", g, r.Hosts, settled[g].Hosts)
			}
		}
		if d.RefreshRDS.IsZero() {
			t.Fatal("settle must keep pulling RDS for the completion")
		}
	}
	e.status = observation.SwitchCompleted
	d = e.step(t, true)
	if c := d.Status.Transition; phaseOf(d) != "Settle/Done" || c.Exit != ExitNormal || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("settle ends on completion: %s exit=%q last=%q", phaseOf(d), c.Exit, d.Status.Collect.LastDeployment)
	}
}

// 함수 없이(Suspect) 연 전환도 Settle 에 들어간 뒤에는 RDS 의 SWITCHOVER_FAILED 로 되돌리지 않는다(D-131).
func TestBlueGreenSuspectSettleIgnoresRDSFailure(t *testing.T) {
	e := newBG()
	suspectToSwitch(t, e)
	e.step(t, true) // Switch/Done
	e.greenWritable = true
	e.step(t, true) // Resume/Started
	if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.handedOver = true
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.w.now = d.Status.Transition.Since.Add(100 * time.Millisecond)
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverFailed, e.w.now)
	for i := 0; i < 3; i++ {
		if d = e.step(t, true); d.Status.Transition.Exit == ExitFailed || phaseOf(d) != "Settle/Started" {
			t.Fatalf("an RDS failure after the canonical names must not roll back: %s exit=%q", phaseOf(d), d.Status.Transition.Exit)
		}
	}
}

// 준비 모드의 TLS 변경 세대는 현행 reloadKill 을 물려받지 않는다. TLS 변경은 server 를 다시 맺게 하므로
// reloadKill 이면 Agent 가 client 를 끊는다.
func TestBlueGreenPrepareTLSDoesNotInheritKill(t *testing.T) {
	e := newBG()
	e.w.published[writerGroup].Mode = ModeReloadKill
	d := e.step(t, true)
	if w := d.Publish[writerGroup]; w.ServerTLSMode != TLSRequire || w.Mode != ModeReload {
		t.Fatalf("prepare TLS publication: %+v", w)
	}
	// 같은 내용의 다음 tick 은 새 세대가 아니므로 현행 mode 를 그대로 둔다.
	d = e.step(t, true)
	if w := d.Publish[writerGroup]; w.Mode != ModeReload {
		t.Fatalf("steady prepare tick: %+v", w)
	}
}

// Confirm 중 RDS 가 배포 부재를 성공적으로 답하면 Exit=Failed 로 끝나되 target 게시 회수 경로로 가지 않는다(5.11b:906).
func TestBlueGreenConfirmDeploymentAbsent(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	if d := e.step(t, true); phaseOf(d) != "Confirm/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.deployment = false
	var d Decision
	for i := 0; i < 3 && (d.Status.Transition == nil || d.Status.Transition.EndedAt.IsZero()); i++ {
		d = e.step(t, true)
		for g, p := range d.Publish {
			if len(p.Hosts) > 0 && (p.Hosts[0] == greenIP(0) || p.Hosts[0] == greenIP(1)) {
				t.Fatalf("absence before a target publication must not publish target IPs: %s %+v", g, p)
			}
		}
	}
	c := d.Status.Transition
	if c.Exit != ExitFailed || c.EndedAt.IsZero() || d.Status.Collect.LastDeployment != "" {
		t.Fatalf("confirm absence: exit=%q ended=%v last=%q", c.Exit, !c.EndedAt.IsZero(), d.Status.Collect.LastDeployment)
	}
}

// Switch/Done 뒤 만료되고 인계 증거가 없으면 Exit=Timeout 만 남기고 끝내지 않으며, target IP 갱신은 계속된다(5.11b:908).
func TestBlueGreenTimeoutAfterSwitchKeepsRefreshing(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.w.now = e.w.now.Add(3 * time.Minute)
	e.step(t, true)
	e.movedWriterIP = "10.0.9.9"
	var d Decision
	for i := 0; i < 4; i++ {
		d = e.step(t, true)
	}
	c := d.Status.Transition
	if c.Exit != ExitTimeout || !c.EndedAt.IsZero() {
		t.Fatalf("expired switch without handover: exit=%q ended=%v", c.Exit, !c.EndedAt.IsZero())
	}
	if r, _ := latestReceipt(c.BlueGreen, writerGroup); r.Hosts[0] != "10.0.9.9" {
		t.Fatalf("target IP refresh must continue after expiry: %+v", r)
	}
}

// Suspect 는 하한 뒤에 시작한 같은 배포의 RDS 회차만 확정 근거로 쓴다(5.11b:914, 487).
func TestBlueGreenSuspectNeedsFreshSameDeploymentRound(t *testing.T) {
	e := newBG()
	e.status, e.unsupported = "", true
	e.step(t, true)
	e.blueLocked = true
	d := e.step(t, true)
	if phaseOf(d) != "Suspect/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	since := d.Status.Transition.Since
	inProgress := func(id string, started time.Time) *observation.RDSRound {
		return &observation.RDSRound{StartedAt: started, ObservedAt: started, BlueGreen: observation.BlueGreen{
			Checked: true, Exists: true, DeploymentIdentifier: id, Status: observation.DeploymentSwitchoverInProgress,
			TargetWriterEndpoint: "orders-green.cluster-x", TargetPort: 5432,
			TargetInstances: []observation.Instance{{Identifier: e.green[0]}, {Identifier: e.green[1]}}}}
	}
	e.rdsRound = inProgress("bgd-1", since.Add(-time.Second)) // 하한보다 앞선 회차
	if d = e.step(t, true); phaseOf(d) != "Suspect/Started" || d.RefreshRDS.IsZero() {
		t.Fatalf("an older round must not confirm: %s refresh=%v", phaseOf(d), d.RefreshRDS)
	}
	e.w.now = since.Add(100 * time.Millisecond)   // 하한(초로 올림한 Since) 뒤의 tick
	e.rdsRound = inProgress("bgd-other", e.w.now) // 다른 배포
	if d = e.step(t, true); phaseOf(d) != "Suspect/Started" {
		t.Fatalf("another deployment must not confirm: %s", phaseOf(d))
	}
	e.rdsRound = inProgress("bgd-1", e.w.now)
	if d = e.step(t, true); phaseOf(d) != "Switch/Started" {
		t.Fatalf("a fresh round of the same deployment confirms: %s", phaseOf(d))
	}
}

// payload 없는 Blue/Green cursor 는 Manager 가 만들 수 없는 모양이다. 실패로 닫고 이유를 남긴다(panic 하지 않는다).
func TestBlueGreenCursorWithoutPayload(t *testing.T) {
	e := newBG()
	e.step(t, true)
	now := e.w.now
	e.w.transition = &Cursor{Transition: TransitionBlueGreen, Phase: PhaseConfirm, Step: StepStarted, Since: now, OpenedAt: now}
	d := Decide(e.snapshot())
	if c := d.Status.Transition; c == nil || c.Phase != PhaseConfirm || c.Exit != ExitFailed || c.Active() {
		t.Fatalf("cursor without payload must be closed as failed: %+v", c)
	}
	if !hasReason(d, "transition closed as failed: blue/green cursor has no blue/green payload") {
		t.Fatalf("reasons = %v", d.Gate.Reasons)
	}
}

func hasReason(d Decision, want string) bool {
	for _, r := range d.Gate.Reasons {
		if strings.Contains(r, want) {
			return true
		}
	}
	return false
}

// 같은 IP 를 가진 target member 가 둘이면 그 IP 의 도달 판정은 map 순서를 타지 않는다 — 하나라도 닿으면 닿은 것이다.
func TestHostReachableSharedTargetIP(t *testing.T) {
	ev := Evidence{TargetHealth: map[string]MemberHealth{
		"orders-2-green": {IP: CoordinateHealth{Address: "10.0.1.2", Known: true}},
		"orders-3-green": {IP: CoordinateHealth{Address: "10.0.1.2", Known: true, Reachable: true}},
	}}
	for i := 0; i < 200; i++ {
		if !hostReachable(ev, "10.0.1.2") {
			t.Fatalf("iteration %d: a reachable member behind the shared IP was ignored", i)
		}
	}
}

// target member 둘이 같은 IP 로 resolve 되면 그 IP 는 한 번만 게시한다.
func TestBlueGreenSharedTargetIPPublishedOnce(t *testing.T) {
	e := newBG()
	e.green = append(e.green, "orders-3-green")
	e.sharedReaderIP = true
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	d := e.step(t, true)
	if r := d.Publish[defaultReaderGroup]; phaseOf(d) != "Switch/Started" || !reflect.DeepEqual(r.Hosts, []string{greenIP(1)}) {
		t.Fatalf("switch reader: %s %+v", phaseOf(d), r)
	}
}

// suspectToSwitch 는 metadata 함수 없이(Suspect) 연 두방 전환을 Switch/Started(target IP 게시)까지 진행한다.
func suspectToSwitch(t *testing.T, e *bgEnv) *Cursor {
	t.Helper()
	e.status, e.unsupported = "", true
	e.step(t, true)
	e.blueLocked = true
	d := e.step(t, true)
	if phaseOf(d) != "Suspect/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.w.now = d.Status.Transition.Since.Add(100 * time.Millisecond)
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverInProgress, e.w.now)
	if d = e.step(t, true); phaseOf(d) != "Switch/Started" || len(d.Status.Transition.BlueGreen.TargetIPPublished) == 0 {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	return d.Status.Transition
}

func bgRound(e *bgEnv, status observation.DeploymentStatus, started time.Time) *observation.RDSRound {
	return &observation.RDSRound{StartedAt: started, ObservedAt: started, BlueGreen: observation.BlueGreen{
		Checked: true, Exists: true, DeploymentIdentifier: "bgd-1", Status: status,
		TargetWriterEndpoint: "orders-green.cluster-x", TargetPort: 5432, TargetInstances: targetInstances(e.green)}}
}

// 함수 없이 연 전환도 target IP 게시 뒤 Switch/Started 다음에 시작한 같은 배포의 RDS 회차가 SWITCHOVER_FAILED 면
// RESUME 부터 내고 되돌린다(7.1). 그보다 앞선 회차의 값은 근거가 아니다.
func TestBlueGreenSuspectSwitchoverFailedRollsBack(t *testing.T) {
	e := newBG()
	c := suspectToSwitch(t, e)
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverFailed, c.Since.Add(-time.Second))
	d := e.step(t, true)
	if c := d.Status.Transition; c.Exit != "" || d.RefreshRDS.IsZero() {
		t.Fatalf("an older round must not fail the switch: exit=%q refresh=%v", c.Exit, d.RefreshRDS)
	}
	e.w.now = c.Since.Add(100 * time.Millisecond)
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverFailed, e.w.now)
	d = e.step(t, false)
	if c := d.Status.Transition; c.Exit != ExitFailed || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("failed switchover: exit=%q writer=%+v", c.Exit, d.Publish[writerGroup])
	}
}

// 함수 없이 연 전환에서 게시 뒤 blue writer 가 다시 쓰기 가능하고 green writer 는 닫힌 상태가 writerChangeTimeout
// 동안 이어지면 AWS 가 되돌린 것으로 보고 되돌린다(7.1). 그보다 짧으면 기다린다.
func TestBlueGreenSuspectBlueReopenedRollsBack(t *testing.T) {
	e := newBG()
	suspectToSwitch(t, e)
	e.blueLocked = false
	e.steady = writerChangeTimeout - 10*time.Second
	d := e.step(t, true)
	if c := d.Status.Transition; c.Exit != "" {
		t.Fatalf("a short reopening must not fail the switch: exit=%q", c.Exit)
	}
	e.steady = writerChangeTimeout + time.Second
	d = e.step(t, false)
	if c := d.Status.Transition; c.Exit != ExitFailed || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("blue reopened: exit=%q writer=%+v", c.Exit, d.Publish[writerGroup])
	}
}

// green probe 가 기대한 신원으로 닿지 못하게 되면(이름 교체 뒤를 흉내 낸 fixture), 그 전에 본 읽기 전용은 잠김의
// 근거가 아니다. blue 이름이 쓰기 가능하게 오래 이어져도 되돌리지 않는다(7.1).
func TestBlueGreenSuspectRenamedGreenDoesNotRollBack(t *testing.T) {
	e := newBG()
	suspectToSwitch(t, e)
	e.blueLocked, e.greenGone = false, true
	e.steady = writerChangeTimeout + 15*time.Second
	if d := e.step(t, true); d.Status.Transition.Exit != "" {
		t.Fatalf("a renamed green writer must not fail the switch: exit=%q", d.Status.Transition.Exit)
	}
}

// RESUME 의무가 있는 전환 중 gate 가 닫혀도(다른 그룹의 깨진 key) writer 의 RESUME 세대는 낸다. 단계는 움직이지 않고,
// 그 세대가 key 에 닿은 tick 에 의무를 지운다. Kubernetes 를 모르는 tick 에는 내지 않는다. spec 이 거부된 tick 에는
// 현행 key 를 이어 쓰라는 표시(ReuseCurrent)를 붙여 낸다 — 거부된 설정이 함께 나가지 않는다(§5.11 5단계).
func TestBlueGreenResumeUnderClosedGate(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	analytics := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	closed := func() Snapshot {
		s := e.snapshot()
		s.Options.ReaderGroups = append(s.Options.ReaderGroups, ReaderGroupOptions{Name: "analytics"})
		s.Kubernetes.Groups[analytics] = GroupFacts{ConfigMap: &ConfigMapFacts{Current: &PublishedFacts{Broken: true}}}
		return s
	}
	d := Decide(closed())
	w, ok := d.Publish[writerGroup]
	if d.Gate.State != GateClosed || !ok || w.Mode != ModeResume || w.ReuseCurrent || len(d.Publish) != 1 || phaseOf(d) != "Switch/Done" {
		t.Fatalf("gate=%s phase=%s publish=%v", d.Gate.State, phaseOf(d), d.Publish)
	}
	if !d.Status.Transition.BlueGreen.ResumeObligation {
		t.Fatal("the obligation must stay until the RESUME generation is durable")
	}
	e.w.commit(d, false, 100*time.Millisecond)
	d = Decide(closed())
	if b := d.Status.Transition.BlueGreen; b.ResumeObligation || d.Publish[writerGroup].Generation != w.Generation {
		t.Fatalf("durable RESUME: obligation=%v writer=%+v", b.ResumeObligation, d.Publish[writerGroup])
	}

	e2 := newBG()
	twoWayToSwitchDone(t, e2)
	s := e2.snapshot()
	s.Kubernetes = nil
	if d := Decide(s); d.Gate.State != GateClosed || len(d.Publish) != 0 {
		t.Fatalf("kubernetes unknown: gate=%s publish=%v", d.Gate.State, d.Publish)
	}

	e3 := newBG()
	twoWayToSwitchDone(t, e3)
	s = e3.snapshot()
	s.CR.SpecRejected = []string{"spec.pgbouncer.config: invalid"}
	d = Decide(s)
	if w, ok := d.Publish[writerGroup]; d.Gate.State != GateClosed || !ok || w.Mode != ModeResume || !w.ReuseCurrent || len(d.Publish) != 1 {
		t.Fatalf("spec rejected: gate=%s publish=%+v", d.Gate.State, d.Publish)
	}
}

// 두방에서 writer Ack 가 오지 않아 Switch/Started 에 머물러도 PAUSE 게시부터 switchResumeTimeout 이 지나면 RESUME 을
// 낸다. PAUSE 를 붙드는 상한이 switchResumeTimeout 이다(6).
func TestBlueGreenResumeWhileSwitchAckStalls(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	d := e.step(t, false)
	started := d.Status.Transition.Since
	e.w.now = started.Add(29 * time.Second)
	if d = e.step(t, false); phaseOf(d) != "Switch/Started" {
		t.Fatalf("before switchResumeTimeout: %s", phaseOf(d))
	}
	e.w.now = started.Add(30 * time.Second)
	if d = e.step(t, false); phaseOf(d) != "Resume/Started" || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("stalled acks must not hold PAUSE past switchResumeTimeout: %s %+v", phaseOf(d), d.Publish[writerGroup])
	}
}

// switchResumeTimeout 은 Ack 수렴(Switch/Done)이 아니라 PAUSE 를 게시한 Switch/Started 부터 잰다(6).
func TestBlueGreenSwitchResumeTimeoutFromPause(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	d := e.step(t, false)
	started := d.Status.Transition.Since
	e.w.now = started.Add(20 * time.Second) // PAUSE 의 Ack 가 늦게 왔다
	e.w.acked[writerGroup] = e.w.published[writerGroup].Generation
	e.w.acked[defaultReaderGroup] = e.w.published[defaultReaderGroup].Generation
	if d = e.step(t, true); phaseOf(d) != "Switch/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.w.now = started.Add(30 * time.Second)
	if d = e.step(t, true); phaseOf(d) != "Resume/Started" || d.Publish[writerGroup].Mode != ModeResume {
		t.Fatalf("resume must come switchResumeTimeout after PAUSE: %s %+v", phaseOf(d), d.Publish[writerGroup])
	}
}

// twoWayToResumeDone 은 두방 전환을 Resume/Done 까지 진행한다.
func twoWayToResumeDone(t *testing.T, e *bgEnv) {
	t.Helper()
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	e.step(t, true)
	if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
}

// source 이름 둘이 같은 target IP 를 가리키면 짝을 지을 수 없다. 인계하지 않고 머문다(5.11b:910).
func TestBlueGreenDuplicateTargetIPBlocksHandover(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver, e.dupTargetIP = true, true
	for i := 0; i < 3; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" || d.Status.Transition.Exit != "" {
			t.Fatalf("ambiguous handover must hold: %s exit=%q", phaseOf(d), d.Status.Transition.Exit)
		}
	}
}

// source 이름 좌표를 아직 모르면 Settle 로 가지 않고 실패로 세지도 않는다(5.11b:911).
func TestBlueGreenUnknownNameCoordinateWaits(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver, e.nameUnknown = true, true
	for i := 0; i < 3; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" || d.Status.Transition.Exit != "" {
			t.Fatalf("unknown name coordinate must wait: %s exit=%q", phaseOf(d), d.Status.Transition.Exit)
		}
	}
	e.nameUnknown = false
	if d := e.step(t, true); phaseOf(d) != "Settle/Started" {
		t.Fatalf("known coordinate hands over: %s", phaseOf(d))
	}
}

// 전환 직후 source cluster endpoint 가 이름 교체 전의 green 을 가리키면 source current 의 member 가 green 임시
// 이름이다. 그 이름은 곧 사라지므로 표준 이름으로 인계하지 않고 target IP 게시에 머문다. 원래 이름이 green 을
// 가리키게 되면 그때 인계한다(D-126).
func TestBlueGreenTemporaryNamesDoNotHandOver(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames = true
	for i := 0; i < 3; i++ {
		d := e.step(t, true)
		if phaseOf(d) != "Resume/Done" || d.Status.Transition.Exit != "" {
			t.Fatalf("temporary green names must not hand over: %s exit=%q publish=%+v", phaseOf(d), d.Status.Transition.Exit, d.Publish)
		}
	}
	// 원래 이름이 member 로 돌아왔지만 DNS 는 아직 blue IP 다(라이브에서 +38초). ④ 가 IP 짝을 찾지 못해 머문다.
	e.tempNames = false
	for i := 0; i < 2; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
			t.Fatalf("original names still resolving to blue must not hand over: %s", phaseOf(d))
		}
	}
	e.handedOver = true
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("original names hand over: %s", phaseOf(d))
	}
	if p := d.Publish[writerGroup]; len(p.Hosts) != 1 || p.Hosts[0] != host(e.w.writer) {
		t.Fatalf("writer must get its original name: %+v", p)
	}
}

// 이름 교체 직후 target writer 의 이름이 아직 옛 blue IP 로 풀려도, 그 IP 가 blue 신원으로 답하면 target IP 갱신이
// 그 IP 를 게시하지 않는다. 게시하면 writer 가 AWS 가 떼어 낸 blue 로 간다(라이브 2026-12-14, D-127).
func TestBlueGreenRefreshRejectsUnverifiedTargetIP(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	before := e.w.transition.BlueGreen.TargetIPPublished[writerGroup]
	e.renamed, e.staleDNS = map[int]bool{0: true, 1: true}, map[int]bool{0: true}
	for i := 0; i < 3; i++ {
		d := e.step(t, true)
		for g, p := range d.Publish {
			for _, h := range p.Hosts {
				if h == blueIP(0) {
					t.Fatalf("group %s must not be pointed at the old blue writer IP: %+v (%s)", g, p, phaseOf(d))
				}
			}
		}
	}
	if got := e.w.transition.BlueGreen.TargetIPPublished[writerGroup]; len(got.Hosts) != 1 || got.Hosts[0] != before.Hosts[0] {
		t.Fatalf("writer target IP must stay %v: %+v", before.Hosts, got)
	}
}

// 1차 점프도 green writer IP 가 그 신원으로 답한 뒤에만 나간다. 결과가 없는 동안은 PAUSE 를 걸지 않고 입구에 머물며
// 실패로 세지 않는다. 결과가 생기면 그 tick 에 뛴다(D-127).
func TestBlueGreenFirstJumpWaitsForVerifiedWriterIP(t *testing.T) {
	e := newBG()
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked, e.ipUnknown = observation.SwitchInProgress, true, map[int]bool{0: true}
	for i := 0; i < 2; i++ {
		d := e.step(t, true)
		if c := d.Status.Transition; c == nil || c.Phase == PhaseSwitch || c.Exit != "" {
			t.Fatalf("no jump without a verified writer IP: %s exit=%v", phaseOf(d), c)
		}
		for g, p := range d.Publish {
			if p.Mode.Pauses() {
				t.Fatalf("group %s must not be paused before the jump: %+v", g, p)
			}
		}
	}
	e.ipUnknown = nil
	d := e.step(t, true)
	if phaseOf(d) != "Switch/Started" || !d.Publish[writerGroup].Mode.Pauses() || d.Publish[writerGroup].Hosts[0] != greenIP(0) {
		t.Fatalf("verified writer IP jumps: %s %+v", phaseOf(d), d.Publish[writerGroup])
	}
}

// newBGGroups 는 기본 reader 그룹에 추가 reader 그룹을 더한 전환 세상이다.
func newBGGroups(names ...string) *bgEnv {
	e := newBG()
	for _, n := range names {
		g := PgBouncerGroup{Role: RoleReader, Name: n}
		e.w.groups = append(e.w.groups, ReaderGroupOptions{Name: n})
		e.w.published[g] = &PublishedFacts{Generation: 1, Hosts: []string{host("orders-2"), host("orders-3")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"}
		e.w.acked[g] = 1
	}
	return e
}

// reader 그룹이 셋이어도 그룹마다 target IP 와 표준 이름을 게시하고 끝까지 간다(5.11b:916).
func TestBlueGreenThreeReaderGroups(t *testing.T) {
	e := newBGGroups("analytics", "batch")
	groups := []PgBouncerGroup{defaultReaderGroup, {Role: RoleReader, Name: "analytics"}, {Role: RoleReader, Name: "batch"}, writerGroup}
	twoWayToSwitchDone(t, e)
	for _, g := range groups {
		if r, ok := e.w.transition.BlueGreen.TargetIPPublished[g]; !ok || len(r.Hosts) == 0 {
			t.Fatalf("group %s must get a target IP receipt: %+v", g, e.w.transition.BlueGreen.TargetIPPublished)
		}
	}
	e.greenWritable = true
	e.step(t, true)
	e.step(t, true)
	e.handedOver = true
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("settle: %s", phaseOf(d))
	}
	for _, g := range groups {
		p, ok := d.Publish[g]
		if !ok || p.ServerTLSMode != "" || p.Hosts[0] == greenIP(0) || p.Hosts[0] == greenIP(1) {
			t.Fatalf("group %s must get its canonical names: %+v", g, p)
		}
	}
	e.status = observation.SwitchCompleted
	if d = e.step(t, true); phaseOf(d) != "Settle/Done" || d.Status.Transition.Exit != ExitNormal {
		t.Fatalf("three groups finish: %s exit=%q", phaseOf(d), d.Status.Transition.Exit)
	}
}

// 그룹 하나의 Ack 가 늦으면 지금 단계 표대로 전환 전체가 그 단계에 머문다(5.11b:585-586). 만료가 상한이다.
func TestBlueGreenSlowGroupHoldsTheStep(t *testing.T) {
	e := newBGGroups("analytics")
	slow := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	twoWayToSwitchDone(t, e)
	e.greenWritable = true
	d := e.step(t, true) // Resume/Started
	e.w.acked[slow] = 0
	for g, p := range d.Publish {
		if g != slow {
			e.w.acked[g] = p.Generation
		}
	}
	e.w.transition, e.collect = d.Status.Transition, d.Status.Collect
	d = Decide(e.snapshot())
	if phaseOf(d) != "Resume/Started" {
		t.Fatalf("a slow group holds the step: %s", phaseOf(d))
	}
}

// reader 그룹 하나만 인계 증거가 실패하면 나머지는 자기 reader 이름으로 간다. 추가 그룹인 그 그룹은 writer 이름을 받지
// 않고 게시해 둔 target IP 에 남는다(D-108).
func TestBlueGreenOneGroupHandoverFails(t *testing.T) {
	e := newBG()
	e.w.readers = append(e.w.readers, "orders-4")
	e.green = []string{"orders-1-green", "orders-2-green", "orders-3-green"}
	analytics := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	e.w.groups = append(e.w.groups, ReaderGroupOptions{Name: "analytics", Include: []string{"orders-3-green"}})
	e.w.published[analytics] = &PublishedFacts{Generation: 1, Hosts: []string{host("orders-3")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"}
	e.w.acked[analytics] = 1
	twoWayToResumeDone(t, e)
	if _, ok := e.w.transition.BlueGreen.TargetIPPublished[analytics]; !ok {
		t.Fatalf("setup: analytics must have a target IP receipt: %+v", e.w.transition.BlueGreen.TargetIPPublished)
	}
	e.handedOver, e.badName = true, map[int]bool{2: true}
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("settle: %s", phaseOf(d))
	}
	if a := d.Publish[analytics]; len(a.Hosts) != 1 || a.Hosts[0] != greenIP(2) {
		t.Fatalf("the failing additional group must stay on its target IP: %+v", a)
	}
	if r := d.Publish[defaultReaderGroup]; len(r.Hosts) != 1 || r.Hosts[0] != host("orders-2") {
		t.Fatalf("the other group keeps its handed-over reader names: %+v", r)
	}
	// 전환이 끝나면 그 그룹도 target IP 를 떠난다. 맞는 reader 가 없으면 빈 목록으로 닫힌다.
	e.status = observation.SwitchCompleted
	leavesTargetIP(t, e, analytics)
}

// leavesTargetIP 는 전환이 끝날 때까지 돌린 뒤 g 의 목록에 target IP 와 writer 가 남지 않았는지 본다.
// 도는 동안 g 에 writer 를 게시한 적이 없어야 한다.
func leavesTargetIP(t *testing.T, e *bgEnv, g PgBouncerGroup) {
	t.Helper()
	writer := host(e.w.writer)
	ended := 0
	for i := 0; i < 20 && ended < 3; i++ {
		d := e.step(t, true)
		if p, ok := d.Publish[g]; ok && slices.Contains(p.Hosts, writer) {
			t.Fatalf("tick %d: %s got the writer: %+v", i, g, p)
		}
		if c := d.Status.Transition; c == nil || !c.Active() {
			ended++
		}
	}
	if ended == 0 {
		t.Fatal("the switchover did not end")
	}
	for _, h := range e.w.published[g].Hosts {
		if isIPHost(h) || h == writer {
			t.Fatalf("%s still lists %s after the switchover: %+v", g, h, e.w.published[g])
		}
	}
}

// 되돌림도 같다. blue 표준 이름에 맞는 reader 가 없는 추가 그룹은 writer 이름을 받지 않고, 전환이 끝나면 target IP 를 떠난다.
func TestBlueGreenRollbackLeavesNoGroupOnTargetIP(t *testing.T) {
	e := newBG()
	e.w.readers = append(e.w.readers, "orders-4")
	e.green = []string{"orders-1-green", "orders-2-green", "orders-3-green"}
	analytics := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	e.w.groups = append(e.w.groups, ReaderGroupOptions{Name: "analytics", Include: []string{"orders-3-green"}})
	e.w.published[analytics] = &PublishedFacts{Generation: 1, Hosts: []string{host("orders-3")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"}
	e.w.acked[analytics] = 1
	twoWayToSwitchDone(t, e)
	if _, ok := e.w.transition.BlueGreen.TargetIPPublished[analytics]; !ok {
		t.Fatalf("setup: analytics must have a target IP receipt: %+v", e.w.transition.BlueGreen.TargetIPPublished)
	}
	// 되돌림 뒤 source 는 blue 표준 이름이다. green 임시 이름만 받던 analytics 에 맞는 reader 가 없다.
	e.status = observation.SwitchFailed
	leavesTargetIP(t, e, analytics)
	if hosts := e.w.published[analytics].Hosts; len(hosts) != 0 {
		t.Fatalf("analytics must be closed after the rollback: %v", hosts)
	}
}

// target IP 를 게시하기 전의 전환은 reader 목록을 바꾸지 않는다. 그동안 복구를 기다리던 reader 를 잊으면, 전환이 게시
// 없이 끝난 다음 tick 에 첫 성공 하나로 목록이 그 한 대로 줄어든다. IP 를 게시한 뒤로는 비운다.
func TestBlueGreenKeepsReaderRecoveryUntilTargetIPs(t *testing.T) {
	e := newBG()
	e.step(t, true)
	pending := map[PgBouncerGroup]map[string]bool{defaultReaderGroup: {host("orders-3"): true}}
	e.w.readerRecovery = pending
	e.status = observation.SwitchInitiated
	d := e.step(t, true)
	if c := d.Status.Transition; !c.Active() || len(c.BlueGreen.TargetIPPublished) != 0 {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	if !d.ReaderRecovery[defaultReaderGroup][host("orders-3")] {
		t.Fatalf("a switchover that published nothing dropped the pending reader: %v", d.ReaderRecovery)
	}
	e.status, e.blueLocked = observation.SwitchInProgress, true
	// target IP 를 게시하는 tick 에 바로 비운다.
	for i := 0; ; i++ {
		d = e.step(t, true)
		if len(d.Status.Transition.BlueGreen.TargetIPPublished) > 0 {
			if len(d.ReaderRecovery) != 0 {
				t.Fatalf("the tick that published the target IPs kept the pending reader: %s %v", phaseOf(d), d.ReaderRecovery)
			}
			break
		}
		if !d.ReaderRecovery[defaultReaderGroup][host("orders-3")] {
			t.Fatalf("tick %d: dropped the pending reader before the target IPs: %s", i, phaseOf(d))
		}
		if i == 5 {
			t.Fatalf("the target IPs were never published: %s", phaseOf(d))
		}
	}
}

// 전환 중 표준 이름 좌표는 인계가 보인 뒤에 새로 답하기 시작한다. 그 이름을 복구 대기로 남기면 전환이 끝난 다음 tick 에
// 방금 게시한 reader 가 목록 밖으로 읽혀 기본 그룹이 writer 로 뒤집힌다.
func TestBlueGreenLeavesNoReaderRecovery(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver = true
	s := e.snapshot()
	for k, p := range s.Probes {
		if k.Lane == observation.LaneSource && k.Coordinate.Kind == observation.CoordinateName && k.Member != e.w.writer {
			p.Level = observation.Level{Reachable: true, Count: 1, Since: s.Now}
			s.Probes[k] = p
		}
	}
	d := Decide(s)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	if len(d.ReaderRecovery) != 0 {
		t.Fatalf("names published by the handover wait for recovery: %v", d.ReaderRecovery)
	}
}

// 같은 host 에서 사용자 설정만 바뀐 새 세대는 현행 reloadKill 을 물려받지 않는다. 물려받으면 설정 변경 하나로
// Agent 가 client 연결을 끊는다(dropOldWriterConnections 로 failover 한 뒤의 writer key 가 그렇다).
func TestSettingsChangeDoesNotInheritKill(t *testing.T) {
	w := stableWorld()
	w.published[writerGroup].Mode = ModeReloadKill
	w.published[writerGroup].SettingsDigest = "old"
	d := Decide(w.snapshot())
	p := d.Publish[writerGroup]
	if p.Generation <= w.published[writerGroup].Generation || p.Mode != ModeReload {
		t.Fatalf("a settings change must publish a new reload generation: cur=%+v want=%+v", w.published[writerGroup], p)
	}
}

// 이름 교체로 target member id 가 원래 이름으로 바뀌면 probe 를 새로 만든다. 첫 결과 전이나 원래 이름 DNS 가 잠시 옛
// blue 를 주는 동안에도 이미 게시한 reader IP 는 목록에 남는다 — 목록이 줄고 늘 때마다 reloadKill 세대가 나가 진행 중인
// reader client 가 끊긴다(D-129). 그 IP 좌표가 다른 신원으로 답할 때만 뺀다.
func TestBlueGreenRenameKeepsPublishedReaderIPs(t *testing.T) {
	e := newBG()
	e.green = []string{"orders-1-green", "orders-2-green", "orders-3-green"}
	twoWayToResumeDone(t, e)
	b := e.w.transition.BlueGreen
	reader, writer := b.TargetIPPublished[defaultReaderGroup], b.TargetIPPublished[writerGroup]
	if !reflect.DeepEqual(reader.Hosts, []string{greenIP(1), greenIP(2)}) {
		t.Fatalf("setup: reader %+v", reader)
	}
	all := map[int]bool{0: true, 1: true, 2: true}
	for i, st := range []struct {
		name      string
		ipUnknown map[int]bool
		staleDNS  map[int]bool
	}{
		{"probe being created for the new member id", map[int]bool{1: true}, nil},
		{"original name still resolves to the old blue", nil, map[int]bool{1: true}},
		{"dns caught up", nil, nil},
	} {
		e.renamed, e.ipUnknown, e.staleDNS = all, st.ipUnknown, st.staleDNS
		d := e.step(t, true)
		got := d.Status.Transition.BlueGreen.TargetIPPublished
		if r := got[defaultReaderGroup]; r.Generation != reader.Generation || !reflect.DeepEqual(r.Hosts, reader.Hosts) {
			t.Fatalf("step %d (%s): reader receipt moved from %+v to %+v", i, st.name, reader, r)
		}
		if w := got[writerGroup]; !reflect.DeepEqual(w.Hosts, writer.Hosts) {
			t.Fatalf("step %d (%s): writer receipt moved to %+v", i, st.name, w)
		}
	}
	e.ipIdentity = map[int]string{2: "orders-9"}
	d := e.step(t, true)
	if r := d.Status.Transition.BlueGreen.TargetIPPublished[defaultReaderGroup]; !reflect.DeepEqual(r.Hosts, []string{greenIP(1)}) {
		t.Fatalf("a published IP answering as another member must leave: %+v", r)
	}
}

// 이름 교체 직후 target 이름 좌표는 DNS 지연 중 옛 blue 에 붙은 연결을 재사용해 오래 -old1 을 답할 수 있다 — member 는
// health gate 에서 실패로 확정된다. DNS 가 green 으로 돌아온 tick 에는 Coordinator 가 옛 IP monitor 를 멈춘 뒤에야 새 IP
// 좌표 slot 을 만들므로 그 IP 좌표가 아예 없을 수 있다. 이미 게시한 그 IP 는 그 IP 좌표의 음성 증거가 없으므로 남는다 —
// member 의 gate 로 빼면 축소·재확장 reloadKill 이 두 번 나간다. 그 IP 좌표가 연속 실패로 확정되면 뺀다(D-129).
func TestBlueGreenPublishedIPFollowsItsOwnCoordinate(t *testing.T) {
	e := newBG()
	e.green = []string{"orders-1-green", "orders-2-green", "orders-3-green"}
	twoWayToResumeDone(t, e)
	reader := e.w.transition.BlueGreen.TargetIPPublished[defaultReaderGroup]
	e.renamed = map[int]bool{0: true, 1: true, 2: true}
	e.nameStuck, e.ipUnknown = map[int]bool{1: true}, map[int]bool{1: true}
	d := e.step(t, true)
	if r := d.Status.Transition.BlueGreen.TargetIPPublished[defaultReaderGroup]; r.Generation != reader.Generation || !reflect.DeepEqual(r.Hosts, reader.Hosts) {
		t.Fatalf("a failing name coordinate is not evidence against the published IP: %+v -> %+v", reader, r)
	}
	e.nameStuck, e.ipUnknown, e.ipDown = nil, nil, map[int]bool{2: true}
	d = e.step(t, true)
	if r := d.Status.Transition.BlueGreen.TargetIPPublished[defaultReaderGroup]; !reflect.DeepEqual(r.Hosts, []string{greenIP(1)}) {
		t.Fatalf("a published IP whose own coordinate failed past the threshold must leave: %+v", r)
	}
}

// green 임시 cluster endpoint 가 사라져 target lane 이 신선하지 않아도, 이름 교체가 끝나 source current 가 원래 이름만
// 보이고 전환 완료 근거가 있으면 source current 로 인계한다. ⑤⑥ 은 그 member 신원으로 만든 source 좌표로 본다 — 원래
// 이름이 아직 옛 blue 로 풀리는 동안은 넘기지 않는다(D-128).
func TestBlueGreenHandoverWithoutTargetLane(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.targetDead = true, true
	for i := 0; i < 2; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" || d.Observation.SettleViaSource {
			t.Fatalf("temporary names must not hand over: %s viaSource=%v", phaseOf(d), d.Observation.SettleViaSource)
		}
	}
	e.renamed, e.staleDNS = map[int]bool{0: true, 1: true}, map[int]bool{0: true}
	for i := 0; i < 2; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" || !d.Observation.SettleViaSource {
			t.Fatalf("an original name still on the old blue must not hand over: %s viaSource=%v", phaseOf(d), d.Observation.SettleViaSource)
		}
	}
	e.staleDNS = nil
	// ⑤·⑥ 은 각각 필요하다. 하나만 다른 신원으로 답해도 넘기지 않는다.
	for _, st := range []struct {
		name         string
		nameID, ipID map[int]string
	}{
		{"name coordinate still on the old blue", map[int]string{0: "orders-1-old1"}, nil},
		{"IP coordinate answers another member", nil, map[int]string{0: "orders-1-old1"}},
	} {
		e.srcNameIdentity, e.srcIPIdentity = st.nameID, st.ipID
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
			t.Fatalf("%s: the source-only handover needs both the name and the IP coordinate: %s", st.name, phaseOf(d))
		}
	}
	e.srcNameIdentity, e.srcIPIdentity = nil, nil
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("source-only handover: %s", phaseOf(d))
	}
	if w, r := d.Publish[writerGroup], d.Publish[defaultReaderGroup]; !reflect.DeepEqual(w.Hosts, []string{host("orders-1")}) ||
		!reflect.DeepEqual(r.Hosts, []string{host("orders-2")}) || w.ServerTLSMode != "" {
		t.Fatalf("canonical names: writer %+v reader %+v", w, r)
	}
}

// 재시작 뒤에는 target slot 에 Current 가 없어 target 쪽 좌표가 아예 없다. 계획이 source current 로 좌표를 만들게 하고
// (SettleViaSource), 그 좌표가 member 신원으로 답하고 전환 완료 근거가 있을 때 인계한다. 완료 근거가 없으면 이름이 모두
// 원래 이름이어도 넘기지 않는다 — 이름 교체 전 blue 도 같은 이름이다(D-128).
func TestBlueGreenHandoverWithoutTargetLaneAfterRestart(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.targetGone, e.from = true, true, observation.LaneSource
	e.renamed = map[int]bool{0: true, 1: true}
	for i := 0; i < 3; i++ {
		d := e.step(t, true)
		if phaseOf(d) != "Resume/Done" || !d.Observation.SettleViaSource {
			t.Fatalf("no completion evidence: %s viaSource=%v", phaseOf(d), d.Observation.SettleViaSource)
		}
		if d.RefreshRDS.IsZero() {
			t.Fatal("must ask RDS for the completion")
		}
	}
	e.status = observation.SwitchCompleted
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("handover after restart: %s", phaseOf(d))
	}
	if w := d.Publish[writerGroup]; !reflect.DeepEqual(w.Hosts, []string{host("orders-1")}) {
		t.Fatalf("writer canonical name: %+v", w)
	}
}

// switchTimeout 이 지나도 표준 이름으로 넘어가지 못하면 Ready=False(HandoverStalled)로 알린다 — 그동안 writer failover
// 추종·Agent 교체·Pod 회수·새 그룹 생성이 멈춰 있다. runtime 은 Ready=False 를 Warning event 로 남긴다(D-128).
func TestBlueGreenStalledHandoverIsReported(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.targetDead = true, true // 이름 교체 전에 target lane 을 잃었다
	d := e.step(t, true)
	if c := condition(d, CondReady); c.Reason == ReasonHandoverStalled {
		t.Fatalf("not expired yet: %+v", c)
	}
	e.w.now = e.w.now.Add(3 * time.Minute)
	d = e.step(t, true)
	c := condition(d, CondReady)
	if phaseOf(d) != "Resume/Done" || d.Status.Transition.Exit != ExitTimeout || c.Status || c.Reason != ReasonHandoverStalled ||
		!strings.Contains(c.Message, "target lane") {
		t.Fatalf("stalled handover: %s exit=%q ready=%+v", phaseOf(d), d.Status.Transition.Exit, c)
	}
	e.renamed, e.status, e.from = map[int]bool{0: true, 1: true}, observation.SwitchCompleted, observation.LaneSource
	for i := 0; i < 3 && phaseOf(d) != "Settle/Started"; i++ {
		d = e.step(t, true)
	}
	if c := condition(d, CondReady); phaseOf(d) != "Settle/Started" || c.Reason == ReasonHandoverStalled {
		t.Fatalf("after handover: %s ready=%+v", phaseOf(d), c)
	}
}

// 되돌릴 이름은 cursor 의 SourceStart 에 있던 표준 이름뿐이다. source cluster endpoint 가 이미 green 을 가리켜 source
// current 에 green 임시 이름이 나와도 그 이름을 blue 로 게시하지 않는다(D-130).
func TestBlueGreenRollbackUsesStartNames(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.tempNames, e.status = true, observation.SwitchFailed
	e.step(t, false) // RESUME 먼저
	d := e.step(t, false)
	if w, r := d.Publish[writerGroup], d.Publish[defaultReaderGroup]; !reflect.DeepEqual(w.Hosts, []string{host("orders-1")}) ||
		!reflect.DeepEqual(r.Hosts, []string{host("orders-2"), host("orders-3")}) {
		t.Fatalf("rollback must publish the start names: writer %+v reader %+v", w, r)
	}
}

// 준비 묶음에 Source.Start 가 없으면 입구를 열지 않는다. 표준 이름이 cursor 의 SourceStart 하나라서, 없는 채로 열면
// 전환 뒤 green 회차가 그 자리를 채운다(D-130).
func TestBlueGreenNoCursorWithoutSourceStart(t *testing.T) {
	e := newBG()
	e.noSourceStart = true
	e.step(t, true)
	e.status = observation.SwitchInitiated
	if d := e.step(t, true); d.Status.Transition != nil {
		t.Fatalf("no cursor without a source start: %s", phaseOf(d))
	}
	e.noSourceStart = false
	if d := e.step(t, true); phaseOf(d) != "Confirm/Started" || d.Status.Transition.BlueGreen.SourceStart == nil {
		t.Fatalf("opens once the start is known: %s", phaseOf(d))
	}
}

// 인계의 표준 이름은 cursor 의 SourceStart 다. 관측 slot 의 Start 가 전환 뒤 green 회차(임시 이름)로 잡혀 있어도 그
// 이름으로 인계하지 않는다(D-130).
func TestBlueGreenHandoverUsesCursorStart(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.startTemp, e.tempNames = true, true
	for i := 0; i < 3; i++ {
		if d := e.step(t, true); phaseOf(d) != "Resume/Done" {
			t.Fatalf("temporary names from the slot start must not hand over: %s publish=%+v", phaseOf(d), d.Publish)
		}
	}
}

// 전환 중 traffic 게이트는 좌표가 없는 host 를 끄지 않는다. 이름 교체로 member id 가 바뀌면 게시 중인 green IP 를 보는
// 좌표가 잠시 없고, switch 구간에는 blue 이름을 보는 source 이름 좌표가 없다. 그 host 를 겨눈 좌표가 다른 신원·도달 실패로
// 답할 때만 끈다(D-132).
func TestBlueGreenTrafficKeepsUnobservedHosts(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.renamed = map[int]bool{0: true, 1: true}
	for _, st := range []struct {
		name      string
		ipUnknown map[int]bool
		staleDNS  map[int]bool
		identity  map[int]string
		want      bool
	}{
		{"probe being created for the new member id", map[int]bool{1: true}, nil, nil, true},
		{"original name still resolves to the old blue", nil, map[int]bool{1: true}, nil, true},
		{"published IP answers as another member", nil, nil, map[int]string{1: "orders-9"}, false},
	} {
		e.ipUnknown, e.staleDNS, e.ipIdentity = st.ipUnknown, st.staleDNS, st.identity
		if got := refine(e.snapshot()).Traffic[defaultReaderGroup]; got != st.want {
			t.Fatalf("%s: traffic=%v, want %v", st.name, got, st.want)
		}
	}

	// 좌표 없는 reader 그룹은 blue 이름에 남는다(D-105). source cluster endpoint 가 green 을 가리켜 source current 에 그
	// 이름이 없어도 끄지 않는다.
	e2 := newBG()
	analytics := PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	e2.w.groups = append(e2.w.groups, ReaderGroupOptions{Name: "analytics", Include: []string{"orders-9-green"}})
	e2.w.published[analytics] = &PublishedFacts{Generation: 1, Hosts: []string{host("orders-2"), host("orders-3")}, Port: 5432, Mode: ModeReload, SettingsDigest: "d"}
	e2.w.acked[analytics] = 1
	twoWayToSwitchDone(t, e2)
	if _, ok := e2.w.transition.BlueGreen.TargetIPPublished[analytics]; ok {
		t.Fatal("setup: analytics must stay on blue names")
	}
	e2.tempNames = true
	if !refine(e2.snapshot()).Traffic[analytics] {
		t.Fatal("blue names without a coordinate must keep traffic")
	}
}

// 완료 확인은 이 전환의 배포만 본다. 같은 cluster 의 다른 배포가 SWITCHOVER_COMPLETED 여도 끝내지 않는다(D-133).
func TestBlueGreenCompletionNeedsSameDeployment(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver = true
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.w.now = d.Status.Transition.Since.Add(100 * time.Millisecond)
	other := bgRound(e, observation.DeploymentSwitchoverCompleted, e.w.now)
	other.BlueGreen.DeploymentIdentifier = "bgd-other"
	e.rdsRound = other
	if d = e.step(t, true); phaseOf(d) != "Settle/Started" {
		t.Fatalf("another deployment's completion must not end this switch: %s", phaseOf(d))
	}
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverCompleted, e.w.now)
	if d = e.step(t, true); phaseOf(d) != "Settle/Done" {
		t.Fatalf("this deployment's completion ends it: %s", phaseOf(d))
	}
}

// 끝낸 배포의 묶음은 RDS 가 확인하지 못한 회차(이름 교체 틈)에도 지운다. 남기면 TLS require 와 prepare 투영이 다음 RDS
// 회차까지 이어진다(D-104·D-133).
func TestBlueGreenFinishedBundleDroppedWithoutRDS(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver = true
	e.step(t, true)
	e.status = observation.SwitchCompleted
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Done" || d.Status.Collect.LastDeployment != "bgd-1" {
		t.Fatalf("setup: %s last=%q", phaseOf(d), d.Status.Collect.LastDeployment)
	}
	e.rdsRound = &observation.RDSRound{StartedAt: e.w.now, ObservedAt: e.w.now, BlueGreen: observation.BlueGreen{Checked: false}}
	d = e.step(t, true)
	if d.Status.Collect.BlueGreen != nil || d.Observation.Phase != observation.PhaseNormal {
		t.Fatalf("a finished deployment's bundle must go without waiting for RDS: %+v plan=%s", d.Status.Collect.BlueGreen, d.Observation.Phase)
	}
	if w := d.Publish[writerGroup]; w.ServerTLSMode != "" {
		t.Fatalf("TLS must return to the user value: %+v", w)
	}
}

// cluster 이름 교체(RDS "없음")가 reader 인스턴스 이름 교체보다 먼저 끝나도 source current 에 green 임시 이름이 남아
// 있으면 끝내지 않는다. 끝내면 다음 tick 평상시 경로가 곧 사라질 그 이름을 reader 로 게시할 수 있다(D-130).
func TestBlueGreenSettleWaitsForRenames(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.renamed = true, map[int]bool{0: true} // writer 만 이름 교체가 끝났다
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s publish=%+v", phaseOf(d), d.Publish)
	}
	e.w.now = d.Status.Transition.Since.Add(100 * time.Millisecond)
	e.rdsRound = &observation.RDSRound{StartedAt: e.w.now, ObservedAt: e.w.now, BlueGreen: observation.BlueGreen{Checked: true}}
	for i := 0; i < 2; i++ {
		if d = e.step(t, true); phaseOf(d) != "Settle/Started" {
			t.Fatalf("a remaining temporary name must hold Settle/Done: %s", phaseOf(d))
		}
	}
	e.renamed = map[int]bool{0: true, 1: true}
	if d = e.step(t, true); phaseOf(d) != "Settle/Done" {
		t.Fatalf("all renamed: %s", phaseOf(d))
	}
}

// Settle 만료는 남은 Ack 대기만 완화한다. 표준 이름 교체(D-130)와 완료 확인(D-107·D-133)은 건너뛰지 않는다.
func TestBlueGreenSettleExpiryWaitsForRenames(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.renamed = true, map[int]bool{0: true}
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.status = observation.SwitchCompleted
	e.w.now = e.w.now.Add(3 * time.Minute)
	d = e.step(t, true)
	if c := d.Status.Transition; phaseOf(d) != "Settle/Started" || !c.EndedAt.IsZero() {
		t.Fatalf("expiry must not skip the remaining temporary name: %s ended=%v", phaseOf(d), !c.EndedAt.IsZero())
	}
	e.renamed = map[int]bool{0: true, 1: true}
	d = e.step(t, true)
	c := d.Status.Transition
	if phaseOf(d) != "Settle/Done" || c.Exit != ExitTimeout || c.EndedAt.IsZero() {
		t.Fatalf("expiry after canonical names and completion: %s exit=%q ended=%v", phaseOf(d), c.Exit, !c.EndedAt.IsZero())
	}
}

func TestBlueGreenSettleExpiryWaitsForCompletion(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver = true
	d := e.step(t, false) // 표준 이름 게시는 key 에 닿았지만 Ack 는 오래된 세대다
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.w.now = e.w.now.Add(3 * time.Minute)
	d = e.step(t, true)
	c := d.Status.Transition
	if phaseOf(d) != "Settle/Started" || !c.EndedAt.IsZero() || c.Exit != "" || d.RefreshRDS.IsZero() {
		t.Fatalf("expiry must still wait for completion evidence: %s exit=%q ended=%v refresh=%v",
			phaseOf(d), c.Exit, !c.EndedAt.IsZero(), d.RefreshRDS)
	}
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverCompleted, e.w.now)
	d = e.step(t, true)
	c = d.Status.Transition
	if phaseOf(d) != "Settle/Done" || c.Exit != ExitTimeout || c.EndedAt.IsZero() {
		t.Fatalf("expiry with durable publication and completion: %s exit=%q ended=%v", phaseOf(d), c.Exit, !c.EndedAt.IsZero())
	}
	for g, r := range c.BlueGreen.Published {
		if r.ConvergedGeneration != 0 {
			t.Fatalf("group %s: expiry must not record Ack convergence: %+v", g, r)
		}
	}
}

// Settle 전 source-only 인계에서는 배포 부재만으로 완료를 판단하지 않는다(D-107 경계). 같은 배포의 완료 회차만 통과한다.
func TestBlueGreenSourceHandoverDeploymentAbsenceIsNotCompletion(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.tempNames, e.targetGone, e.from = true, true, observation.LaneSource
	e.renamed, e.status = map[int]bool{0: true, 1: true}, ""
	since := e.w.transition.Since
	e.w.now = since.Add(2 * time.Second)
	e.rdsRound = &observation.RDSRound{StartedAt: since.Add(time.Second), ObservedAt: since.Add(time.Second),
		BlueGreen: observation.BlueGreen{Checked: true}}
	for i := 0; i < 3; i++ {
		d := e.step(t, true)
		if phaseOf(d) != "Resume/Done" {
			t.Fatalf("deployment absence before Settle must not hand over: %s", phaseOf(d))
		}
	}
	e.rdsRound = bgRound(e, observation.DeploymentSwitchoverCompleted, e.w.now)
	d := e.step(t, true)
	if phaseOf(d) != "Settle/Started" {
		t.Fatalf("same-deployment completion must still allow source-only handover: %s", phaseOf(d))
	}
	// 인계가 끝나면 같은 부재 응답도 새 회차에 한해 완료 근거다.
	e.w.now = d.Status.Transition.Since.Add(2 * time.Second)
	e.rdsRound = &observation.RDSRound{StartedAt: e.w.now, ObservedAt: e.w.now,
		BlueGreen: observation.BlueGreen{Checked: true}}
	if d = e.step(t, true); phaseOf(d) != "Settle/Done" {
		t.Fatalf("fresh deployment absence after handover: %s", phaseOf(d))
	}
}

// 1차 점프의 적용 방법은 green writer 상태와 두 옵션의 조합으로 정해진다(5.11b 5.2 표). reader 그룹에는 PAUSE 를 주지 않고,
// PAUSE 를 건 경로만 RESUME 의무를 남긴다.
func TestBlueGreenSwitchModeMatrix(t *testing.T) {
	cases := []struct {
		name           string
		greenWritable  bool
		suspend, drop  bool
		writer, reader Mode
	}{
		{"locked/none", false, false, false, ModeReload, ModeReload},
		{"locked/drop", false, false, true, ModeReloadKill, ModeReloadKill},
		{"locked/suspend", false, true, false, ModePauseReloadResume, ModeReload},
		{"locked/suspend+drop", false, true, true, ModePauseReloadKillResume, ModeReloadKill},
		{"writable/suspend", true, true, false, ModeReload, ModeReload},
		{"writable/suspend+drop", true, true, true, ModeReloadKill, ModeReloadKill},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newBG()
			e.noSuspend, e.noDrop = !tc.suspend, !tc.drop
			e.step(t, true)
			e.status, e.greenWritable = observation.SwitchInitiated, tc.greenWritable
			e.step(t, true)
			e.status, e.blueLocked = observation.SwitchInProgress, !tc.greenWritable
			var d Decision
			for i := 0; i < 3; i++ {
				if d = e.step(t, true); phaseOf(d) == "Switch/Started" {
					break
				}
			}
			if phaseOf(d) != "Switch/Started" {
				t.Fatalf("no first jump: %s", phaseOf(d))
			}
			w, r := d.Publish[writerGroup], d.Publish[defaultReaderGroup]
			if w.Mode != tc.writer || r.Mode != tc.reader {
				t.Fatalf("modes writer=%s reader=%s, want %s %s", w.Mode, r.Mode, tc.writer, tc.reader)
			}
			b := d.Status.Transition.BlueGreen
			if b.ResumeObligation != tc.writer.Pauses() || b.OneShot != !tc.writer.Pauses() {
				t.Fatalf("oneShot=%v resumeObligation=%v for %s", b.OneShot, b.ResumeObligation, tc.writer)
			}
		})
	}
}

// writer 행이 둘로 보이는 회차(WriterCount!=1)의 writer 행도 member 다. 그 행에 green 임시 이름이 남아 있으면
// Settle 을 끝내지 않는다(D-130).
func TestBlueGreenSettleWaitsForConflictingWriterRowRename(t *testing.T) {
	e := newBG()
	twoWayToResumeDone(t, e)
	e.handedOver = true
	if d := e.step(t, true); phaseOf(d) != "Settle/Started" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.status = observation.SwitchCompleted
	s := e.snapshot()
	src := s.Discovery[observation.LaneSource]
	cur := *src.Current
	top := cur.Topology
	top.Writer, top.WriterCount = "", 2
	top.Endpoints = map[string]string{"orders-1-green": host("orders-1-green")}
	for id, h := range cur.Topology.Endpoints {
		top.Endpoints[id] = h
	}
	cur.Topology = top
	src.Current = &cur
	s.Discovery[observation.LaneSource] = src
	if d := Decide(s); phaseOf(d) != "Settle/Started" {
		t.Fatalf("a writer row with a temporary name must hold Settle: %s", phaseOf(d))
	}
	if d := e.step(t, true); phaseOf(d) != "Settle/Done" {
		t.Fatalf("only start names left: %s", phaseOf(d))
	}
}

// report 의 Health 는 target lane 을 관측하는 동안 target key 도 싣는다. 배포가 없으면 target key 가 없다.
func TestReportIncludesTargetLaneHealth(t *testing.T) {
	if h, ok := Decide(stableWorld().snapshot()).Status.Report.Health[observation.LaneTarget]; ok {
		t.Fatalf("no target lane without a blue/green deployment: %v", h)
	}
	e := newBG()
	d := e.step(t, true)
	want := map[string]HealthLabel{"orders-1-green": HealthHealthy, "orders-2-green": HealthHealthy}
	if got := d.Status.Report.Health[observation.LaneTarget]; !reflect.DeepEqual(got, want) {
		t.Fatalf("target lane health = %v, want %v", got, want)
	}
	if len(d.Status.Report.Health[observation.LaneSource]) != 3 {
		t.Fatalf("source lane health = %v", d.Status.Report.Health[observation.LaneSource])
	}
}

// 되돌림의 blue Receipt 는 port 까지 지금의 source port 와 같을 때만 재사용한다. port 가 달라졌으면 새로 게시하고,
// 그 게시가 내구화되기 전에는 끝내지 않는다(7.2).
func TestBlueGreenRollbackFollowsSourcePort(t *testing.T) {
	e := newBG()
	twoWayToSwitchDone(t, e)
	e.status = observation.SwitchFailed
	e.step(t, false)      // RESUME 만 게시한다
	d := e.step(t, false) // blue 이름을 port 5432 로 게시하고 Receipt 를 남긴다
	if w := d.Publish[writerGroup]; w.Hosts[0] != host("orders-1") || w.Port != 5432 {
		t.Fatalf("setup: rollback publish = %+v", w)
	}
	s := e.snapshot()
	src := s.Discovery[observation.LaneSource]
	cur := *src.Current
	cur.Topology.Port = 6432
	src.Current = &cur
	s.Discovery[observation.LaneSource] = src
	d = Decide(s)
	if w := d.Publish[writerGroup]; w.Port != 6432 || !d.Status.Transition.EndedAt.IsZero() {
		t.Fatalf("rollback must republish with the current source port before it ends: writer=%+v ended=%v",
			w, !d.Status.Transition.EndedAt.IsZero())
	}
}

// 1차 점프 때 좌표를 만들지 못한 reader 그룹은 뒤에 좌표가 생겨도 target IP 를 게시하지 않는다. blue 게시에 남아
// 단계 대기에 끼지 않고, Settle 의 표준 이름 게시에서 함께 돌아온다(D-105).
func TestBlueGreenGroupWithoutCoordinateAtSwitchStaysOnBlue(t *testing.T) {
	e := newBG()
	e.ipUnknown = map[int]bool{1: true} // green reader 의 IP 좌표 결과가 아직 없다
	e.step(t, true)
	e.status = observation.SwitchInitiated
	e.step(t, true)
	e.status, e.blueLocked = observation.SwitchInProgress, true
	d := e.step(t, true)
	if _, ok := d.Status.Transition.BlueGreen.TargetIPPublished[defaultReaderGroup]; ok || phaseOf(d) != "Switch/Started" {
		t.Fatalf("setup: the reader group must have no target coordinate at the switch: %s", phaseOf(d))
	}
	if d = e.step(t, true); phaseOf(d) != "Switch/Done" {
		t.Fatalf("setup: %s", phaseOf(d))
	}
	e.ipUnknown, e.greenWritable = nil, true // 좌표가 뒤늦게 생겼다
	blue := []string{host("orders-2"), host("orders-3")}
	for _, want := range []string{"Resume/Started", "Resume/Done"} {
		d = e.step(t, true)
		if phaseOf(d) != want {
			t.Fatalf("%s, want %s", phaseOf(d), want)
		}
		if _, ok := d.Status.Transition.BlueGreen.TargetIPPublished[defaultReaderGroup]; ok {
			t.Fatalf("%s: a late target-IP receipt was made for the reader group", want)
		}
		if p, ok := d.Publish[defaultReaderGroup]; ok {
			t.Fatalf("%s: the reader group must stay as published: %+v", want, p)
		}
		if got := e.w.published[defaultReaderGroup].Hosts; !reflect.DeepEqual(got, blue) {
			t.Fatalf("%s: reader key = %v, want the blue names %v", want, got, blue)
		}
	}
	e.handedOver = true
	d = e.step(t, true)
	if r := d.Publish[defaultReaderGroup]; phaseOf(d) != "Settle/Started" || !reflect.DeepEqual(r.Hosts, []string{host("orders-2")}) || r.ServerTLSMode != "" {
		t.Fatalf("settle must bring the reader group back on canonical names: %s %+v", phaseOf(d), r)
	}
}
