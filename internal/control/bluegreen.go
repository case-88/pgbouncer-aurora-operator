package control

import (
	"sort"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// ── 4.1 배포가 있는가

// deploymentAbsent 는 RDS 가 "배포 없음" 을 성공적으로 답했는지다(Checked=true, Exists=false).
func deploymentAbsent(ev Evidence) bool {
	r := ev.RDSSuccess
	return r != nil && r.BlueGreen.Checked && !r.BlueGreen.Exists
}

// ── 4.2 준비 묶음

// prepareBundle 은 준비 모드의 collect 묶음이다. RDS 를 모르면 기존 묶음을 유지하고, 부재를 성공적으로 들었을 때만 비운다.
// 같은 배포의 묶음은 좌표와 Start baseline 을 이어받고, 다른 배포의 값은 섞지 않는다.
// 이미 끝낸 배포(LastDeployment)는 다시 준비하지 않는다 — 전환을 마친 배포가 지워질 때까지 TLS 를 require 로 붙들지 않는다.
func prepareBundle(t Tick) *BlueGreenCollect {
	ev, o, prev := t.Evidence, t.Options, t.Collect.BlueGreen
	if !o.BlueGreenEnabled {
		return nil
	}
	r := ev.RDSSuccess
	if r == nil || !r.BlueGreen.Checked {
		// 끝낸 배포의 묶음은 RDS 회차를 기다리지 않고 지운다(D-104·D-133). 이름 교체 틈에 RDS 가 cluster 를 찾지 못한
		// 회차가 마지막 성공이면, 그렇지 않을 때 TLS require 와 prepare 투영이 다음 RDS 회차까지 이어진다.
		if prev != nil && prev.DeploymentIdentifier == t.Collect.LastDeployment {
			return nil
		}
		return copyBundle(prev)
	}
	bg := r.BlueGreen
	if !bg.Exists || bg.DeploymentIdentifier == "" || bg.DeploymentIdentifier == t.Collect.LastDeployment {
		return nil
	}
	b := BlueGreenCollect{DeploymentIdentifier: bg.DeploymentIdentifier}
	if prev != nil && prev.DeploymentIdentifier == bg.DeploymentIdentifier {
		b = *copyBundle(prev)
	}
	b.Source.WriterEndpoint, b.Source.ReaderEndpoint = clusterEndpoint(o, false), clusterEndpoint(o, true)
	if bg.TargetWriterEndpoint != "" {
		b.Target.WriterEndpoint = bg.TargetWriterEndpoint
	}
	if bg.TargetReaderEndpoint != "" {
		b.Target.ReaderEndpoint = bg.TargetReaderEndpoint
	}
	if bg.TargetPort > 0 {
		b.Target.Port = int32(bg.TargetPort)
	}
	// 함수 값은 이 배포에서 확인한 target endpoint 와 정확히 같을 때만 쓴다(D-77). 그때 port 는 함수 값이 우선이다.
	if m := ev.Metadata; m != nil && ev.MetadataFresh && m.Present && m.TargetEndpoint != "" &&
		m.TargetEndpoint == b.Target.WriterEndpoint && m.TargetPort > 0 {
		b.Target.Port = int32(m.TargetPort)
	}
	if len(bg.TargetInstances) > 0 {
		members := make([]string, 0, len(bg.TargetInstances))
		for _, in := range bg.TargetInstances {
			members = append(members, in.Identifier)
		}
		sort.Strings(members)
		b.Target.Members = members
	}
	if b.Source.Start == nil && ev.SourceDeployment == b.DeploymentIdentifier {
		b.Source.Start = startBaseline(ev.SourceStart)
	}
	if b.Target.Start == nil && ev.Target != nil && ev.Target.DeploymentIdentifier == b.DeploymentIdentifier {
		b.Target.Start = startBaseline(ev.Target.Start)
	}
	if b.Target.WriterEndpoint == "" || b.Target.Port <= 0 {
		return nil
	}
	return &b
}

func copyBundle(b *BlueGreenCollect) *BlueGreenCollect {
	if b == nil {
		return nil
	}
	out := *b
	out.Target.Members = append([]string(nil), b.Target.Members...)
	out.Source.Start = copyStart(b.Source.Start)
	out.Target.Start = copyStart(b.Target.Start)
	return &out
}

func copyStart(s *StartGeneration) *StartGeneration {
	if s == nil {
		return nil
	}
	out := *s
	out.Readers = append([]string(nil), s.Readers...)
	out.Endpoints = make(map[string]string, len(s.Endpoints))
	for k, v := range s.Endpoints {
		out.Endpoints[k] = v
	}
	out.MemberIPs = make(map[string]string, len(s.MemberIPs))
	for k, v := range s.MemberIPs {
		out.MemberIPs[k] = v
	}
	return &out
}

// bgPrepareTLS 는 안정 상태 게시가 실을 server_tls_sslmode override 다. 묶음이 있으면 TLSRequire,
// 없으면 빈 값(override 없음 — 사용자 설정이 그대로 렌더된다)이다.
func bgPrepareTLS(bundle *BlueGreenCollect) string {
	if bundle != nil {
		return TLSRequire
	}
	return ""
}

// ── 4.3 입구

// Suspect 입구의 Basis 다. 게시 뒤 실패 판정이 "함수 없이 연 전환" 인지를 이 값으로 가른다(7.1).
const (
	basisBlueLocked = "monitor:blue-writer-read-only"
	basisGreenOpen  = "monitor:green-writer-writable"
)

var switchOrder = map[observation.SwitchStatus]int{
	observation.SwitchAvailable:        0,
	observation.SwitchInitiated:        1,
	observation.SwitchInProgress:       2,
	observation.SwitchInPostProcessing: 3,
	observation.SwitchCompleted:        4,
}

// metadataStatus 는 이번 tick 에 쓸 수 있는 함수 결과다. Fresh·Present 인 완료 결과만 ok 다.
func metadataStatus(ev Evidence) (status observation.SwitchStatus, from observation.Lane, ok bool) {
	m := ev.Metadata
	if m == nil || !ev.MetadataFresh || !m.Present {
		return "", "", false
	}
	return m.Status, m.From, true
}

// metadataUsable 은 어느 연결이든 함수를 지원하는지다. 지원하면 Suspect 경로를 쓰지 않는다.
func metadataUsable(ev Evidence) bool {
	if ev.Metadata == nil {
		return false
	}
	for _, s := range ev.Metadata.Support {
		if s == observation.SupportYes {
			return true
		}
	}
	return false
}

// metadataUnsupported 는 두 연결 모두 함수가 없다고 확인됐는지다. 모르는 연결이 있으면 false 다.
func metadataUnsupported(ev Evidence) bool {
	m := ev.Metadata
	return m != nil && m.Support[observation.LaneSource] == observation.SupportNo &&
		m.Support[observation.LaneTarget] == observation.SupportNo
}

// statusRegressed 는 같은 target 출처의 단계가 뒤로 갔는지다. 비교할 수 없는 값이면 false 다.
func statusRegressed(prev, now observation.SwitchStatus) bool {
	p, okp := switchOrder[prev]
	n, okn := switchOrder[now]
	return okp && okn && n < p
}

func writable(mh MemberHealth) bool {
	return mh.Known && mh.Reachable && !mh.ReadOnly && !mh.InRecovery
}

func blueWriterLocked(ev Evidence) bool {
	if ev.WriterState != WriterPresent {
		return false
	}
	mh := ev.Health[ev.Writer]
	return mh.Known && ((mh.Reachable && (mh.ReadOnly || mh.InRecovery)) || mh.BecameReadOnly)
}

func blueWriterWritable(ev Evidence) bool {
	return ev.WriterState == WriterPresent && writable(ev.Health[ev.Writer])
}

func targetWriterWritable(ev Evidence) bool {
	if ev.Target == nil || ev.Target.Current == nil || ev.Target.Current.Topology.Writer == "" {
		return false
	}
	return writable(ev.TargetHealth[ev.Target.Current.Topology.Writer])
}

// bgOpen 은 준비 모드에서 전환 입구를 연다. 열지 않으면 nil.
// 여는 tick 에 배포 신원·target 좌표·Source.Start 를 cursor 로 복사한다 — 관측이 다음 배포로 바뀌어도 이 전환의 좌표가 남는다.
// 묶음에 Source.Start 가 없으면 열지 않는다. 표준 이름(인계·되돌림의 기준)은 cursor 의 SourceStart 하나이고, 없는 채로
// 열면 관측 slot 이 전환 뒤 green 회차를 Start 로 잡아 그 이름을 표준 이름으로 쓰게 된다(D-130).
func bgOpen(t Tick, bundle *BlueGreenCollect) *Cursor {
	ev := t.Evidence
	if bundle == nil || bundle.Source.Start == nil || ev.Target == nil || !t.Options.BlueGreenEnabled {
		return nil
	}
	var phase Phase
	var basis string
	st, from, ok := metadataStatus(ev)
	switch {
	case ok && (st == observation.SwitchInitiated || st == observation.SwitchInProgress || st == observation.SwitchInPostProcessing):
		phase, basis = PhaseConfirm, "metadata:"+string(st)+"@"+string(from)
	case metadataUsable(ev) || !metadataUnsupported(ev):
		return nil // 함수가 있거나 지원 여부를 아직 모른다. Suspect 로 내려가지 않는다
	case blueWriterLocked(ev):
		phase, basis = PhaseSuspect, basisBlueLocked
	case targetWriterWritable(ev):
		phase, basis = PhaseSuspect, basisGreenOpen
	default:
		return nil
	}
	b := &BlueGreenPayload{
		DeploymentIdentifier: bundle.DeploymentIdentifier,
		SourceStart:          copyStart(bundle.Source.Start),
		TargetWriterEndpoint: bundle.Target.WriterEndpoint,
		TargetReaderEndpoint: bundle.Target.ReaderEndpoint,
		TargetPort:           bundle.Target.Port,
		TargetReaders:        append([]string(nil), bundle.Target.Members...),
		Basis:                basis,
	}
	if ok && from == observation.LaneTarget {
		b.LastTargetStatus = st
	}
	return &Cursor{Transition: TransitionBlueGreen, Phase: phase, Step: StepStarted, Since: stamp(t.Now), OpenedAt: stamp(t.Now), BlueGreen: b}
}

// ── 5.2 적용 방법

func switchMode(o Options, greenWritable bool) Mode {
	switch {
	case !greenWritable && o.SuspendBlueWriteConnections && o.DropBlueConnections:
		return ModePauseReloadKillResume
	case !greenWritable && o.SuspendBlueWriteConnections:
		return ModePauseReloadResume
	default:
		return readerMode(o)
	}
}

func readerMode(o Options) Mode {
	if o.DropBlueConnections {
		return ModeReloadKill
	}
	return ModeReload
}

// ── 좌표 고르기

// targetTick 은 green 쪽 generation 의 사실을 source 자리에 놓은 Tick 이다. reader 그룹의 멤버 선택(zone·include·exclude)과
// health gate 를 source 와 같은 규칙으로 green member 에 적용하기 위한 것이다. green 은 보통 target current generation 이고
// health 는 target lane 의 member health 다. target lane 없이 인계할 때는 source current 와 source health 다(D-128).
func targetTick(t Tick, green *observation.Generation, health map[string]MemberHealth) Tick {
	ev := t.Evidence
	top := green.Topology
	tv := ev
	tv.SourceCurrent = green
	tv.Endpoints, tv.Port, tv.Health = top.Endpoints, top.Port, health
	tv.Writer, tv.WriterState = top.Writer, WriterUnresolved
	if top.WriterCount == 1 && top.Writer != "" {
		tv.WriterState = WriterPresent
	}
	tv.MemberZones = map[string]string{}
	for id, z := range ev.MemberZones {
		tv.MemberZones[id] = z
	}
	if r := ev.RDSSuccess; r != nil {
		for _, in := range r.BlueGreen.TargetInstances {
			if in.AvailabilityZone != "" {
				tv.MemberZones[in.Identifier] = in.AvailabilityZone
			}
		}
	}
	t.Evidence = tv
	return t
}

// targetSelected 는 그룹 멤버 선택(zone·include·exclude)만 지난 green member(server_id) 다. writer 그룹은 green writer
// 하나다. ok=false 는 후보를 고를 근거가 없다는 뜻이다(writer 미확정, zone 자료 없음 — D-90).
func targetSelected(t Tick, green *observation.Generation, health map[string]MemberHealth, g PgBouncerGroup) (Tick, []string, bool) {
	tv := targetTick(t, green, health)
	if g.Role == RoleWriter {
		if tv.Evidence.WriterState != WriterPresent {
			return tv, nil, false
		}
		return tv, []string{tv.Evidence.Writer}, true
	}
	ids, ok := selectMembers(tv, g)
	return tv, ids, ok
}

// targetMembers 는 그룹 하나가 green 에서 게시할 후보 member 다. writer 그룹은 green writer 하나, reader 그룹은 그룹
// 멤버 선택을 지나고 방향 있는 health gate 를 통과한 reader 다(inList 는 이미 게시한 IP 집합). 인계(5.4)가 reader 를
// 고를 때 쓴다. target IP 게시(targetIPs)는 목록 안 IP 를 member 의 gate 가 아니라 그 IP 좌표로 정한다(D-129).
func targetMembers(t Tick, green *observation.Generation, health map[string]MemberHealth, g PgBouncerGroup, inList map[string]bool) ([]string, bool) {
	tv, ids, ok := targetSelected(t, green, health, g)
	if !ok || g.Role == RoleWriter {
		return ids, ok
	}
	ev := tv.Evidence
	ips := green.MemberIPs
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		ip := ips[ev.Endpoints[id]].Address
		if ip != "" && healthyIn(ev.Health[id], inList[ip]) {
			out = append(out, id)
		}
	}
	return out, true
}

// targetIPs 는 target current generation 에서 그룹 하나가 게시할 IP 와 port 다. 같은 회차의 resolve 결과만 후보다.
// DNS 가 준 IP 는 후보일 뿐이고, 목록에 넣고 빼는 근거는 그 IP 좌표가 답한 신원이다(1차 설계 "backend 목록에는 어느
// 좌표로든 기대한 인스턴스에 닿으면 넣을 수 있다", 5.6 "좌표 근거가 없으면 기존 게시를 추측으로 바꾸지 않는다").
//
//	목록 밖 새 IP        그 IP 좌표가 그 member 신원으로 Fresh 하게 답했을 때만 넣는다(D-127). 1차 점프는 전부 새 IP 다.
//	                     이름 교체 직후 원래 이름은 아직 옛 blue IP 로 풀리고 그 IP 는 -oldN 신원으로 답한다 — 여기서 걸린다
//	목록 안 IP           그 IP 좌표의 음성 증거로만 뺀다 — 그 주소에서 다른 신원으로 답했거나 unhealthy 가 확정됐다(D-129).
//	                     member 의 health gate 는 보지 않는다. 모름(probe slot 을 새로 만드는 중·결과 없음·낡음)이거나
//	                     이름 좌표만 실패하면(DNS 지연 중 옛 blue 에 붙은 연결을 재사용한다) 남긴다
//	주인 없는 목록 안 IP  reader 그룹에서 이번 회차의 어느 member 도 그 IP 로 풀리지 않으면 남긴다. 이름 교체 직후 DNS 가
//	                     잠시 옛 blue 를 주는 것은 그 IP 를 뺄 근거가 아니다(음성 증거가 없다)
//
// 목록이 줄고 늘 때마다 reloadKill 세대가 나가 진행 중인 reader client 가 끊기므로, 모름으로 목록을 흔들지 않는다.
// 기본 reader 그룹에 gate 를 지난 후보도 남길 IP 도 없으면 Fresh 하게 도달하는 green writer 로 채운다 — green writer 가
// 전환 전에 읽기 전용인 것은 정상이므로 쓰기 가능 여부는 묻지 않는다(D-105). member 둘이 같은 IP 로 resolve 되면 한 번만 싣는다.
func targetIPs(t Tick, g PgBouncerGroup, inList map[string]bool) (hosts []string, port int32, ok bool) {
	ev := t.Evidence
	if ev.Target == nil || ev.Target.Current == nil {
		return nil, 0, false
	}
	cur := ev.Target.Current
	_, ids, ok := targetSelected(t, cur, ev.TargetHealth, g)
	if !ok {
		return nil, 0, false
	}
	gated := false // reader 그룹에서 방향 있는 health gate 를 지난 member 가 있다 — writer fallback 을 막는다
	take := func(id string, gate bool) {
		ip := cur.MemberIPs[cur.Topology.Endpoints[id]].Address
		if ip == "" {
			return
		}
		pass := !gate || healthyIn(ev.TargetHealth[id], inList[ip])
		gated = gated || (gate && pass)
		switch {
		case inList[ip]:
			if !targetIPRefuted(ev, id, ip) {
				hosts = append(hosts, ip)
			}
		case pass && targetIPVerified(ev, id, ip):
			hosts = append(hosts, ip)
		}
	}
	for _, id := range ids {
		take(id, g.Role == RoleReader)
	}
	if g.Role == RoleReader {
		hosts = append(hosts, unownedIPs(cur, inList)...)
		if w := cur.Topology.Writer; !gated && len(hosts) == 0 && g == defaultReaderGroup &&
			cur.Topology.WriterCount == 1 && w != "" {
			if mh := ev.TargetHealth[w]; mh.Known && mh.Reachable {
				take(w, false)
			}
		}
	}
	if len(hosts) == 0 {
		return nil, 0, false
	}
	sort.Strings(hosts)
	hosts = dedupSorted(hosts)
	port = int32(cur.Topology.Port)
	if port == 0 && t.Cursor != nil && t.Cursor.BlueGreen != nil {
		port = t.Cursor.BlueGreen.TargetPort
	}
	return hosts, port, port > 0
}

// targetIPVerified 는 target member id 의 IP 좌표가 ip 에서 그 member 의 신원으로 Fresh 하게 답했는지다.
func targetIPVerified(ev Evidence, id, ip string) bool {
	return coordinateIs(ev.TargetHealth[id].IP, ip, id)
}

// targetIPRefuted 는 이미 게시한 ip 를 뺄 음성 증거다 — target member id 의 IP 좌표가 그 주소에서 Fresh 하게 다른 신원으로
// 답했거나(옛 blue 의 -oldN), 연속 실패가 unhealthy 조건을 넘었다. 연결 실패 한 번, 모름, 이름 좌표의 실패는 근거가 아니다.
func targetIPRefuted(ev Evidence, id, ip string) bool {
	mh := ev.TargetHealth[id]
	a := mh.IP
	if !a.Known || a.Address != ip {
		return false
	}
	return (a.Identity != "" && a.Identity != a.ExpectedIdentity) || mh.ipFailed
}

// unownedIPs 는 inList 중 g 의 어느 member 도 그 회차에 그 IP 로 풀리지 않은 것이다.
func unownedIPs(g *observation.Generation, inList map[string]bool) []string {
	if len(inList) == 0 {
		return nil
	}
	owned := make(map[string]bool, len(g.Topology.Endpoints))
	for _, h := range g.Topology.Endpoints {
		if ip := g.MemberIPs[h].Address; ip != "" {
			owned[ip] = true
		}
	}
	var out []string
	for ip := range inList {
		if !owned[ip] {
			out = append(out, ip)
		}
	}
	return out
}

// coordinateIs 는 좌표 결과가 address 에서 member 신원으로 Fresh 하게 답했는지다.
func coordinateIs(c CoordinateHealth, address, member string) bool {
	return c.Known && c.Reachable && c.Address == address && c.ExpectedIdentity == member && c.Identity == member
}

// startNames 는 이 전환 start generation 의 hostname 집합 — 표준 이름이다(D-126). s 가 nil 이면 nil 이다.
func startNames(s *StartGeneration) map[string]bool {
	if s == nil {
		return nil
	}
	out := make(map[string]bool, len(s.Endpoints))
	for _, h := range s.Endpoints {
		out[h] = true
	}
	return out
}

// startNamed 는 generation 의 member hostname 이 모두 표준 이름인지다 — green 임시 이름도 -oldN 이름도 남지 않았다.
// member 가 없으면 false 다.
func startNamed(g *observation.Generation, canonical map[string]bool) bool {
	if g == nil {
		return false
	}
	top := g.Topology
	if top.Writer == "" && len(top.Readers) == 0 {
		return false
	}
	if top.Writer != "" && !canonical[top.Endpoints[top.Writer]] {
		return false
	}
	for _, id := range top.Readers {
		if !canonical[top.Endpoints[id]] {
			return false
		}
	}
	return true
}

// canonicalHandover 는 2차 점프의 인계 증거다(5.4 ①~⑥). 그룹별로 게시할 source 표준 이름을 만든다.
// writer 그룹이 실패하면 전체가 실패다. reader 그룹은 성공한 member 의 이름만 모아 이름순으로 두고,
// 하나도 없으면 writer 이름 하나를 넣는다.
//
// green 쪽 topology 는 target current generation 이고 ⑥ 은 target lane 의 IP 좌표다. target lane 이 신선하지 않으면
// (green 임시 cluster endpoint 가 사라져 다시 연결하지 못한다) source current 의 member hostname 이 모두 표준 이름이고
// 전환 완료 근거가 있을 때만 source current 를 그 자리에 쓰고, ⑤⑥ 은 그 member 신원으로 만든 source lane 의 이름·IP
// 좌표로 본다(D-128). 어느 쪽이든 신원 대조 없이 넘기지 않는다.
func canonicalHandover(t Tick, groups []PgBouncerGroup, d *Decision) (hosts map[PgBouncerGroup][]string, ok bool) {
	ev := t.Evidence
	b := t.Cursor.BlueGreen
	if !ev.DiscoveryLive || !ev.SourceCurrentFresh || ev.SourceCurrent == nil || b.SourceStart == nil {
		return nil, false
	}
	// 표준 이름은 이 전환을 연 tick 에 cursor 가 고정한 source start 의 hostname 이다(D-126·D-130). 전환 직후 source
	// cluster endpoint 는 이름 교체가 끝나기 전의 green 을 가리켜, source current 에 green 임시 이름이 member 로 나온다.
	// 그 이름은 잠시 뒤 사라지므로 표준 이름으로 게시하지 않는다. 관측 slot 의 Start 는 쓰지 않는다 — 그 뒤에 잡힌
	// 회차일 수 있다.
	canonical := startNames(b.SourceStart)
	src := ev.SourceCurrent
	var tgt *observation.Generation
	var ipHealth map[string]MemberHealth
	switch {
	case ev.TargetCurrentFresh && ev.Target != nil && ev.Target.Current != nil:
		tgt, ipHealth = ev.Target.Current, ev.TargetHealth
	case startNamed(src, canonical) && switchedOver(t, t.Cursor, d):
		tgt, ipHealth = src, ev.Health
	default:
		return nil, false
	}
	// ④ IP 하나에 source 이름 하나, target member 하나일 때만 짝을 짓는다.
	srcByIP := map[string][]string{}
	for _, h := range src.Topology.Endpoints {
		if !canonical[h] {
			continue
		}
		if ip := src.MemberIPs[h].Address; ip != "" {
			srcByIP[ip] = append(srcByIP[ip], h)
		}
	}
	tgtByIP := map[string]int{}
	for _, h := range tgt.Topology.Endpoints {
		if ip := tgt.MemberIPs[h].Address; ip != "" {
			tgtByIP[ip]++
		}
	}
	name := func(member string) (string, bool) {
		ip := tgt.MemberIPs[tgt.Topology.Endpoints[member]].Address // ③
		if ip == "" || len(srcByIP[ip]) != 1 || tgtByIP[ip] != 1 {
			return "", false
		}
		host := srcByIP[ip][0]
		if !coordinateIs(ev.Health[memberByHost(ev, host)].Name, host, member) { // ⑤
			return "", false
		}
		if !coordinateIs(ipHealth[member].IP, ip, member) { // ⑥
			return "", false
		}
		return host, true
	}
	writerName, ok := name(tgt.Topology.Writer)
	if !ok || tgt.Topology.Writer == "" {
		return nil, false
	}
	hosts = make(map[PgBouncerGroup][]string, len(groups))
	for _, g := range groups {
		if g.Role == RoleWriter {
			hosts[g] = []string{writerName}
			continue
		}
		var names []string
		var inList map[string]bool
		if r, ok := t.Cursor.BlueGreen.TargetIPPublished[g]; ok {
			inList = make(map[string]bool, len(r.Hosts))
			for _, h := range r.Hosts {
				inList[h] = true // 이미 게시 중인 target reader 는 목록 안으로 본다(5.11b:342)
			}
		}
		if ids, ok := targetMembers(t, tgt, ipHealth, g, inList); ok {
			for _, id := range ids {
				if id == tgt.Topology.Writer {
					continue
				}
				if h, ok := name(id); ok {
					names = append(names, h)
				}
			}
		}
		sort.Strings(names)
		if len(names) == 0 {
			names = []string{writerName}
		}
		hosts[g] = names
	}
	return hosts, true
}

// switchedOver 는 target lane 없이 인계할 때 요구하는 전환 완료 근거다(D-128). 이름 교체 전의 source current(blue)도
// 표준 이름만 가지므로 이 근거 없이는 source current 를 green 으로 읽지 않는다. 셋 중 하나면 된다.
//
//	metadata 함수가 SWITCHOVER_COMPLETED 를 답했다
//	source current 의 writer 가 target topology(신선하지 않아도 된다)의 member 다 — 이름 교체 뒤에는 원래 이름이 green 이다
//	지금 단계의 Since 뒤 시작한 RDS 성공 회차가 같은 배포의 SWITCHOVER_COMPLETED 를 답했다. 배포 부재(D-107)는
//	Settle 뒤 완료 확인에만 적용한다. 그런 회차가 아직 없으면 한 번 당긴다 — 하한을 밀지 않으므로 정지가 길어도
//	RDS 를 거듭 당기지 않는다
func switchedOver(t Tick, c *Cursor, d *Decision) bool {
	ev := t.Evidence
	if st, _, ok := metadataStatus(ev); ok && st == observation.SwitchCompleted {
		return true
	}
	if tg := ev.Target; tg != nil && tg.Current != nil && ev.WriterState == WriterPresent && inTopology(tg.Current.Topology, ev.Writer) {
		return true
	}
	r := ev.RDSSuccess
	if rdsDeploymentCompleted(r, c.Since, c.BlueGreen.DeploymentIdentifier) {
		return true
	}
	if r == nil || !r.StartedAt.After(c.Since) {
		refreshRDS(d, c.Since)
	}
	return false
}

func inTopology(top observation.Topology, id string) bool {
	if id == top.Writer {
		return true
	}
	for _, r := range top.Readers {
		if r == id {
			return true
		}
	}
	return false
}

// handoverStalled 는 switchTimeout 뒤에도 표준 이름으로 인계하지 못한 전환을 운영자에게 알리는 문장이다(D-128).
// 그동안 target IP 게시(TLS require)가 남고, 활성 cursor 때문에 writer failover 추종·Agent 교체·Pod 회수·새 그룹
// 생성이 멈춰 있다. 해당하지 않으면 빈 값이다. Ready=False 의 reason 으로 나가고 runtime 이 Warning event 로 남긴다.
func handoverStalled(t Tick, c *Cursor) string {
	b := activeBlueGreen(c)
	if b == nil || c.Phase == PhaseSettle || c.Exit != ExitTimeout || len(b.TargetIPPublished) == 0 {
		return ""
	}
	cause := "the handover evidence (canonical name and target IP answering as the same green member) is incomplete"
	if !t.Evidence.TargetCurrentFresh {
		cause = "target lane discovery through the green cluster endpoint is not fresh, so the handover waits for " +
			"the source cluster to show only the original names and a completed switchover"
	}
	return "blue/green switch passed switchTimeout before handing over to the canonical names: " + cause +
		"; target IPs stay published with server TLS require, and writer failover, agent replacement, " +
		"pod reclaim and new reader groups wait until this transition ends"
}

// blueHosts 는 되돌릴 blue 이름이다(7.2). 후보는 이 cursor 의 SourceStart 에 있던 hostname(표준 이름)뿐이다(D-130).
// source current 의 writer 가 표준 이름이면 source current 의 역할을 쓴다 — 전환 중 blue 안의 failover 를 따른다.
// 아니면(source cluster endpoint 가 이미 green 을 가리켜 임시 이름이나 -oldN 이 나온다) SourceStart 의 역할을 쓴다.
// health 를 묻지 않는다 — blue 가 아직 읽기 전용이어도 실패한 green 을 계속 가리키는 것보다 낫다.
// reader 그룹은 그룹 멤버 선택을 지난 표준 이름만 넣고, 비면 writer 이름 하나다. SourceStart 가 없으면 nil 이다.
func blueHosts(t Tick, groups []PgBouncerGroup) map[PgBouncerGroup][]string {
	start := t.Cursor.BlueGreen.SourceStart
	if start == nil || start.Writer == "" {
		return nil
	}
	canonical := startNames(start)
	ev := t.Evidence
	view := t
	if ev.SourceCurrent == nil || ev.WriterState != WriterPresent || !canonical[ev.Endpoints[ev.Writer]] {
		gen := cachedGeneration(start)
		v := ev
		v.SourceCurrent, v.Endpoints, v.Writer, v.WriterState = gen, gen.Topology.Endpoints, gen.Topology.Writer, WriterPresent
		view.Evidence = v
	}
	vev := view.Evidence
	writer := vev.Endpoints[vev.Writer]
	if writer == "" {
		return nil
	}
	out := make(map[PgBouncerGroup][]string, len(groups))
	for _, g := range groups {
		if g.Role == RoleWriter {
			out[g] = []string{writer}
			continue
		}
		var names []string
		if ids, ok := selectMembers(view, g); ok {
			for _, id := range ids {
				if h := vev.Endpoints[id]; canonical[h] {
					names = append(names, h)
				}
			}
		}
		sort.Strings(names)
		if len(names) == 0 {
			names = []string{writer}
		}
		out[g] = names
	}
	return out
}

// ── 5.5 게시 경계

// latestReceipt 는 그룹의 가장 최근 Receipt 다. 번호가 같으면 Published 쪽이 나중이다.
func latestReceipt(b *BlueGreenPayload, g PgBouncerGroup) (Receipt, bool) {
	p, okp := b.Published[g]
	ti, okt := b.TargetIPPublished[g]
	switch {
	case okp && okt:
		if ti.Generation > p.Generation {
			return ti, true
		}
		return p, true
	case okp:
		return p, true
	default:
		return ti, okt
	}
}

// durablyPublished 는 실제 현행 key 가 Receipt 와 같은 내용으로 게시됐는지다. 번호는 보지 않는다.
func durablyPublished(t Tick, g PgBouncerGroup, r Receipt) bool {
	cur := t.Evidence.Published[g]
	return cur != nil && !cur.Broken && r.ContractVersion == t.ContractVersion && sameHosts(cur.Hosts, r.Hosts) &&
		cur.Port == r.Port && cur.Mode == r.Mode && cur.ServerTLSMode == effectiveTLS(r.ServerTLSMode, t.Evidence.SpecServerTLS[g])
}

// passed 는 Receipt 하나의 경계를 넘었는지다. 정상은 이 tick 에 제안한 번호로 Ack 수렴, 만료 뒤는 내구 게시만 본다.
func passed(t Tick, c *Cursor, g PgBouncerGroup, r Receipt) bool {
	if c.Exit == ExitTimeout {
		return durablyPublished(t, g, r)
	}
	return converged(t, g, r.ContractVersion, replay(t, g, r).Generation)
}

// ── 5.1 단계 전진

// bgGroups 는 활성 전환이 다루는 그룹이다. 현행 key 가 있거나 이 cursor 가 Receipt 를 남긴 그룹만 남긴다.
func bgGroups(t Tick, groups []PgBouncerGroup) []PgBouncerGroup {
	b := t.Cursor.BlueGreen
	out := groups[:0:0]
	for _, g := range groups {
		_, p := b.Published[g]
		_, ti := b.TargetIPPublished[g]
		if t.Evidence.Published[g] != nil || p || ti {
			out = append(out, g)
		}
	}
	return out
}

// bgScenario 는 활성 Blue/Green cursor 를 한 단계만 전진시킨다.
// payload 가 없는 cursor 는 topology 가 먼저 닫으므로 여기 오지 않는다.
func bgScenario(t Tick, groups []PgBouncerGroup, d *Decision) *Cursor {
	c := copyCursor(t.Cursor)
	b := c.BlueGreen
	ev, o := t.Evidence, t.Options
	// 이 전환이 다루는 그룹은 현행 key 가 있거나 이미 Receipt 를 남긴 그룹뿐이다. 전환 중에 spec 에 더한 그룹은
	// ConfigMap·Pod 가 없어 Ack 를 줄 수 없으므로 끼우지 않는다. 그 그룹은 전환이 끝난 뒤 평상시 경로가 만든다(5.11b:749).
	groups = bgGroups(t, groups)
	// Kubernetes 사실을 모르는 tick 에는 현행 key 의 번호도 내구 게시 여부도 모른다. 남긴 Receipt 만 다시 내고
	// 단계는 움직이지 않는다 — 번호 1 의 Receipt 나 확인 없는 종료를 만들지 않는다.
	if !ev.KubernetesKnown {
		for _, g := range groups {
			if r, ok := latestReceipt(b, g); ok {
				d.Publish[g] = replay(t, g, r)
			}
		}
		return c
	}
	st, from, ok := metadataStatus(ev)
	failed := false
	// Settle 은 표준 이름을 게시한 뒤다. 그 뒤의 실패 신호로 blue 로 되돌리지 않는다(1차 설계 "Settle/* — 실패를 이
	// 경로로 처리하지 않음", D-131). 되돌리면 이미 green 을 가리키는 이름이나 ⑤ 없이 고른 reader 를 게시한다.
	if ok && from == observation.LaneTarget && c.Phase != PhaseSettle {
		failed = st == observation.SwitchFailed || statusRegressed(b.LastTargetStatus, st)
		if !failed {
			b.LastTargetStatus = st
		}
	}
	published := len(b.TargetIPPublished) > 0

	// 진행 중인 되돌림은 다른 판단보다 먼저 끝낸다.
	if c.Exit == ExitFailed {
		return bgAbort(t, groups, d, c)
	}
	if !published {
		expired := t.Now.Sub(c.OpenedAt) >= o.SwitchTimeout
		switch {
		case failed, deploymentAbsent(ev),
			c.Phase == PhaseSuspect && blueWriterWritable(ev) && !targetWriterWritable(ev):
			c.Exit = ExitFailed
			return bgAbort(t, groups, d, c)
		case expired:
			c.Exit = ExitTimeout
			return bgAbort(t, groups, d, c)
		}
		confirmed := false
		switch c.Phase {
		case PhaseConfirm:
			confirmed = ok && (st == observation.SwitchInProgress || st == observation.SwitchInPostProcessing)
		case PhaseSuspect:
			r := ev.RDSSuccess
			confirmed = (r != nil && r.StartedAt.After(c.Since) && r.BlueGreen.Exists &&
				r.BlueGreen.DeploymentIdentifier == b.DeploymentIdentifier &&
				r.BlueGreen.Status == observation.DeploymentSwitchoverInProgress) || targetWriterWritable(ev)
			if !confirmed {
				d.RefreshRDS = c.Since
			}
		}
		if confirmed {
			return bgSwitch(t, groups, d, c)
		}
		return c
	}
	if c.Phase != PhaseSettle && (failed || suspectFailed(t, c, d)) {
		c.Exit = ExitFailed
		return bgAbort(t, groups, d, c)
	}
	if c.Exit == "" && c.Phase != PhaseSettle && t.Now.Sub(c.OpenedAt) >= o.SwitchTimeout {
		c.Exit = ExitTimeout // 안전 회수 threshold. 끝내지 않는다 — EndedAt 은 비운다
	}
	bgEnsureResume(t, d, c)
	if c.Phase != PhaseSettle {
		bgRefreshTargetIPs(t, groups, d, c)
	}
	for _, g := range groups {
		if _, set := d.Publish[g]; set {
			continue
		}
		if r, ok := latestReceipt(b, g); ok {
			d.Publish[g] = replay(t, g, r)
		}
	}
	switch {
	case c.Phase == PhaseSwitch && c.Step == StepStarted:
		r, ok := latestReceipt(b, writerGroup)
		if ok && passed(t, c, writerGroup, r) {
			if c.Exit == "" {
				setConverged(b, writerGroup, r, replay(t, writerGroup, r).Generation)
			}
			// Since 는 그대로 둔다. switchResumeTimeout 은 Ack 수렴이 아니라 PAUSE 를 게시한 Switch/Started 부터 잰다(6) —
			// 그래야 PAUSE 를 붙드는 상한이 switchResumeTimeout 이 되고, Agent 자가 RESUME(selfResumeAfter)보다 먼저 푼다.
			c.Step = StepDone
			return c
		}
		// writer Ack 가 늦어도 PAUSE 를 붙드는 상한은 switchResumeTimeout 이다. 두방은 수렴을 기다리지 않고 RESUME 을 낸다(6).
		if !b.OneShot && t.Now.Sub(c.Since) >= o.SwitchResumeTimeout {
			return bgResume(t, d, c)
		}
		return c
	case c.Phase == PhaseSwitch && c.Step == StepDone:
		if b.OneShot {
			return bgTrySettle(t, groups, d, c)
		}
		if targetWriterWritable(ev) || (ok && st == observation.SwitchInPostProcessing) ||
			t.Now.Sub(c.Since) >= o.SwitchResumeTimeout || c.Exit == ExitTimeout {
			return bgResume(t, d, c)
		}
		return c
	case c.Phase == PhaseResume && c.Step == StepStarted:
		if r, ok := b.Published[writerGroup]; ok && r.Mode == ModeResume && durablyPublished(t, writerGroup, r) {
			b.ResumeObligation = false // RESUME 세대가 실제 key 에 닿은 뒤에만 의무를 지운다(5.11b:840)
		}
		for _, g := range groups {
			r, ok := latestReceipt(b, g)
			if !ok {
				continue // target 좌표를 만들지 못한 그룹은 기다리지 않는다
			}
			if !passed(t, c, g, r) {
				return c
			}
		}
		for _, g := range groups {
			if r, ok := latestReceipt(b, g); ok && c.Exit == "" {
				setConverged(b, g, r, replay(t, g, r).Generation)
			}
		}
		c.Step, c.Since = StepDone, stamp(t.Now)
		return c
	case c.Phase == PhaseResume && c.Step == StepDone:
		return bgTrySettle(t, groups, d, c)
	case c.Phase == PhaseSettle:
		return bgSettleDone(t, groups, d, c)
	}
	return c
}

// suspectFailed 는 함수 없이(Suspect) 연 전환이 target IP 를 게시한 뒤(Settle 전) 실패했다는 근거다(7.1). 함수 결과가
// 없으므로 metadata 의 SWITCHOVER_FAILED·단계 후퇴로는 알 수 없어 두 근거를 따로 본다. 어느 하나면 7.2 되돌림으로 보낸다.
// Settle 에서는 부르지 않는다(D-131).
//
//	① 같은 배포이고 지금 단계의 Since 뒤에 시작한 RDS 성공 회차가 SWITCHOVER_FAILED 를 답했다. Since 는 언제나
//	   Switch/Started 이후다(Switch/Done 은 Since 를 바꾸지 않으므로 그때는 Switch/Started 시각 그대로다).
//	   그런 회차가 아직 없으면 RDS 를 당긴다.
//	② blue writer 는 쓰기 가능·green writer 는 도달해 읽기 전용·복구 중인 상태(Suspect 취소와 같은 monitor 조건)가
//	   writerChangeTimeout 동안 이어졌다. 두 쪽 다 기대한 신원으로 Fresh 하게 본 결과여야 한다 — 모름·도달 실패는
//	   근거가 아니다.
func suspectFailed(t Tick, c *Cursor, d *Decision) bool {
	b := c.BlueGreen
	if b.Basis != basisBlueLocked && b.Basis != basisGreenOpen {
		return false
	}
	ev := t.Evidence
	if r := ev.RDSSuccess; r != nil && r.StartedAt.After(c.Since) {
		bg := r.BlueGreen
		if bg.Checked && bg.Exists && bg.DeploymentIdentifier == b.DeploymentIdentifier &&
			bg.Status == observation.DeploymentSwitchoverFailed {
			return true
		}
	} else {
		refreshRDS(d, c.Since)
	}
	return blueWriterReopened(ev)
}

// blueWriterReopened 는 suspectFailed ② 의 monitor 조건이다. green writer 는 기대한 신원으로 도달해 잠김을 직접 본
// 구간만 센다(LockedFor). 도달 실패를 잠김으로 세면, 이름 교체 뒤 green probe 가 기대한 신원으로 닿지 못하는 경우
// (신원이 바뀌었거나 이름이 사라졌다) 성공한 전환을 되돌린다.
func blueWriterReopened(ev Evidence) bool {
	if !blueWriterWritable(ev) || ev.Health[ev.Writer].WritableFor < writerChangeTimeout {
		return false
	}
	if ev.Target == nil || ev.Target.Current == nil || ev.Target.Current.Topology.Writer == "" {
		return false
	}
	mh := ev.TargetHealth[ev.Target.Current.Topology.Writer]
	return mh.Known && mh.Reachable && (mh.ReadOnly || mh.InRecovery) && mh.LockedFor >= writerChangeTimeout
}

func setConverged(b *BlueGreenPayload, g PgBouncerGroup, r Receipt, gen int64) {
	r.ConvergedGeneration = gen
	if p, ok := b.Published[g]; ok && p.Generation == r.Generation && sameHosts(p.Hosts, r.Hosts) {
		b.Published[g] = r
		return
	}
	b.TargetIPPublished[g] = r
}

// bgSwitch 는 1차 점프다. 그룹마다 target IP 와 require TLS 로 게시하고 Receipt 를 남긴다.
// writer 그룹의 좌표를 만들 수 없으면 머문다. reader 그룹은 좌표를 만든 그룹만 게시한다.
func bgSwitch(t Tick, groups []PgBouncerGroup, d *Decision, c *Cursor) *Cursor {
	if _, _, ok := targetIPs(t, writerGroup, nil); !ok {
		return c
	}
	b := c.BlueGreen
	mode := switchMode(t.Options, targetWriterWritable(t.Evidence))
	b.TargetIPPublished = map[PgBouncerGroup]Receipt{}
	for _, g := range groups {
		hosts, port, ok := targetIPs(t, g, nil)
		if !ok {
			continue
		}
		m := mode
		if g.Role == RoleReader {
			m = readerMode(t.Options)
		}
		pub := numbered(t, g, Publication{Hosts: hosts, Port: port, Mode: m, ServerTLSMode: TLSRequire})
		b.TargetIPPublished[g] = receiptOf(pub)
		d.Publish[g] = pub
	}
	b.OneShot, b.ResumeObligation = !mode.Pauses(), mode.Pauses()
	c.Phase, c.Step, c.Since = PhaseSwitch, StepStarted, stamp(t.Now)
	return c
}

// bgResume 은 두방의 writer RESUME 세대를 게시한다. reader 그룹은 기존 target-IP 게시의 Ack 를 따로 확인한다.
func bgResume(t Tick, d *Decision, c *Cursor) *Cursor {
	b := c.BlueGreen
	if r, ok := b.Published[writerGroup]; !ok || r.Mode != ModeResume {
		cur, ok := latestReceipt(b, writerGroup)
		if !ok {
			return c
		}
		pub := numbered(t, writerGroup, Publication{Hosts: append([]string(nil), cur.Hosts...), Port: cur.Port,
			Mode: ModeResume, ServerTLSMode: TLSRequire})
		if b.Published == nil {
			b.Published = map[PgBouncerGroup]Receipt{}
		}
		b.Published[writerGroup] = receiptOf(pub)
		d.Publish[writerGroup] = pub
	}
	// 의무는 여기서 지우지 않는다. RESUME 세대가 실제 key 에 내구 게시된 것을 Resume/Started 가 본 tick 에 지운다.
	// 그 전에 실패가 오면 bgAbort 가 RESUME 을 먼저 내구화한 뒤 blue 를 게시한다.
	c.Phase, c.Step, c.Since = PhaseResume, StepStarted, stamp(t.Now)
	return c
}

// bgTrySettle 은 2차 점프다. 투영 구간이 settle 이고, 그룹마다 최신 Receipt 의 경계를 넘었고, 인계 증거가 있을 때
// 그룹마다 표준 이름과 사용자 TLS 를 게시한다. 증거가 없으면 머문다 — 아직 묻지 않은 것을 실패로 세지 않는다.
func bgTrySettle(t Tick, groups []PgBouncerGroup, d *Decision, c *Cursor) *Cursor {
	if planPhase(c, t.Collect.BlueGreen) != observation.PhaseSettle || !t.Evidence.DiscoveryLive {
		return c
	}
	b := c.BlueGreen
	for _, g := range groups {
		if r, ok := latestReceipt(b, g); ok && !passed(t, c, g, r) {
			return c
		}
	}
	names, ok := canonicalHandover(t, groups, d)
	if !ok {
		return c
	}
	port := int32(t.Evidence.Port)
	if b.Published == nil {
		b.Published = map[PgBouncerGroup]Receipt{}
	}
	for _, g := range groups {
		hosts, ok := names[g]
		if !ok {
			continue
		}
		pub := numbered(t, g, Publication{Hosts: hosts, Port: port, Mode: ModeReload})
		b.Published[g] = receiptOf(pub)
		d.Publish[g] = pub
	}
	c.Phase, c.Step, c.Since = PhaseSettle, StepStarted, stamp(t.Now)
	return c
}

// bgSettleDone 은 표준 이름 게시의 마무리다. 모든 그룹의 Ack 수렴과 완료 확인이 있으면 끝낸다.
// 만료 뒤에는 내구 게시를 확인하면 남은 Ack 대기만 생략한다.
func bgSettleDone(t Tick, groups []PgBouncerGroup, d *Decision, c *Cursor) *Cursor {
	b := c.BlueGreen
	expired := t.Now.Sub(c.OpenedAt) >= t.Options.SwitchTimeout
	all := true
	for _, g := range groups {
		r, ok := b.Published[g]
		if !ok {
			continue
		}
		if expired {
			all = all && durablyPublished(t, g, r)
		} else {
			all = all && converged(t, g, r.ContractVersion, replay(t, g, r).Generation)
		}
	}
	if !all {
		return c
	}
	// 인스턴스 이름 교체가 다 끝나야 끝낸다. 남은 green 임시 이름이 있는데 끝내면 다음 tick 의 평상시 경로가 그 이름을
	// reader 로 게시할 수 있고, 그 이름은 곧 사라진다(D-130).
	if !startNamed(t.Evidence.SourceCurrent, startNames(b.SourceStart)) {
		return c
	}
	if !switchCompleted(t, c, d) {
		return c
	}
	if expired {
		// 만료는 Ack 대기만 완화한다. 얻지 못한 Ack 를 수렴으로 꾸미지 않는다.
		c.Exit = ExitTimeout
	} else {
		for _, g := range groups {
			if r, ok := b.Published[g]; ok {
				r.ConvergedGeneration = replay(t, g, r).Generation
				b.Published[g] = r
			}
		}
	}
	c.Step, c.Since, c.EndedAt = StepDone, stamp(t.Now), stamp(t.Now)
	return c
}

// switchCompleted 는 완료 확인이다. 함수가 COMPLETED 를 답했거나, Settle/Started 뒤 시작한 RDS 성공 회차가 이 배포의
// 완료를 알렸다. 아직이면 RDS 를 당긴다. 하한은 max(Settle/Started 의 Since, 마지막 성공 회차의 StartedAt) 이다.
func switchCompleted(t Tick, c *Cursor, d *Decision) bool {
	if st, _, ok := metadataStatus(t.Evidence); ok && st == observation.SwitchCompleted {
		return true
	}
	after := c.Since
	r := t.Evidence.RDSSuccess
	if rdsSwitchCompleted(r, after, c.BlueGreen.DeploymentIdentifier) {
		return true
	}
	if r != nil && r.StartedAt.After(after) {
		after = r.StartedAt
	}
	refreshRDS(d, after)
	return false
}

// rdsDeploymentCompleted 는 after 뒤에 시작한 RDS 성공 회차가 같은 배포의 SWITCHOVER_COMPLETED 를 답했는지다.
// 다른 배포(E)의 완료는 이 전환의 근거가 아니다(D-133).
func rdsDeploymentCompleted(r *observation.RDSRound, after time.Time, deployment string) bool {
	if r == nil || !r.StartedAt.After(after) || !r.BlueGreen.Checked || !r.BlueGreen.Exists {
		return false
	}
	return r.BlueGreen.DeploymentIdentifier == deployment &&
		r.BlueGreen.Status == observation.DeploymentSwitchoverCompleted
}

// rdsSwitchCompleted 는 Settle 뒤 완료 확인이다 — 같은 배포의 SWITCHOVER_COMPLETED 이거나 배포 없음(D-107).
// 다른 배포(E)의 완료는 이 전환의 근거가 아니다(D-133).
func rdsSwitchCompleted(r *observation.RDSRound, after time.Time, deployment string) bool {
	return rdsDeploymentCompleted(r, after, deployment) ||
		(r != nil && r.StartedAt.After(after) && r.BlueGreen.Checked && !r.BlueGreen.Exists)
}

// refreshRDS 는 RDS 회차 하한을 after 로 당긴다. 이미 더 이른 하한이 있으면 그대로 둔다.
func refreshRDS(d *Decision, after time.Time) {
	if d.RefreshRDS.IsZero() || after.Before(d.RefreshRDS) {
		d.RefreshRDS = after
	}
}

// bgRefreshTargetIPs 는 target IP 를 게시한 뒤 target current 가 바뀌면 그룹마다 새 Receipt 를 남긴다(5.6).
// 이미 끝난 PAUSE 를 다시 걸지 않는다. 근거가 없으면 기존 게시를 추측으로 바꾸지 않는다.
func bgRefreshTargetIPs(t Tick, groups []PgBouncerGroup, d *Decision, c *Cursor) {
	if !t.Evidence.TargetCurrentFresh {
		return
	}
	b := c.BlueGreen
	for _, g := range groups {
		if g == writerGroup {
			// PAUSE 가 걸려 있을 수 있는 동안(RESUME 이 아직 내구 게시되지 않음)은 writer host 를 바꾸지 않는다.
			// 같은 tick 에 RESUME 세대가 그 host 를 싣고 이기면 Agent 는 resume 세대의 파일을 쓰지 않으므로 새 host 가
			// 적용되지 않는다. writer 는 어차피 멈춰 있어 옮길 traffic 이 없다.
			if b.ResumeObligation {
				continue
			}
			// 최신 Receipt 가 RESUME 이고 아직 경계를 넘지 않았으면 덮지 않는다(같은 번호면 Published 가 이긴다).
			// 경계를 넘은 뒤나 이미 갱신 Receipt 가 최신이면 갱신을 계속한다(5.11b:913, 5.6).
			if r, ok := latestReceipt(b, writerGroup); ok && r.Mode == ModeResume && !passed(t, c, writerGroup, r) {
				continue
			}
		}
		prev, ok := b.TargetIPPublished[g]
		if !ok {
			// 1차 점프 때 좌표를 만들지 못한 그룹은 좌표가 생긴 tick 에 첫 target-IP Receipt 를 남긴다(5.11b:720).
			if _, has := b.Published[g]; has {
				continue
			}
			hosts, port, ok := targetIPs(t, g, nil)
			if !ok {
				continue
			}
			m := readerMode(t.Options)
			if g.Role == RoleWriter {
				m = ModeReload
			}
			pub := numbered(t, g, Publication{Hosts: hosts, Port: port, Mode: m, ServerTLSMode: TLSRequire})
			b.TargetIPPublished[g] = receiptOf(pub)
			if _, held := d.Publish[g]; !held {
				d.Publish[g] = pub
			}
			continue
		}
		if latest, _ := latestReceipt(b, g); latest.Generation != prev.Generation && latest.Mode != ModeResume {
			continue // 이미 표준 이름 쪽 Receipt 가 최신이다
		}
		inList := make(map[string]bool, len(prev.Hosts))
		for _, h := range prev.Hosts {
			inList[h] = true
		}
		hosts, port, ok := targetIPs(t, g, inList)
		if !ok || (sameHosts(hosts, prev.Hosts) && port == prev.Port) {
			continue
		}
		pub := numbered(t, g, Publication{Hosts: hosts, Port: port, Mode: readerMode(t.Options), ServerTLSMode: TLSRequire})
		b.TargetIPPublished[g] = receiptOf(pub)
		if _, held := d.Publish[g]; !held {
			d.Publish[g] = pub
		}
	}
}

// bgEnsureResume 은 PAUSE 가 실행됐을 가능성이 남아 있으면 RESUME 세대를 다른 writer 게시보다 먼저 남긴다.
// 실제 key 에 내구 게시된 것을 본 tick 에 의무를 지운다.
func bgEnsureResume(t Tick, d *Decision, c *Cursor) {
	if !c.BlueGreen.ResumeObligation || c.Exit == "" {
		return // 정상 진행은 bgResume 이 RESUME 세대를 낸다. 만료·실패 경로만 여기서 먼저 낸다
	}
	bgPublishResume(t, d, c)
}

// bgResumeUnderClosedGate 는 gate 가 Closed 인 tick 에도 내는 writer 그룹의 RESUME 세대다(§5.11 5단계의 예외, 6).
// 활성 Blue/Green cursor 에 RESUME 의무가 있으면 writer 에 PAUSE 가 걸려 있을 수 있다. spec 거부·다른 그룹의 깨진 key·
// 승인 없는 불일치 때문에 전환을 진행하지 못하는 동안 Agent 자가 RESUME(selfResumeAfter)까지 쓰기를 멈춰 두지 않는다.
// spec 이 거부된 tick(reuseCurrent)에는 apply 가 이번 spec 으로 렌더하지 않고 현행 key 의 내용에 번호와 적용 방식만
// 바꿔 쓰게 한다(Publication.ReuseCurrent) — 거부된 설정이 RESUME 과 함께 writer key 로 나가지 않게 하기 위해서다.
// 단계는 움직이지 않는다 — resume Receipt 만 남기고(없으면 만든다), 내구 게시를 본 tick 에 의무를 지운다.
// 번호를 매길 수 없는 tick(Kubernetes 사실을 모르거나 writer 현행 key 가 없거나 해석할 수 없음)에는 내지 않는다.
// writer 현행 key 가 없으면 그 PAUSE 는 현행 Contract key 로 내린 것이 아니어서 새 key 로 풀 수도 없다.
// 게시했으면 true 다.
func bgResumeUnderClosedGate(t Tick, c *Cursor, d *Decision, reuseCurrent bool) bool {
	b := activeBlueGreen(c)
	if b == nil || !b.ResumeObligation || !t.Evidence.KubernetesKnown {
		return false
	}
	if cur := t.Evidence.Published[writerGroup]; cur == nil || cur.Broken {
		return false
	}
	bgPublishResume(t, d, c)
	pub, ok := d.Publish[writerGroup]
	if ok && reuseCurrent {
		pub.ReuseCurrent = true
		d.Publish[writerGroup] = pub
	}
	return ok
}

// bgPublishResume 은 writer 그룹의 RESUME 세대를 게시한다. resume Receipt 가 없으면 최신 writer Receipt 의 host 로
// 새로 만들고, 있으면 재생하면서 실제 key 에 내구 게시됐는지 본다.
func bgPublishResume(t Tick, d *Decision, c *Cursor) {
	b := c.BlueGreen
	r, ok := b.Published[writerGroup]
	if !ok || r.Mode != ModeResume {
		cur, ok := latestReceipt(b, writerGroup)
		if !ok {
			return
		}
		pub := numbered(t, writerGroup, Publication{Hosts: append([]string(nil), cur.Hosts...), Port: cur.Port,
			Mode: ModeResume, ServerTLSMode: TLSRequire})
		if b.Published == nil {
			b.Published = map[PgBouncerGroup]Receipt{}
		}
		r = receiptOf(pub)
		b.Published[writerGroup] = r
		d.Publish[writerGroup] = pub
		return
	}
	d.Publish[writerGroup] = replay(t, writerGroup, r)
	if durablyPublished(t, writerGroup, r) {
		b.ResumeObligation = false
	}
}

// ── 7 실패·되돌림

// bgAbort 는 취소·실패·게시 전 만료를 닫는다. target IP 를 게시한 적이 있는지로 갈린다.
// 게시 전: 현행 host 그대로 사용자 TLS 로 다시 게시하고, 내구화를 본 tick 에 끝낸다. LastDeployment 는 남기지 않는다.
// 게시 뒤: RESUME 의무가 있으면 그것부터 내구화하고, 그다음 blue 이름으로 게시해 내구화를 본 tick 에 끝낸다.
func bgAbort(t Tick, groups []PgBouncerGroup, d *Decision, c *Cursor) *Cursor {
	b := c.BlueGreen
	if len(b.TargetIPPublished) == 0 {
		done := true
		for _, g := range groups {
			cur := t.Evidence.Published[g]
			if cur == nil || cur.Broken {
				continue
			}
			// TLS 를 사용자 값으로 되돌리는 새 세대는 reload 다. 현행 mode 는 TLS 가 이미 같을 때만 물려받는다(5.14 sweep).
			mode := ModeReload
			if cur.Mode != "" && sameContent(cur, t.Evidence.SettingsChanged[g],
				Publication{Hosts: cur.Hosts, Port: cur.Port, Mode: cur.Mode}, t.Evidence.SpecServerTLS[g]) {
				mode = cur.Mode
			}
			pub := numbered(t, g, Publication{Hosts: append([]string(nil), cur.Hosts...), Port: cur.Port, Mode: mode})
			d.Publish[g] = pub
			done = done && durablyPublished(t, g, receiptOf(pub))
		}
		if done {
			c.EndedAt = stamp(t.Now)
		}
		return c
	}
	if b.ResumeObligation {
		bgEnsureResume(t, d, c)
		if b.ResumeObligation {
			return c // 이 tick 은 resume 세대만 게시한다
		}
	}
	blue := blueHosts(t, groups)
	if blue == nil {
		// 되돌릴 이름을 모른다. host 를 비우지 않고 지금 게시를 유지한다.
		for _, g := range groups {
			if r, ok := latestReceipt(b, g); ok {
				d.Publish[g] = replay(t, g, r)
			}
		}
		return c
	}
	if b.Published == nil {
		b.Published = map[PgBouncerGroup]Receipt{}
	}
	done := true
	for _, g := range groups {
		hosts, ok := blue[g]
		if !ok {
			continue
		}
		r, have := b.Published[g]
		if !have || !sameHosts(r.Hosts, hosts) || r.ServerTLSMode != "" || r.Mode != ModeReload {
			pub := numbered(t, g, Publication{Hosts: hosts, Port: int32(blueSourcePort(t)), Mode: ModeReload})
			r = receiptOf(pub)
			b.Published[g] = r
			d.Publish[g] = pub
			done = false
			continue
		}
		d.Publish[g] = replay(t, g, r)
		done = done && durablyPublished(t, g, r)
	}
	if done {
		c.EndedAt = stamp(t.Now)
	}
	return c
}

func blueSourcePort(t Tick) int {
	if t.Evidence.Port > 0 {
		return t.Evidence.Port
	}
	if s := t.Cursor.BlueGreen.SourceStart; s != nil {
		return int(s.Port)
	}
	return t.Options.Port
}
