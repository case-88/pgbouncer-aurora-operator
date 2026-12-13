// §5.11 · internal/control · Blue/Green 시나리오
//
// 준비 모드(cursor 아님) → Confirm|Suspect → Switch → Resume(두방만) → Settle. 한 tick 에 한 단계만 전진한다.
// 두 시간 제한: switchTimeout(OpenedAt 부터, 안전 회수), switchResumeTimeout(Switch/Done 부터, writer PAUSE 상한).
package control

import (
	"sort"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// tlsRequire 는 IP 직결 동안 hostname 검증을 끄는 임시 TLS 값이다.
const tlsRequire = "require"

// deploymentSeen 은 RDS 가 확정한 현재 배포다. 없으면 nil. RDS 조회 실패는 부재가 아니다.
func deploymentSeen(ev Evidence) *observation.BlueGreen {
	if ev.RDSSuccess == nil || !ev.RDSSuccess.BlueGreen.Checked || !ev.RDSSuccess.BlueGreen.Exists {
		return nil
	}
	bg := ev.RDSSuccess.BlueGreen
	return &bg
}

// deploymentAbsent 는 RDS 가 "배포 없음" 을 성공적으로 답했는지다.
func deploymentAbsent(ev Evidence) bool {
	return ev.RDSSuccess != nil && ev.RDSSuccess.BlueGreen.Checked && !ev.RDSSuccess.BlueGreen.Exists
}

// prepareBundle 은 준비 모드의 collect 묶음이다. 배포 신원(RDS)과 target 연결 재료(metadata 우선, 없으면 RDS)를 묶는다.
// target endpoint 를 아직 모르면 nil 이다.
func prepareBundle(ev Evidence, o Options, cur *BlueGreenCollect) *BlueGreenCollect {
	bg := deploymentSeen(ev)
	if bg == nil {
		return nil
	}
	b := &BlueGreenCollect{DeploymentIdentifier: bg.DeploymentIdentifier}
	if cur != nil && cur.DeploymentIdentifier == bg.DeploymentIdentifier {
		*b = *cur
	}
	b.Source.WriterEndpoint = o.ClusterName + ".cluster-" + o.EndpointDomain
	b.Source.ReaderEndpoint = o.ClusterName + ".cluster-ro-" + o.EndpointDomain
	if bg.TargetWriterEndpoint != "" {
		b.Target.WriterEndpoint, b.Target.ReaderEndpoint, b.Target.Port = bg.TargetWriterEndpoint, bg.TargetReaderEndpoint, int32(bg.TargetPort)
	}
	if ev.Metadata != nil && ev.Metadata.Checked && ev.Metadata.Present && ev.Metadata.TargetEndpoint != "" {
		// 함수의 endpoint·port 를 우선한다. RDS deployment 의 target cluster endpoint 와 같은 cluster 인지 확인한다.
		if bg.TargetWriterEndpoint == "" || ev.Metadata.TargetEndpoint == bg.TargetWriterEndpoint {
			b.Target.WriterEndpoint = ev.Metadata.TargetEndpoint
			if b.Target.ReaderEndpoint == "" {
				b.Target.ReaderEndpoint = bg.TargetReaderEndpoint
			}
			b.Target.Port = int32(ev.Metadata.TargetPort)
		}
	}
	if b.Target.WriterEndpoint == "" || b.Target.Port == 0 {
		return nil
	}
	var members []string
	for _, in := range bg.TargetInstances {
		members = append(members, in.Identifier)
	}
	sort.Strings(members)
	b.Target.Members = members
	if ev.SourceStart != nil {
		b.Source.StartGeneration = ev.SourceStart.Number
	}
	if ev.Target != nil && ev.Target.Start != nil {
		b.Target.StartGeneration = ev.Target.Start.Number
	}
	return b
}

// metadataStatus 는 Fresh 한 metadata 상태다. 없으면 빈 값.
func metadataStatus(ev Evidence) (observation.SwitchStatus, observation.Lane, bool) {
	m := ev.Metadata
	if m == nil || !m.Checked || !m.Present {
		return "", "", false
	}
	return m.Status, m.From, true
}

// metadataUsable 은 어느 연결이든 함수를 지원하는지다. 둘 다 미지원이면 Suspect 경로다.
func metadataUsable(ev Evidence) bool {
	m := ev.Metadata
	if m == nil {
		return false
	}
	for _, s := range m.Support {
		if s == observation.SupportYes {
			return true
		}
	}
	return false
}

// targetWriterWritable 은 green writer 가 쓰기 개방됐다는 monitor 관측이다.
func targetWriterWritable(ev Evidence) bool {
	if ev.Target == nil || ev.Target.Current == nil || ev.Target.Current.Topology.Writer == "" {
		return false
	}
	h, ok := ev.TargetHealth[ev.Target.Current.Topology.Writer]
	return ok && h.Known && h.Reachable && !h.ReadOnly && !h.InRecovery
}

// blueWriterLocked 는 source writer 가 읽기 전용으로 잠긴 순간을 봤는지다.
func blueWriterLocked(ev Evidence) bool {
	if ev.WriterState != WriterPresent {
		return false
	}
	h, ok := ev.Health[ev.Writer]
	return ok && h.Known && ((h.Reachable && h.ReadOnly) || h.BecameReadOnly)
}

// blueWriterWritable 은 source writer 가 다시 쓰기 가능한지다(Suspect 취소).
func blueWriterWritable(ev Evidence) bool {
	if ev.WriterState != WriterPresent {
		return false
	}
	h, ok := ev.Health[ev.Writer]
	return ok && h.Known && h.Reachable && !h.ReadOnly && !h.InRecovery
}

// targetIPs 는 target current generation 에서 역할별 게시 host(IP) 를 고른다. resolve 되지 않은 member 는 뺀다.
// writer 는 target writer 의 IP 하나, reader 는 target reader 들의 IP(이름순). reader 가 없으면 writer IP fallback.
func targetIPs(ev Evidence) (map[Role][]string, int32, bool) {
	if ev.Target == nil || ev.Target.Current == nil {
		return nil, 0, false
	}
	g := ev.Target.Current
	ip := func(id string) string {
		host := g.Topology.Endpoints[id]
		if m, ok := g.MemberIPs[host]; ok {
			return m.Address
		}
		return ""
	}
	out := map[Role][]string{}
	if g.Topology.Writer == "" {
		return nil, 0, false
	}
	w := ip(g.Topology.Writer)
	if w == "" {
		return nil, 0, false
	}
	out[RoleWriter] = []string{w}
	for _, r := range g.Topology.Readers {
		if a := ip(r); a != "" {
			out[RoleReader] = append(out[RoleReader], a)
		}
	}
	if len(out[RoleReader]) == 0 {
		out[RoleReader] = []string{w}
	}
	return out, int32(g.Topology.Port), true
}

// switchMode 는 한방·두방 표다.
func switchMode(o Options, greenWritable bool) Mode {
	switch {
	case greenWritable && o.DropBlueConnections:
		return ModeReloadKill
	case greenWritable:
		return ModeReload
	case o.SuspendBlueWriteConnections && o.DropBlueConnections:
		return ModePauseReloadKillResume
	case o.SuspendBlueWriteConnections:
		return ModePauseReloadResume
	case o.DropBlueConnections:
		return ModeReloadKill
	}
	return ModeReload
}

// canonicalHandover 는 2차 점프의 인계 증거다. target 역할별로 source 표준 이름을 고른다.
//
//	source 성공 current generation 이 있음 AND target current generation 에 member 와 IP 가 있음
//	AND 그 IP 와 유일하게 일치하는 source 이름이 있음 AND 이름 좌표·IP 좌표가 모두 그 target 신원에 도달
func canonicalHandover(ev Evidence, probes map[observation.ProbeKey]observation.Probe, window func(observation.Probe) bool) (map[Role][]string, bool) {
	if ev.SourceCurrent == nil || ev.SourceCurrent.MemberIPs == nil || ev.Target == nil || ev.Target.Current == nil {
		return nil, false
	}
	src, tgt := ev.SourceCurrent, ev.Target.Current
	sourceByIP := map[string][]string{}
	for id, host := range src.Topology.Endpoints {
		if m, ok := src.MemberIPs[host]; ok && m.Address != "" {
			sourceByIP[m.Address] = append(sourceByIP[m.Address], id)
		}
	}
	reaches := func(key observation.ProbeKey, identity string) bool {
		p, ok := probes[key]
		return ok && window(p) && p.Last.Reachable && p.Last.Identity == identity
	}
	nameFor := func(tid string) (string, bool) {
		ip := ""
		if m, ok := tgt.MemberIPs[tgt.Topology.Endpoints[tid]]; ok {
			ip = m.Address
		}
		if ip == "" {
			return "", false
		}
		ids := sourceByIP[ip]
		if len(ids) != 1 {
			return "", false
		}
		host := src.Topology.Endpoints[ids[0]]
		nameKey := observation.ProbeKey{Lane: observation.LaneSource, Member: ids[0], Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: host}}
		ipKey := observation.ProbeKey{Lane: observation.LaneTarget, Member: tid, Coordinate: observation.Coordinate{Kind: observation.CoordinateIP, Address: ip}}
		if !reaches(nameKey, tid) || !reaches(ipKey, tid) {
			return "", false
		}
		return host, true
	}
	out := map[Role][]string{}
	if tgt.Topology.Writer == "" {
		return nil, false
	}
	w, ok := nameFor(tgt.Topology.Writer)
	if !ok {
		return nil, false
	}
	out[RoleWriter] = []string{w}
	for _, r := range tgt.Topology.Readers {
		if h, ok := nameFor(r); ok {
			out[RoleReader] = append(out[RoleReader], h)
		}
	}
	sort.Strings(out[RoleReader])
	if len(out[RoleReader]) == 0 {
		out[RoleReader] = []string{w}
	}
	return out, true
}

// bgOpen 은 준비 모드에서 전환 입구를 연다. 없으면 nil.
func bgOpen(ev Evidence, s Snapshot, bundle *BlueGreenCollect) *Cursor {
	if bundle == nil || ev.Target == nil {
		return nil
	}
	base := &Cursor{Transition: TransitionBlueGreen, Step: StepStarted, Since: s.Now, OpenedAt: s.Now,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: bundle.DeploymentIdentifier, TargetWriterEndpoint: bundle.Target.WriterEndpoint,
			TargetReaderEndpoint: bundle.Target.ReaderEndpoint, TargetPort: bundle.Target.Port, TargetReaders: bundle.Target.Members,
			TargetIPPublished: map[Role]Receipt{}, Published: map[Role]Receipt{}}}
	if ev.SourceStart != nil {
		base.BlueGreen.SourceStartGeneration = ev.SourceStart.Number
		base.BlueGreen.SourceStartMemberIPs = map[string]string{}
		for host, m := range ev.SourceStart.MemberIPs {
			base.BlueGreen.SourceStartMemberIPs[host] = m.Address
		}
	}
	if st, from, ok := metadataStatus(ev); ok {
		switch st {
		case observation.SwitchInitiated:
			base.Phase, base.BlueGreen.Basis = PhaseConfirm, "metadata:"+string(st)+"@"+string(from)
			return base
		case observation.SwitchInProgress, observation.SwitchInPostProcessing:
			base.Phase, base.BlueGreen.Basis = PhaseConfirm, "metadata:"+string(st)+"@"+string(from)
			return base // 다음 tick 이 Switch 로 간다(한 tick 한 단계)
		}
		return nil
	}
	if metadataUsable(ev) {
		return nil // 함수가 있으면 Confirm 만. 의심 경로를 쓰지 않는다
	}
	if blueWriterLocked(ev) {
		base.Phase, base.BlueGreen.Basis = PhaseSuspect, "monitor:blue-writer-read-only"
		return base
	}
	if targetWriterWritable(ev) {
		base.Phase, base.BlueGreen.Basis = PhaseSuspect, "monitor:green-writer-writable"
		return base
	}
	return nil
}

// bgScenario 는 활성 Blue/Green cursor 를 한 단계 전진시킨다.
func bgScenario(ev Evidence, o Options, s Snapshot, d *Decision, fresh func(observation.Probe) bool) *Cursor {
	c := cloneCursor(s.Transition)
	b := c.BlueGreen
	expired := s.Now.Sub(c.OpenedAt) >= o.SwitchTimeout
	st, from, hasMeta := metadataStatus(ev)
	failed := hasMeta && from == observation.LaneTarget && st == observation.SwitchFailed

	// 실패·취소 경로
	if failed || (c.Phase == PhaseConfirm && deploymentAbsent(ev)) || (c.Phase == PhaseSuspect && blueWriterWritable(ev) && !targetWriterWritable(ev)) {
		return bgAbort(ev, o, s, d, c, ExitFailed)
	}

	switch c.Phase {
	case PhaseConfirm, PhaseSuspect:
		if expired {
			return bgAbort(ev, o, s, d, c, ExitTimeout)
		}
		proceed := false
		if c.Phase == PhaseConfirm {
			proceed = hasMeta && (st == observation.SwitchInProgress || st == observation.SwitchInPostProcessing)
		} else {
			rds := deploymentSeen(ev)
			rdsConfirms := rds != nil && ev.RDSSuccess.StartedAt.After(c.Since) && rds.Status == observation.DeploymentSwitchoverInProgress
			if !rdsConfirms && d.RefreshRDS.IsZero() {
				d.RefreshRDS = c.Since
			}
			proceed = rdsConfirms || targetWriterWritable(ev)
		}
		if !proceed {
			return c
		}
		return bgSwitch(ev, o, s, d, c)
	case PhaseSwitch:
		if c.Step == StepStarted {
			replay(d, b.TargetIPPublished)
			if converged(ev, RoleWriter, b.TargetIPPublished[RoleWriter].ContractVersion, b.TargetIPPublished[RoleWriter].Generation) {
				markConverged(b.TargetIPPublished, RoleWriter)
				c.Step, c.Since = StepDone, s.Now
			}
			if expired {
				c.Exit = ExitTimeout
				bgEnsureResume(s, d, c)
			}
			return c
		}
		// Switch/Done
		replay(d, b.TargetIPPublished)
		bgRefreshTargetIPs(ev, o, s, d, c)
		if expired && c.Exit == "" {
			c.Exit = ExitTimeout
			bgEnsureResume(s, d, c) // RESUME 의무를 먼저. reader 의 target-IP Desired 는 위에서 재생했다
			return c
		}
		if b.OneShot {
			return bgTrySettle(ev, o, s, d, c, fresh)
		}
		resumeNow := targetWriterWritable(ev) || (hasMeta && from == observation.LaneTarget && st == observation.SwitchInPostProcessing) || s.Now.Sub(c.Since) >= o.SwitchResumeTimeout
		if !resumeNow {
			replay(d, b.TargetIPPublished)
			return c
		}
		return bgResume(s, d, c)
	case PhaseResume:
		if c.Step == StepStarted {
			replay(d, b.TargetIPPublished)
			w := b.Published[RoleWriter]
			d.Publish[RoleWriter] = receiptPublication(w)
			wOK := converged(ev, RoleWriter, w.ContractVersion, w.Generation)
			rOK := converged(ev, RoleReader, b.TargetIPPublished[RoleReader].ContractVersion, b.TargetIPPublished[RoleReader].Generation)
			if wOK {
				markConverged(b.Published, RoleWriter)
			}
			if rOK {
				markConverged(b.TargetIPPublished, RoleReader)
			}
			if wOK && rOK {
				c.Step, c.Since = StepDone, s.Now
			}
			if expired && c.Exit == "" {
				c.Exit = ExitTimeout
			}
			return c
		}
		bgRefreshTargetIPs(ev, o, s, d, c)
		if expired && c.Exit == "" {
			c.Exit = ExitTimeout
		}
		return bgTrySettle(ev, o, s, d, c, fresh)
	case PhaseSettle:
		if c.Step == StepStarted {
			replay(d, b.Published)
			wOK := converged(ev, RoleWriter, b.Published[RoleWriter].ContractVersion, b.Published[RoleWriter].Generation)
			rOK := converged(ev, RoleReader, b.Published[RoleReader].ContractVersion, b.Published[RoleReader].Generation)
			completed := hasMeta && st == observation.SwitchCompleted
			if rds := deploymentSeen(ev); !completed && rds != nil && ev.RDSSuccess.StartedAt.After(c.Since) {
				completed = rds.Status == observation.DeploymentSwitchoverCompleted
				if !completed {
					d.RefreshRDS = ev.RDSSuccess.StartedAt // 방금 본 회차보다 뒤에 시작한 결과
				}
			} else if !completed && d.RefreshRDS.IsZero() {
				d.RefreshRDS = c.Since
			}
			durable := publishedMatches(ev, RoleWriter, b.Published[RoleWriter]) && publishedMatches(ev, RoleReader, b.Published[RoleReader])
			if (wOK && rOK && (completed || deploymentAbsent(ev))) || (expired && durable) {
				if wOK {
					markConverged(b.Published, RoleWriter)
				}
				if rOK {
					markConverged(b.Published, RoleReader)
				}
				c.Step, c.Since, c.EndedAt = StepDone, s.Now, s.Now
				if expired && !(wOK && rOK) {
					c.Exit = ExitTimeout
				}
			}
		}
		return c
	}
	return c
}

// bgSwitch 는 Switch/Started 를 연다: target IP + TLS require 게시, 한방·두방 결정.
func bgSwitch(ev Evidence, o Options, s Snapshot, d *Decision, c *Cursor) *Cursor {
	ips, port, ok := targetIPs(ev)
	if !ok {
		return c // 좌표 근거 부족: 머문다
	}
	mode := switchMode(o, targetWriterWritable(ev))
	b := c.BlueGreen
	b.OneShot = !mode.Pauses()
	b.ResumeObligation = mode.Pauses()
	for _, role := range Roles {
		m := mode
		if role == RoleReader && mode.Pauses() {
			// reader 는 PAUSE 하지 않는다(정상 읽기까지 멈춘다). 같은 drop 정책만 적용한다.
			m = ModeReload
			if o.DropBlueConnections {
				m = ModeReloadKill
			}
		}
		rec := Receipt{ContractVersion: s.ContractVersion, Generation: nextGeneration(ev.Published[role]), Hosts: ips[role], Port: port, Mode: m, ServerTLSMode: tlsRequire}
		b.TargetIPPublished[role] = rec
		d.Publish[role] = receiptPublication(rec)
	}
	c.Phase, c.Step, c.Since = PhaseSwitch, StepStarted, s.Now
	return c
}

// bgResume 은 Resume/Started 를 연다: writer 에 resume 세대 게시. reader 는 기존 target-IP 게시를 확인한다.
func bgResume(s Snapshot, d *Decision, c *Cursor) *Cursor {
	b := c.BlueGreen
	w := b.TargetIPPublished[RoleWriter]
	rec := Receipt{ContractVersion: s.ContractVersion, Generation: w.Generation + 1, Hosts: w.Hosts, Port: w.Port, Mode: ModeResume, ServerTLSMode: w.ServerTLSMode}
	b.Published[RoleWriter] = rec
	b.ResumeObligation = false
	d.Publish[RoleWriter] = receiptPublication(rec)
	d.Publish[RoleReader] = receiptPublication(b.TargetIPPublished[RoleReader])
	c.Phase, c.Step, c.Since = PhaseResume, StepStarted, s.Now
	return c
}

// bgEnsureResume 은 PAUSE 가능성이 있으면 RESUME 을 먼저 내구 게시한다(만료·실패 안전 경로).
func bgEnsureResume(s Snapshot, d *Decision, c *Cursor) {
	b := c.BlueGreen
	if !b.ResumeObligation {
		return
	}
	w := b.TargetIPPublished[RoleWriter]
	rec := Receipt{ContractVersion: s.ContractVersion, Generation: w.Generation + 1, Hosts: w.Hosts, Port: w.Port, Mode: ModeResume, ServerTLSMode: w.ServerTLSMode}
	b.Published[RoleWriter] = rec
	b.ResumeObligation = false
	d.Publish[RoleWriter] = receiptPublication(rec)
}

// bgRefreshTargetIPs 는 source 인계를 기다리는 동안 target current generation 의 IP 가 바뀌면 새 Receipt 로 다시 게시한다. PAUSE 없이.
func bgRefreshTargetIPs(ev Evidence, o Options, s Snapshot, d *Decision, c *Cursor) {
	ips, port, ok := targetIPs(ev)
	if !ok {
		return
	}
	b := c.BlueGreen
	for _, role := range Roles {
		cur := b.TargetIPPublished[role]
		if sameHosts(cur.Hosts, ips[role]) && cur.Port == port {
			continue
		}
		m := ModeReload
		if o.DropBlueConnections {
			m = ModeReloadKill
		}
		gen := cur.Generation + 1
		if p, ok := b.Published[role]; ok && p.Generation >= gen {
			gen = p.Generation + 1
		}
		rec := Receipt{ContractVersion: s.ContractVersion, Generation: gen, Hosts: ips[role], Port: port, Mode: m, ServerTLSMode: tlsRequire}
		b.TargetIPPublished[role] = rec
		d.Publish[role] = receiptPublication(rec)
	}
}

// bgTrySettle 은 Settle/Started 의 선행 조건과 인계 증거를 확인하고 표준 이름·사용자 TLS 를 게시한다.
func bgTrySettle(ev Evidence, o Options, s Snapshot, d *Decision, c *Cursor, fresh func(observation.Probe) bool) *Cursor {
	b := c.BlueGreen
	// 역할별 마지막 게시 경계: 가장 최근 Receipt(target 갱신·resume 중 늦은 것)에 Ack 가 수렴했는가. 수렴을 여기서 기록한다.
	boundary := func(role Role) bool {
		lr := latestReceipt(b, role)
		if lr.Generation == 0 {
			return false
		}
		if c.Exit == ExitTimeout {
			return publishedMatches(ev, role, lr)
		}
		if lr.ConvergedGeneration != lr.Generation && converged(ev, role, lr.ContractVersion, lr.Generation) {
			lr.ConvergedGeneration = lr.Generation
			if p, ok := b.Published[role]; ok && p.Generation == lr.Generation {
				b.Published[role] = lr
			} else {
				b.TargetIPPublished[role] = lr
			}
		}
		return lr.ConvergedGeneration == lr.Generation
	}
	writerBoundary, readerBoundary := boundary(RoleWriter), boundary(RoleReader)
	if !writerBoundary || !readerBoundary {
		replayLatest(d, b)
		return c
	}
	names, ok := canonicalHandover(ev, s.Probes, fresh)
	if !ok || !ev.DiscoveryLive {
		replayLatest(d, b)
		return c
	}
	for _, role := range Roles {
		prev := latestReceipt(b, role)
		rec := Receipt{ContractVersion: s.ContractVersion, Generation: prev.Generation + 1, Hosts: names[role], Port: int32(ev.SourceCurrent.Topology.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
		b.Published[role] = rec
		d.Publish[role] = receiptPublication(rec)
	}
	c.Phase, c.Step, c.Since = PhaseSettle, StepStarted, s.Now
	return c
}

// bgAbort 는 실패·취소 경로다. 게시한 것이 없으면 blue 유지 + 사용자 TLS 게시 뒤 종료, target IP 를 게시했으면 RESUME 먼저, 그 뒤 blue 주소·사용자 TLS 게시.
func bgAbort(ev Evidence, o Options, s Snapshot, d *Decision, c *Cursor, exit Exit) *Cursor {
	b := c.BlueGreen
	if len(b.TargetIPPublished) > 0 {
		if b.ResumeObligation {
			bgEnsureResume(s, d, c)
			return c // RESUME 을 먼저 내구화한다. 다음 tick 이 blue 게시로 닫는다
		}
		// blue 주소 + 사용자 TLS. blue 가 읽기 전용이어도 게시한다.
		blue := blueHosts(ev, o)
		if blue == nil {
			return c
		}
		for _, role := range Roles {
			prev := latestReceipt(b, role)
			rec := Receipt{ContractVersion: s.ContractVersion, Generation: prev.Generation + 1, Hosts: blue[role], Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
			b.Published[role] = rec
			d.Publish[role] = receiptPublication(rec)
		}
		c.Exit, c.EndedAt, c.Since = exit, s.Now, s.Now
		return c
	}
	// host 게시 없음: 사용자 TLS 값으로 현재 host 를 다시 게시(Generation 0 → 내용이 다를 때만 새 세대)
	for _, role := range Roles {
		if cur := ev.Published[role]; cur != nil && !cur.Broken {
			d.Publish[role] = Publication{ContractVersion: s.ContractVersion, Hosts: cur.Hosts, Port: cur.Port, Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
		}
	}
	c.Exit, c.EndedAt, c.Since = exit, s.Now, s.Now
	return c
}

// blueHosts 는 되돌릴 blue 주소다: source 현재 topology 의 표준 이름. 없으면 start generation 의 이름.
func blueHosts(ev Evidence, o Options) map[Role][]string {
	g := ev.SourceCurrent
	if g == nil || g.Topology.Writer == "" {
		g = ev.SourceStart
	}
	if g == nil || g.Topology.Writer == "" {
		return nil
	}
	w := g.Topology.Endpoints[g.Topology.Writer]
	if w == "" {
		return nil
	}
	out := map[Role][]string{RoleWriter: {w}}
	for _, r := range g.Topology.Readers {
		if h := g.Topology.Endpoints[r]; h != "" {
			out[RoleReader] = append(out[RoleReader], h)
		}
	}
	sort.Strings(out[RoleReader])
	if len(out[RoleReader]) == 0 {
		out[RoleReader] = []string{w}
	}
	return out
}

func replay(d *Decision, recs map[Role]Receipt) {
	for role, r := range recs {
		d.Publish[role] = receiptPublication(r)
	}
}

func markConverged(recs map[Role]Receipt, role Role) {
	r := recs[role]
	r.ConvergedGeneration = r.Generation
	recs[role] = r
}

// latestReceipt 는 역할의 가장 최근 Receipt 다. Published 와 TargetIPPublished 중 generation 이 큰 쪽(target 갱신이 resume 뒤에 올 수 있다).
func latestReceipt(b *BlueGreenPayload, role Role) Receipt {
	p, hasP := b.Published[role]
	t, hasT := b.TargetIPPublished[role]
	switch {
	case hasP && hasT:
		if t.Generation > p.Generation {
			return t
		}
		return p
	case hasP:
		return p
	default:
		return t
	}
}

// replayLatest 는 역할마다 가장 최근 Receipt 를 재생한다.
func replayLatest(d *Decision, b *BlueGreenPayload) {
	for _, role := range Roles {
		if _, ok := b.TargetIPPublished[role]; !ok {
			if _, ok := b.Published[role]; !ok {
				continue
			}
		}
		d.Publish[role] = receiptPublication(latestReceipt(b, role))
	}
}

// publishedMatches 는 실제 현행 key 가 Receipt 와 같은 내용(host·port·mode·generation)으로 내구 게시됐는지다.
func publishedMatches(ev Evidence, role Role, r Receipt) bool {
	p := ev.Published[role]
	return p != nil && !p.Broken && p.Generation == r.Generation && sameHosts(p.Hosts, r.Hosts) && p.Port == r.Port && p.Mode == r.Mode
}
