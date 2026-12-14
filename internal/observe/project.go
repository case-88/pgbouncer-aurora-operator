package observe

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Project 는 plan 과 두 lane 의 discovery 값으로 monitor 좌표 집합을 만든다. 순수 함수다(§5.10 Phase 규칙).
// generation 이 최신인지는 보지 않는다 — 그 판단은 control 이 시간 창으로 한다(D-37).
// source·target 이나 그 안의 generation 이 nil 이면 그 분기의 좌표만 생략한다.
func Project(plan observation.ObservationPlan, source, target *observation.Discovery, now time.Time) map[observation.ProbeKey]pg.Subscription {
	p := projector{plan: plan, now: now, out: map[observation.ProbeKey]pg.Subscription{}, tls: plan.SSLMode}
	switch plan.Phase {
	case observation.PhasePrepare, observation.PhaseSwitch, observation.PhaseSettle:
		p.tls = BlueGreenSSLMode(plan.SSLMode)
	}
	var srcStart, tgtCurrent *observation.Generation
	if source != nil {
		srcStart = source.Start
	}
	if target != nil {
		tgtCurrent = target.Current
	}
	targetCoords := func() {
		p.names(observation.LaneTarget, target, p.targetDomain(), false)
		p.ips(observation.LaneTarget, tgtCurrent)
	}
	switch plan.Phase {
	case observation.PhasePrepare:
		p.names(observation.LaneSource, source, plan.Source.EndpointDomain, true)
		p.ips(observation.LaneSource, srcStart)
		targetCoords()
	case observation.PhaseSwitch:
		// 이 구간에서 source 표준 이름은 곧 green 을 가리킨다. 원본을 겨누는 방법은 Start 에 붙든 blue IP 뿐이다.
		p.ips(observation.LaneSource, srcStart)
		targetCoords()
	case observation.PhaseSettle:
		// target lane 이 신선하지 않으면 control 이 SettleViaSource 를 켠다. 그때 target current 는 없거나(재시작 뒤
		// slot 에는 Start 만 있다) 낡아 이름 교체 전 신원을 기대할 수 있으므로 source current 로 좌표를 만든다(D-128).
		if plan.SettleViaSource {
			p.settleViaSource(source)
		} else {
			p.settleNames(source, target)
		}
		targetCoords()
	default:
		p.names(observation.LaneSource, source, plan.Source.EndpointDomain, true)
	}
	return p.out
}

type projector struct {
	plan observation.ObservationPlan
	now  time.Time
	out  map[observation.ProbeKey]pg.Subscription
	tls  string // 이 plan 의 monitor TLS mode. Blue/Green 구간이면 BlueGreenSSLMode 로 내린 값
}

func (p *projector) targetDomain() string {
	if p.plan.Target != nil {
		return p.plan.Target.EndpointDomain
	}
	return ""
}

func (p *projector) add(lane observation.Lane, member string, kind observation.CoordinateKind, address string, port int, identity string) {
	if address == "" || identity == "" {
		return
	}
	key := observation.ProbeKey{Lane: lane, Member: member, Coordinate: observation.Coordinate{Kind: kind, Address: address}}
	p.out[key] = pg.Subscription{
		Key:              key,
		ExpectedIdentity: identity,
		Target: pg.DialTarget{Host: address, Port: port, Database: p.plan.Database, SSLMode: p.tls,
			Username: p.plan.Credentials.Username, Password: p.plan.Credentials.Password},
		Every: p.plan.Monitor.Every,
	}
}

// names 는 Current 의 이름 좌표다. keepMissing 이면 게이트 안의 사라진 member 도 넣는다.
func (p *projector) names(lane observation.Lane, d *observation.Discovery, domain string, keepMissing bool) {
	if d == nil || d.Current == nil {
		return
	}
	cur := d.Current
	for _, r := range cur.Topology.Rows {
		p.add(lane, r.ServerID, observation.CoordinateName, cur.Topology.Endpoints[r.ServerID], cur.Topology.Port, r.ServerID)
	}
	if !keepMissing {
		return
	}
	for id, m := range d.Missing {
		if missingExpired(p.plan.Monitor, m, p.now) {
			continue
		}
		p.add(lane, id, observation.CoordinateName, endpointFor(d, domain, id), cur.Topology.Port, id)
	}
}

// ips 는 generation g 의 IP 좌표다.
func (p *projector) ips(lane observation.Lane, g *observation.Generation) {
	if g == nil {
		return
	}
	for member, host := range g.Topology.Endpoints {
		p.add(lane, member, observation.CoordinateIP, g.MemberIPs[host].Address, g.Topology.Port, member)
	}
}

// settleNames 는 source 이름 중 target member IP 와 양쪽 모두 유일하게 일치하는 것만 좌표로 만든다.
// ExpectedIdentity 는 target member 다 — 표준 이름이 green 에 닿았는지를 직접 확인하는 좌표다.
// 후보와 유일성은 source start 의 이름(표준 이름)으로만 센다. control 의 인계 증거 ④ 와 같은 기준이다(D-126·D-130) —
// green 임시 이름은 곧 사라지므로 좌표를 만들 이유가 없고, 같은 IP 의 임시 이름 행이 원래 이름의 유일성을 깨지 않는다.
func (p *projector) settleNames(source, target *observation.Discovery) {
	if source == nil || source.Current == nil || source.Start == nil || target == nil || target.Current == nil {
		return
	}
	canonical := startHosts(source.Start)
	targetByIP := map[string][]string{}
	for member, host := range target.Current.Topology.Endpoints {
		if ip := target.Current.MemberIPs[host].Address; ip != "" {
			targetByIP[ip] = append(targetByIP[ip], member)
		}
	}
	src := source.Current
	sourceByIP := map[string]int{}
	for _, host := range src.Topology.Endpoints {
		if !canonical[host] {
			continue
		}
		if ip := src.MemberIPs[host].Address; ip != "" {
			sourceByIP[ip]++
		}
	}
	for member, host := range src.Topology.Endpoints {
		ip := src.MemberIPs[host].Address
		if !canonical[host] || ip == "" || len(targetByIP[ip]) != 1 || sourceByIP[ip] != 1 {
			continue
		}
		p.add(observation.LaneSource, member, observation.CoordinateName, host, src.Topology.Port, targetByIP[ip][0])
	}
}

// settleViaSource 는 target lane 없이 인계할 때의 source 좌표다(D-128). source current 의 member 중 hostname 이 start 의
// 이름인 것마다 이름 좌표와 같은 회차 IP 좌표를 그 member 신원으로 만든다. 이름 교체가 끝나면 원래 이름은 green
// 인스턴스의 이름이므로, 두 좌표가 그 신원으로 답하면 표준 이름과 그 IP 가 같은 green 인스턴스에 닿는다. 이름 교체 전
// source current(blue)도 같은 이름을 가지므로 이 좌표만으로 인계하지 않는다 — control 이 전환 완료 근거를 따로 본다.
// target current 가 없어도 만든다.
func (p *projector) settleViaSource(source *observation.Discovery) {
	if source == nil || source.Current == nil || source.Start == nil {
		return
	}
	canonical := startHosts(source.Start)
	cur := source.Current
	for member, host := range cur.Topology.Endpoints {
		if !canonical[host] {
			continue
		}
		p.add(observation.LaneSource, member, observation.CoordinateName, host, cur.Topology.Port, member)
		p.add(observation.LaneSource, member, observation.CoordinateIP, cur.MemberIPs[host].Address, cur.Topology.Port, member)
	}
}

// startHosts 는 start generation 의 hostname 집합 — 이 전환의 표준 이름이다.
func startHosts(start *observation.Generation) map[string]bool {
	out := make(map[string]bool, len(start.Topology.Endpoints))
	for _, h := range start.Topology.Endpoints {
		out[h] = true
	}
	return out
}

// missingExpired 는 사라진 member 의 monitor 를 끌 때인지다. 횟수와 시간을 둘 다 넘겨야 끈다.
func missingExpired(p observation.MonitorPolicy, m observation.Missing, now time.Time) bool {
	return m.Count >= p.MissingThreshold && now.Sub(m.Since) >= p.MissingAfter
}

// endpointFor 는 목록에서 사라진 member 의 주소다. 같은 수명의 Start 에 그 이름의 endpoint 가 있으면 그것,
// 없으면 그 lane 의 EndpointDomain 으로 만든다. 둘 다 없으면 빈 문자열이라 좌표가 생기지 않는다.
func endpointFor(d *observation.Discovery, domain, id string) string {
	if d.Start != nil {
		if h := d.Start.Topology.Endpoints[id]; h != "" {
			return h
		}
	}
	if domain == "" {
		return ""
	}
	return id + "." + domain
}

// BlueGreenSSLMode 는 Blue/Green 관측(준비·전환·정리 구간의 monitor, 배포 ID 가 붙은 discovery lane, target 이 있는
// metadata)이 쓰는 TLS mode 다. verify-ca·verify-full 은 require 로 내린다. 그 구간에는 IP 직결(인증서에 IP SAN 이
// 없다)과 이름이 옮겨 가는 endpoint 가 섞여 인증서 대조가 전환 순간에 실패할 수 있다 — PgBouncer 쪽도 같은 구간에
// server_tls_sslmode 를 require 로 내린다(control.TLSRequire). 신원은 TLS 가 아니라 질의한
// aurora_db_instance_identifier 와 ExpectedIdentity 의 대조가 확인한다. require 보다 낮은 값은 올리지 않는다(D-125).
func BlueGreenSSLMode(mode string) string {
	if mode == "verify-ca" || mode == "verify-full" {
		return "require"
	}
	return mode
}
