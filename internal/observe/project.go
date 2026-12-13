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
	p := projector{plan: plan, now: now, out: map[observation.ProbeKey]pg.Subscription{}}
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
		p.settleNames(source, target)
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
		Target: pg.DialTarget{Host: address, Port: port, Database: p.plan.Database, SSLMode: coordinateSSLMode(kind, p.plan.SSLMode),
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
func (p *projector) settleNames(source, target *observation.Discovery) {
	if source == nil || source.Current == nil || target == nil || target.Current == nil {
		return
	}
	targetByIP := map[string][]string{}
	for member, host := range target.Current.Topology.Endpoints {
		if ip := target.Current.MemberIPs[host].Address; ip != "" {
			targetByIP[ip] = append(targetByIP[ip], member)
		}
	}
	src := source.Current
	sourceByIP := map[string]int{}
	for _, host := range src.Topology.Endpoints {
		if ip := src.MemberIPs[host].Address; ip != "" {
			sourceByIP[ip]++
		}
	}
	for member, host := range src.Topology.Endpoints {
		ip := src.MemberIPs[host].Address
		if ip == "" || len(targetByIP[ip]) != 1 || sourceByIP[ip] != 1 {
			continue
		}
		p.add(observation.LaneSource, member, observation.CoordinateName, host, src.Topology.Port, targetByIP[ip][0])
	}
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

// coordinateSSLMode 는 IP 좌표의 TLS mode 다. RDS 인증서에는 IP SAN 이 없어 verify-full 은 IP 직결에서 언제나
// 실패한다(5.11b·5.5 가 PgBouncer 쪽에서 같은 이유로 낮춘다). 그래서 IP 좌표만 verify-ca 로 낮춘다 — 인증서 체인은
// PGSSLROOTCERT(이미지의 RDS global bundle)로 계속 검증하고 hostname 대조만 뺀다. 신원은 TLS 가 아니라 질의한
// aurora_db_instance_identifier 와 ExpectedIdentity 의 대조가 확인한다. 이름 좌표는 사용자 값을 그대로 쓴다.
func coordinateSSLMode(kind observation.CoordinateKind, mode string) string {
	if kind == observation.CoordinateIP && mode == "verify-full" {
		return "verify-ca"
	}
	return mode
}
