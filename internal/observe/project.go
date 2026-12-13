package observe

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe/pg"
)

// Project 는 plan 과 두 lane 의 discovery 값으로 monitor 좌표 집합을 만든다. 순수 함수다.
// generation 이 최신인지는 보지 않는다 — 그 판단은 control 이 시간 창으로 한다.
func Project(plan observation.ObservationPlan, source, target *observation.Discovery, now time.Time) map[observation.ProbeKey]pg.Subscription {
	out := map[observation.ProbeKey]pg.Subscription{}
	if source == nil || source.Current == nil {
		return out
	}
	cur := source.Current
	add := func(member, address string, port int) {
		if member == "" || address == "" {
			return
		}
		key := observation.ProbeKey{
			Lane:       observation.LaneSource,
			Member:     member,
			Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: address},
		}
		out[key] = pg.Subscription{
			Key:              key,
			ExpectedIdentity: member,
			Target: pg.DialTarget{Host: address, Port: port, Database: plan.Database, SSLMode: plan.SSLMode,
				Username: plan.Credentials.Username, Password: plan.Credentials.Password},
			Every: plan.Monitor.Every,
		}
	}
	for _, r := range cur.Topology.Rows {
		add(r.ServerID, cur.Topology.Endpoints[r.ServerID], cur.Topology.Port)
	}
	for id, m := range source.Missing {
		if missingExpired(plan.Monitor, m, now) {
			continue
		}
		add(id, endpointFor(source, plan.Source.EndpointDomain, id), cur.Topology.Port)
	}
	return out
}

// missingExpired 는 사라진 member 의 monitor 를 끌 때인지다. 횟수와 시간을 둘 다 넘겨야 끈다.
func missingExpired(p observation.MonitorPolicy, m observation.Missing, now time.Time) bool {
	return m.Count >= p.MissingThreshold && now.Sub(m.Since) >= p.MissingAfter
}

// endpointFor 는 목록에서 사라진 member 의 주소다. Start 의 같은 이름 endpoint 가 있으면 그것,
// 없으면 EndpointDomain 으로 만든다. 둘 다 없으면 빈 문자열이라 좌표가 생기지 않는다.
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
