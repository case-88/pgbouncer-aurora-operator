// §5.11 · internal/control · Evidence
//
// Snapshot 의 원자료를 한 tick 에 한 번 공통 의미로 읽는다. 시나리오는 Snapshot 을 직접 보지 않고 Evidence 만 받는다.
// 여기서는 Freshness·writer 권위·health gate·현재 게시·Contract 일치를 계산한다. 외부를 읽거나 쓰지 않는다.
package control

import (
	"sort"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// WriterState 는 SQL discovery 가 writer 를 어떻게 답했는지다.
type WriterState string

const (
	WriterUnknown    WriterState = "Unknown"    // 성공한 discovery 가 없다
	WriterPresent    WriterState = "Present"    // MASTER 행이 하나
	WriterUnresolved WriterState = "Unresolved" // 성공했지만 MASTER 행이 없다
	WriterConflict   WriterState = "Conflict"   // MASTER 행이 둘 이상
)

// MemberHealth 는 인스턴스 하나의 정제된 health 다. 좌표 여러 개를 한 번만 합친다.
type MemberHealth struct {
	// Known 은 Fresh 한 완료 결과가 하나라도 있는지다. 아니면 Unknown 이고 현재 상태를 유지한다.
	Known bool
	// Reachable 은 어느 좌표로든 Fresh 하게 도달했는지다.
	Reachable bool
	// ReadOnly·InRecovery 는 도달한 좌표의 마지막 값이다(writer 거부권).
	ReadOnly   bool
	InRecovery bool
	// Healthy 는 health gate 의 결론이다. 게시 목록 안에 있으면 unhealthy 조건 전까지 true, 밖이면 recovered 조건 뒤에만 true.
	Healthy bool
	// WritableEdge 는 60초 창에서 read-only → 쓰기 가능(또는 그 반대) 변화가 보였는지다(Blue/Green 감지).
	BecameReadOnly bool
	BecameWritable bool
}

// Evidence 는 한 tick 의 판단 근거다.
type Evidence struct {
	Now time.Time

	// source lane discovery
	Discovered    bool // Current generation 이 있다
	DiscoveryLive bool // 마지막 회차가 성공했다(새 전환을 열 수 있는 근거)
	WriterState   WriterState
	Writer        string
	Members       []string          // 정렬된 server_id
	Endpoints     map[string]string // server_id → host
	Port          int
	Missing       map[string]observation.Missing
	Health        map[string]MemberHealth // source lane, server_id 별

	// target lane (Blue/Green)
	Target        *observation.Discovery
	TargetHealth  map[string]MemberHealth
	SourceCurrent *observation.Generation
	SourceStart   *observation.Generation

	// Kubernetes
	KubernetesKnown  bool
	Published        map[Role]*PublishedFacts // 현행 Contract key 의 게시물. 없으면 nil
	RetainedKeys     map[Role][]int32         // 현행이 아닌 key
	ContractMismatch bool                     // serving Pod 중 현행 Contract 를 정확히 Ack 하지 않은 Pod 가 있다
	Serving          map[Role][]PodFacts
	SelfResumed      []string

	// RDS
	RDSSuccess *observation.RDSRound
	// metadata
	Metadata *observation.Metadata
}

// monitorWindow 는 monitor 결과를 Fresh 로 인정하는 최대 간격이다: 주기 + --postgres-timeout + 1초.
func monitorWindow(every, timeout time.Duration) time.Duration { return every + timeout + time.Second }

// refine 은 Evidence 를 한 번 만든다.
func refine(s Snapshot, monitorEvery time.Duration) Evidence {
	ev := Evidence{Now: s.Now, Health: map[string]MemberHealth{}, TargetHealth: map[string]MemberHealth{}, Endpoints: map[string]string{},
		Published: map[Role]*PublishedFacts{}, RetainedKeys: map[Role][]int32{}, Serving: map[Role][]PodFacts{}, Metadata: s.Metadata}
	window := monitorWindow(monitorEvery, s.Timing.PostgresTimeout)

	if src, ok := s.Discovery[observation.LaneSource]; ok {
		ev.Missing = src.Missing
		ev.SourceStart = src.Start
		if src.Current != nil {
			ev.Discovered = true
			ev.SourceCurrent = src.Current
			tp := src.Current.Topology
			ev.Port = tp.Port
			for _, r := range tp.Rows {
				ev.Members = append(ev.Members, r.ServerID)
			}
			sort.Strings(ev.Members)
			ev.Endpoints = tp.Endpoints
			switch tp.WriterCount {
			case 1:
				ev.WriterState, ev.Writer = WriterPresent, tp.Writer
			case 0:
				ev.WriterState = WriterUnresolved
			default:
				ev.WriterState = WriterConflict
			}
			ev.DiscoveryLive = src.LatestAttempt.Checked && src.LatestAttempt.Err == "" && !src.LatestAttempt.ObservedAt.Before(src.Current.ObservedAt)
		} else {
			ev.WriterState = WriterUnknown
		}
	} else {
		ev.WriterState = WriterUnknown
	}
	if tgt, ok := s.Discovery[observation.LaneTarget]; ok {
		t := tgt
		ev.Target = &t
	}

	// Kubernetes
	if s.Kubernetes != nil {
		ev.KubernetesKnown = true
		for role, rf := range s.Kubernetes.Roles {
			if rf.ConfigMap != nil {
				for v, pub := range rf.ConfigMap.Keys {
					if v == s.ContractVersion {
						p := pub
						ev.Published[role] = &p
					} else {
						ev.RetainedKeys[role] = append(ev.RetainedKeys[role], v)
					}
				}
				sort.Slice(ev.RetainedKeys[role], func(i, j int) bool { return ev.RetainedKeys[role][i] < ev.RetainedKeys[role][j] })
			}
			ev.Serving[role] = rf.Pods
			for _, p := range rf.Pods {
				// 다른 버전·깨진 Ack 는 계약 불일치(동결·cutover). Ack 없음은 아직 적용 전(PendingAck)이고 podReclaimTimeout 이 다룬다. D-38
				if p.AckState == AckVersion || p.AckState == AckBroken {
					ev.ContractMismatch = true
				}
				if p.AckState == AckOK && p.SelfResumed {
					ev.SelfResumed = append(ev.SelfResumed, p.Name)
				}
			}
		}
		sort.Strings(ev.SelfResumed)
	}

	// health: 좌표별 결과를 인스턴스로 한 번 합친다. "게시 목록 안" 은 현행 key 의 hosts 로 판단한다.
	published := map[string]bool{}
	for _, p := range ev.Published {
		if p == nil {
			continue
		}
		for _, h := range p.Hosts {
			published[h] = true
		}
	}
	byMember := map[observation.Lane]map[string][]observation.Probe{}
	for key, p := range s.Probes {
		if byMember[key.Lane] == nil {
			byMember[key.Lane] = map[string][]observation.Probe{}
		}
		byMember[key.Lane][key.Member] = append(byMember[key.Lane][key.Member], p)
	}
	for lane, members := range byMember {
		out := ev.Health
		if lane == observation.LaneTarget {
			out = ev.TargetHealth
		}
		for id, probes := range members {
			inList := false
			for _, p := range probes {
				if published[p.Key.Coordinate.Address] {
					inList = true
				}
			}
			out[id] = memberHealth(probes, inList, s.Now, window, s.Options)
		}
	}

	if s.RDS != nil && s.RDS.LastSuccess != nil {
		ev.RDSSuccess = s.RDS.LastSuccess
	}
	return ev
}

// memberHealth 는 인스턴스의 좌표 여러 개를 합친다. 어느 좌표로든 도달하면 Reachable. gate 는 좌표별로 판정해 OR(healthy)·AND(unhealthy) 한다.
func memberHealth(probes []observation.Probe, inList bool, now time.Time, window time.Duration, o Options) MemberHealth {
	h := MemberHealth{Healthy: inList}
	anyHealthy, allUnhealthy := false, true
	for _, p := range probes {
		fresh := p.Last != nil && !p.ObservedAt.Before(p.StartedAt) && now.Sub(p.ObservedAt) <= window
		if !fresh {
			// 진행 중인 새 회차라도 직전 완료 결과가 허용 간격 안이면 계속 쓴다.
			fresh = p.Last != nil && now.Sub(p.Last.ObservedAt) <= window
		}
		if !fresh {
			allUnhealthy = false // Unknown 은 unhealthy 판정에 쓰지 않는다
			continue
		}
		h.Known = true
		if p.Last.Reachable {
			h.Reachable = true
			h.ReadOnly, h.InRecovery = p.Last.ReadOnly, p.Last.InRecovery
		}
		unhealthy := !p.Level.Reachable && p.Level.Count >= o.UnhealthyThreshold && now.Sub(p.Level.Since) >= o.UnhealthyAfter
		recovered := p.Level.Reachable && p.Level.Count >= o.HealthyThreshold && now.Sub(p.Level.Since) >= o.HealthyAfter
		if inList {
			if !unhealthy {
				anyHealthy = true
			}
		} else if recovered {
			anyHealthy = true
		}
		if !unhealthy {
			allUnhealthy = false
		}
		// Edge: read-only 전이
		var prev *observation.ProbeResult
		for i := range p.Edges {
			e := &p.Edges[i]
			if prev != nil && prev.Reachable && e.Reachable {
				if !prev.ReadOnly && e.ReadOnly {
					h.BecameReadOnly = true
				}
				if prev.ReadOnly && !e.ReadOnly {
					h.BecameWritable = true
				}
			}
			prev = e
		}
	}
	if !h.Known {
		return h // 상태 유지
	}
	if inList {
		h.Healthy = !allUnhealthy || anyHealthy
	} else {
		h.Healthy = anyHealthy
	}
	return h
}

// converged 는 역할의 serving Pod 전체가 (Contract, generation) 을 Ack 했는지다. Pod 가 없으면 false 다.
func converged(ev Evidence, role Role, version int32, generation int64) bool {
	pods := ev.Serving[role]
	if len(pods) == 0 {
		return false
	}
	for _, p := range pods {
		if p.AckState != AckOK || p.AckGeneration != generation {
			return false
		}
	}
	_ = version
	return true
}

// ackedPods 는 현행 key 의 generation 에 수렴한 Pod 이름이다(report).
func ackedPods(ev Evidence, role Role) []string {
	pub := ev.Published[role]
	if pub == nil {
		return nil
	}
	var out []string
	for _, p := range ev.Serving[role] {
		if p.AckState == AckOK && p.AckGeneration == pub.Generation {
			out = append(out, p.Name)
		}
	}
	sort.Strings(out)
	return out
}

// hostOf 는 server_id 의 게시 host 다. endpointDomain 이 비어 있으면 빈 값이다.
func (ev Evidence) hostOf(id string) string { return ev.Endpoints[id] }

// healthy 는 source lane 인스턴스가 health gate 를 통과했는지다. Unknown 이면 현재 게시 안에 있을 때만 true.
func (ev Evidence) healthy(id string) bool {
	h, ok := ev.Health[id]
	if !ok {
		return false
	}
	return h.Healthy
}

// writerVeto 는 writer 후보가 Fresh 한 monitor 에서 읽기 전용·복구 중이라 게시를 거부해야 하는지다.
func (ev Evidence) writerVeto(id string) bool {
	h, ok := ev.Health[id]
	return ok && h.Known && h.Reachable && (h.ReadOnly || h.InRecovery)
}
