package control

import (
	"net/netip"
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// CoordinateHealth 는 좌표 하나의 Fresh 완료 결과를 정제한 값이다.
// MemberHealth 의 OR 요약과 별도로 보존해, 특정 이름·IP에 도달했다는 조건을 잃지 않는다.
type CoordinateHealth struct {
	// Address 는 실제 probe key 의 주소다. 현재 generation 의 주소와 비교한다.
	Address string
	// ExpectedIdentity 는 구독이 기대한 member, Identity 는 실제 응답한 member 다.
	ExpectedIdentity string
	Identity         string
	// Known 은 유효한 시간 안의 완료 결과가 있는지다. 실패한 완료 결과도 Known=true 다.
	Known bool
	// Reachable 은 그 완료 결과가 기대한 신원으로 도달했는지다.
	Reachable bool
}

// MemberHealth 는 인스턴스 하나의 정제된 health 다. 같은 인스턴스의 이름 좌표와 IP 좌표를 여기서 한 번만 합친다.
type MemberHealth struct {
	// Name·IP 는 현재 구독에 해당하는 좌표별 결과다. 없으면 Known=false 다.
	// 이름 복귀에서는 source.Name 과 target.IP 를 각각 검사한다.
	Name CoordinateHealth
	IP   CoordinateHealth
	// Known 은 Fresh 한 완료 결과가 하나라도 있는지다. false 면 Unknown 이고, 게시를 바꾸는 근거가 아니다.
	Known bool
	// Reachable 은 어느 좌표로든 Fresh 하게 도달했는지다.
	Reachable bool
	// ReadOnly·InRecovery 는 도달한 좌표가 답한 마지막 값이다. writer 거부권의 근거다.
	ReadOnly   bool
	InRecovery bool
	// Healthy 는 health gate 의 결론이다. 방향이 있다 —
	// 이미 게시 목록에 있는 이름은 unhealthy 가 확정될 때까지 true, 목록에 없는 이름은 recovered 가 확정된 뒤에만 true.
	Healthy bool
	// BecameReadOnly·BecameWritable 은 60초 Edge 창 안에서 쓰기 가능 여부가 바뀐 순간이 보였는지다.
	// Level 만 보면 방금 잠긴 writer 와 원래부터 reader 였던 인스턴스를 구분할 수 없다.
	BecameReadOnly bool
	BecameWritable bool
	// WritableFor·LockedFor 는 "지금 쓰기 상태가 끊기지 않고 이어졌다고 말할 수 있는 시간" 이다. 현재 좌표(이름·IP)
	// 중 기대한 신원으로 도달한 좌표마다 재고, 지금 상태(쓰기 가능 / 읽기 전용·복구 중)별로 가장 긴 값을 둔다.
	// 도달 실패는 어느 쪽의 근거도 아니다 — 그 동안은 쓰기 상태를 모르므로 구간을 끊는다. 최대값은 observation.EdgeWindow 다.
	// "어떤 상태가 일정 시간 이어졌다" 를 status 에 시각을 따로 남기지 않고 판정하는 재료다(§5.11b 7.1).
	WritableFor time.Duration
	LockedFor   time.Duration

	// failed·recovered 는 health gate 의 두 방향 조건이다. 그룹마다 "게시 목록 안/밖" 이 달라
	// Healthy 하나로는 그룹별 판정을 못 하므로 healthyIn 이 이 둘로 다시 계산한다.
	failed, recovered bool
	// ipFailed 는 IP 좌표 하나만의 unhealthy 확정이다. Blue/Green 이 이미 게시한 target IP 를 뺄 근거는 그 IP 좌표뿐이다 —
	// 이름 좌표는 DNS 지연 중 옛 blue 에 붙은 연결을 재사용해 실패할 수 있다(D-129).
	ipFailed bool
}

// Evidence 는 한 tick 의 판단 근거다. 시나리오·Agent 판단·gate·status 가 모두 이 값만 읽는다.
type Evidence struct {
	// Now 는 Snapshot.Now 그대로다. 시나리오가 시각을 따로 얻지 않게 여기 옮긴다.
	Now time.Time

	// ── source lane discovery
	// Discovered 는 성공한 회차의 Current generation 이 있는지다(과거 성공 포함).
	Discovered bool
	// DiscoveryLive 는 마지막 회차 자체가 성공했는지다. 새 전환을 여는 근거는 이쪽이다.
	// 과거 성공만으로 새 전환을 열지 않고, 기존 구성 유지에는 Discovered 를 쓴다.
	DiscoveryLive bool
	WriterState   WriterState
	// Writer 는 WriterState==WriterPresent 일 때의 server_id 다. 아니면 빈 값이다.
	Writer string
	// Members 는 정렬된 server_id 전체다. Endpoints 는 server_id → instance endpoint 이름이다.
	// endpointDomain 이 비면 Endpoints 가 비고, 그러면 게시할 host 를 만들 수 없다.
	Members   []string
	Endpoints map[string]string
	// Port 는 이 회차의 instance port 다.
	Port int
	// Missing 은 성공한 회차에서 사라진 인스턴스의 연속 부재 횟수와 최초 시각이다. 결론이 아니라 이력이다.
	Missing map[string]observation.Missing
	// Health 는 source lane 의 server_id 별 정제 결과다.
	Health map[string]MemberHealth
	// SourceCurrent·SourceStart 는 source lane 의 generation 이다. Blue/Green 의 좌표 비교에 쓴다.
	SourceCurrent *observation.Generation
	SourceStart   *observation.Generation
	// SourceDeployment 는 source lane 관측이 어느 Blue/Green 배포의 것인지다. 평상시에는 빈 값이다.
	SourceDeployment string
	// SourceCurrentFresh·TargetCurrentFresh 는 이름 인계에 쓸 live generation 의 자격이다.
	// refine 이 배포 신원과 D-80의 시간 간격을 확인한다. 시나리오는 시각 판정을 반복하지 않는다.
	SourceCurrentFresh bool
	TargetCurrentFresh bool

	// ── target lane (Blue/Green 일 때만)
	Target       *observation.Discovery
	TargetHealth map[string]MemberHealth

	// ── Kubernetes
	// KubernetesKnown 은 Snapshot.Kubernetes 가 있었는지다. false 면 gate 는 Closed 다.
	// 아래 그룹별 map 은 spec 이 정한 그룹만 담는다(D-91). runtime 이 label·owner 로 찾은 spec 밖 그룹(apply 가 지울
	// 정리 대상)은 불일치·게시·회수·gate 의 근거가 아니다 — 그 그룹 때문에 gate 가 닫히면 그 그룹의 정리도 막힌다.
	KubernetesKnown bool
	// Published 는 그룹별 현행 Contract key 의 게시물이다. 그 key 가 없으면 항목이 nil 이다.
	Published map[PgBouncerGroup]*PublishedFacts
	// RetainedKeys 는 그룹별로 남아 있는 현행 아닌 Contract 버전이다. 오름차순이다.
	RetainedKeys map[PgBouncerGroup][]int32
	// ContractMismatch 는 spec 그룹의 serving Pod 중 AckVersion·AckBroken 이 하나라도 있는지다.
	// AckAbsent 는 여기 들어가지 않는다. 그것은 새 Pod 의 정상 대기이고 회수가 다룬다.
	ContractMismatch bool
	// Serving 은 그룹별 serving Pod 다. GroupFacts.Pods 에서 Deleting=false 만 걸러 낸 것이다.
	// 수렴·회수·Ready 계산과 Agent 교체의 "옛 image Pod 가 남았는가" 가 모두 이 목록을 본다. 삭제 중(Terminating)인
	// Pod 는 넣지 않는다 — 도달할 수 없는 노드에 남은 종료 중 Pod 하나가 교체를 끝없이 붙들지 않게 한다(§5.11c 5.2).
	Serving map[PgBouncerGroup][]PodFacts
	// SelfResumed 는 Ack 에 selfResumed=true 를 남긴 Pod 이름이다(정렬).
	SelfResumed []string
	// SettingsChanged 는 그룹별로 "게시할 내용의 설정 부분이 바뀌었나" 다.
	// refine 이 PublishedFacts.SettingsDigest 와 GroupFacts.SpecSettingsDigest 를 한 번 비교해 만든다.
	// 현행 key 가 없으면 비교할 대상이 없으므로 항목을 만들지 않는다(그때 번호는 1 이다).
	// 시나리오는 이 값으로만 설정 변경을 알 수 있다. 두 digest 문자열을 직접 비교하지 않는다.
	SettingsChanged map[PgBouncerGroup]bool
	// SpecServerTLS 는 그룹별 GroupFacts.SpecServerTLSMode 다. 게시 의도의 TLS 실효 값을 정할 때 쓴다.
	SpecServerTLS map[PgBouncerGroup]string
	// AgentConfigDrift 는 그룹별로 image 를 뺀 Agent 구성이 Deployment 와 다른지다.
	// DeploymentFacts.AgentConfigHash 와 GroupFacts.SpecAgentConfigHash 를 비교한다.
	// Deployment 가 없거나 두 요약 중 하나가 비어 있으면 항목을 만들지 않는다.
	AgentConfigDrift map[PgBouncerGroup]bool

	// ── zone 과 traffic 게이트
	// FirstSeen 은 Snapshot.FirstSeen 을 refine 이 그대로 옮긴 값이다. 쓰는 곳은 하나다 —
	// zone 을 쓴 그룹이 있는데 AZ 를 모르는 멤버가 보이면 Decision.RefreshRDS 의 하한을 그 멤버의 FirstSeen 으로 둔다(D-90).
	// 이 값은 CR status 에 저장하지 않는다. 저장하면 실제 관측과 갈리는 두 번째 사실이 생긴다.
	FirstSeen map[string]time.Time
	// MemberZones 는 멤버별 가용 영역 이름이다. key 는 server_id, 값은 AZ 이름(ap-northeast-2a)이다.
	// refine 이 마지막 성공 RDS inventory 의 Instance.AvailabilityZone 에서 채운다(D-87).
	// 그 이름이 가리키는 것과 지원하지 않는 경우는 §5.6이 정한다(D-88).
	// 항목이 없는 멤버는 AZ 를 아직 확인하지 못한 것이고, zone 을 쓴 그룹은 그 멤버를 자기 목록에 넣지 않는다.
	MemberZones map[string]string
	// Traffic 은 D-93을 적용하기 전 reader 그룹별 판정이다.
	Traffic map[PgBouncerGroup]bool
	// writer가 남은 추가 그룹은 다른 그룹이 모두 불통이어도 다시 열지 않는다.
	writerBlocked map[PgBouncerGroup]bool
	// unmatched 는 그룹 조건(zone·include·exclude)을 통과한 reader 가 확실히 없는 추가 그룹이다. 현행 목록의 host 가
	// 닿더라도 그 그룹이 받기로 한 reader 가 아니므로 Traffic 을 끈다.
	unmatched map[PgBouncerGroup]bool
	// readerRecovery 는 Snapshot.ReaderRecovery 그대로다.
	readerRecovery map[PgBouncerGroup]map[string]bool

	// ── RDS·metadata
	// RDSSuccess 는 마지막 성공 회차다. 없으면 nil 이고, "배포가 없다" 가 아니라 "이번 tick 에 RDS 사실을 쓸 수 없다" 다.
	RDSSuccess *observation.RDSRound
	// Metadata 는 Snapshot.Metadata 그대로다. Checked=false 면 전환 단계를 확정하지 못한 것이다.
	Metadata *observation.Metadata
	// MetadataFresh 는 metadata 주기 + PostgresTimeout + 1초 안의 정상 완료 결과인지다.
	// Present 는 별도 축이다. Fresh 하더라도 함수가 행을 반환하지 않을 수 있다.
	MetadataFresh bool
}

// Tick 은 시나리오와 Agent 판단이 받는 입력 전부다. 관측 cache 사본(Discovery·Probes·Metadata·RDS)은 들어 있지 않다.
// Decide 가 refine 뒤에 한 번 조립한다.
type Tick struct {
	// Now 는 이 tick 의 유일한 시각이다.
	Now time.Time
	// ContractVersion 은 이 Manager 의 현행 Contract 다.
	ContractVersion int32
	Options         Options
	Timing          Timing
	// Cursor 는 직전 tick 이 커밋한 cursor 다. 없으면 nil. 시나리오는 이것을 복사해 전진시킨다.
	Cursor *Cursor
	// Collect 는 직전 tick 이 커밋한 collect 다.
	Collect Collect
	// Evidence 는 이 tick 의 정제 결과다.
	Evidence Evidence
}

// freshWithin 은 관측 종류별 허용 간격이다. 주기 + PostgresTimeout + 1초.
func freshWithin(every time.Duration, tm Timing) time.Duration {
	return every + tm.PostgresTimeout + time.Second
}

// monitorEvery 는 이 tick 에 적용 중인 monitor 주기다(1단계).
func monitorEvery(s Snapshot) time.Duration {
	return monitorEveryFor(s.Transition, s.Collect.BlueGreen, s.Timing)
}

// refine 은 Snapshot 을 한 번 읽어 Evidence 를 만든다(§5.11 2단계). Snapshot 의 어떤 값도 고치지 않는다.
func refine(s Snapshot) Evidence {
	ev := Evidence{
		Now:            s.Now,
		FirstSeen:      s.FirstSeen,
		Metadata:       s.Metadata,
		readerRecovery: s.ReaderRecovery,
	}
	refineSource(s, &ev)
	refineKubernetes(s, &ev)
	refineHealth(s, &ev)
	refineTarget(s, &ev)
	refineRDS(s, &ev)
	refineTraffic(s, &ev)
	refineMetadata(s, &ev)
	return ev
}

func refineSource(s Snapshot, ev *Evidence) {
	ev.WriterState = WriterUnknown
	d, ok := s.Discovery[observation.LaneSource]
	if !ok {
		return
	}
	ev.Missing = d.Missing
	ev.SourceStart = d.Start
	ev.SourceDeployment = d.DeploymentIdentifier
	cur := d.Current
	if cur == nil {
		return
	}
	ev.SourceCurrent = cur
	ev.Discovered = true
	// 마지막 회차 자체가 성공했고(Current 가 그 회차다) 그 회차가 discovery 주기 안의 live 결과일 때만 새 전환을 열 자격이 있다.
	la := d.LatestAttempt
	ev.DiscoveryLive = cur.Source == observation.GenerationLive && la.Checked &&
		!cur.ObservedAt.Before(la.ObservedAt) &&
		s.Now.Sub(cur.ObservedAt) <= freshWithin(s.Timing.DiscoveryInterval, s.Timing)
	ev.SourceCurrentFresh = ev.DiscoveryLive && sameDeployment(s, d)
	top := cur.Topology
	switch {
	case top.WriterCount == 1 && top.Writer != "":
		ev.WriterState, ev.Writer = WriterPresent, top.Writer
	case top.WriterCount == 0:
		ev.WriterState = WriterUnresolved
	default:
		ev.WriterState = WriterConflict
	}
	members := make([]string, 0, len(top.Readers)+1)
	if top.Writer != "" {
		members = append(members, top.Writer)
	}
	members = append(members, top.Readers...)
	sort.Strings(members)
	ev.Members = dedupSorted(members)
	ev.Endpoints = top.Endpoints
	ev.Port = top.Port
}

func dedupSorted(s []string) []string {
	if len(s) < 2 {
		return s
	}
	out := s[:1]
	for _, v := range s[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

func refineKubernetes(s Snapshot, ev *Evidence) {
	k := s.Kubernetes
	if k == nil {
		return
	}
	ev.KubernetesKnown = true
	groups := specGroups(s.Options)
	n := len(groups)
	ev.Published = make(map[PgBouncerGroup]*PublishedFacts, n)
	ev.RetainedKeys = make(map[PgBouncerGroup][]int32, n)
	ev.Serving = make(map[PgBouncerGroup][]PodFacts, n)
	ev.SettingsChanged = make(map[PgBouncerGroup]bool, n)
	ev.SpecServerTLS = make(map[PgBouncerGroup]string, n)
	ev.AgentConfigDrift = make(map[PgBouncerGroup]bool, n)
	for _, g := range groups {
		gf, ok := k.Groups[g]
		if !ok {
			continue // 항목 없음은 "이번 tick 에 확인하지 않음" 이다. 없는 자원으로 읽지 않는다(§5.11 nil 과 빈 값)
		}
		ev.SpecServerTLS[g] = gf.SpecServerTLSMode
		if cm := gf.ConfigMap; cm != nil {
			ev.Published[g] = cm.Current
			if len(cm.Retained) > 0 {
				vs := make([]int32, 0, len(cm.Retained))
				for v := range cm.Retained {
					vs = append(vs, v)
				}
				sort.Slice(vs, func(i, j int) bool { return vs[i] < vs[j] })
				ev.RetainedKeys[g] = vs
			}
			if cur := cm.Current; cur != nil && !cur.Broken {
				ev.SettingsChanged[g] = cur.SettingsDigest != gf.SpecSettingsDigest
			}
		} else {
			ev.Published[g] = nil
		}
		if d := gf.Deployment; d != nil && d.AgentConfigHash != "" && gf.SpecAgentConfigHash != "" {
			ev.AgentConfigDrift[g] = d.AgentConfigHash != gf.SpecAgentConfigHash
		}
		serving := make([]PodFacts, 0, len(gf.Pods))
		for _, p := range gf.Pods {
			if p.Deleting {
				continue
			}
			serving = append(serving, p)
			switch p.AckState {
			case AckVersion, AckBroken:
				ev.ContractMismatch = true
			case AckOK:
				if p.SelfResumed {
					ev.SelfResumed = append(ev.SelfResumed, p.Name)
				}
			}
		}
		ev.Serving[g] = serving
	}
	sort.Strings(ev.SelfResumed)
}

// publishedHosts 는 reader·writer 그룹을 가리지 않은 현재 게시 host 집합이다. 방향 있는 health gate 의 기본 기준이다.
// 복구 임계값을 기다리는 host 는 그 그룹의 목록에서 세지 않는다.
func publishedHosts(ev *Evidence) map[string]bool {
	out := map[string]bool{}
	for g, p := range ev.Published {
		if p == nil || p.Broken {
			continue
		}
		pending := ev.readerRecovery[g]
		for _, h := range p.Hosts {
			if !pending[h] {
				out[h] = true
			}
		}
	}
	return out
}

// coordinate 는 probe 하나를 이 tick 의 허용 간격으로 정제한 결과와 health gate 재료다.
type coordinate struct {
	health CoordinateHealth
	last   *observation.ProbeResult
	level  observation.Level
	edges  []observation.ProbeResult
}

func classifyProbe(p observation.Probe, now time.Time, window time.Duration) coordinate {
	c := coordinate{health: CoordinateHealth{Address: p.Key.Coordinate.Address, ExpectedIdentity: p.ExpectedIdentity}}
	if p.Last == nil {
		return c // 미관측
	}
	if now.Sub(p.Last.ObservedAt) > window {
		return c // 낡음 또는 stall. 연속 실패로 세지 않는다
	}
	c.health.Known = true
	c.health.Identity = p.Last.Identity
	c.health.Reachable = p.Last.Reachable
	c.last = p.Last
	c.level = p.Level
	c.edges = p.Edges
	return c
}

func refineHealth(s Snapshot, ev *Evidence) {
	if len(ev.Members) == 0 {
		return
	}
	// source 의 IP 좌표는 전환 전 blue IP 다(prepare·switch 투영). Start 가 있으면 그 회차의 주소, 없으면 현재 회차의
	// 주소로 고른다. settle 투영의 source IP 좌표는 target lane 없이 인계할 때(SettleViaSource, D-128) source current 의
	// 주소에만 생기므로 그 구간에는 현재 회차의 주소로 고른다. 이 tick 의 probe 는 직전 tick 계획이 만든 것이고, 그
	// 계획의 구간은 직전 tick 이 커밋한 cursor·묶음에서 다시 계산된다.
	var ips map[string]observation.MemberIP
	switch {
	case ev.SourceStart != nil && planPhase(s.Transition, s.Collect.BlueGreen) != observation.PhaseSettle:
		ips = ev.SourceStart.MemberIPs
	case ev.SourceCurrent != nil:
		ips = ev.SourceCurrent.MemberIPs
	}
	ev.Health = laneHealth(s, observation.LaneSource, ev.Members, ev.Endpoints, ips, publishedHosts(ev))
}

// laneHealth 는 lane 하나의 member 별 정제 결과다. 이름 좌표는 endpoints[id], IP 좌표는 ips[그 이름] 과 맞는 probe 만
// 합친다 — 같은 member 의 옛 IP slot 이 남아 있어도 현재 좌표의 결과로 섞지 않는다.
func laneHealth(s Snapshot, lane observation.Lane, members []string, endpoints map[string]string,
	ips map[string]observation.MemberIP, inList map[string]bool) map[string]MemberHealth {
	window := freshWithin(monitorEvery(s), s.Timing)
	byMember := make(map[string][]observation.Probe, len(members))
	for k, p := range s.Probes {
		if k.Lane == lane {
			byMember[k.Member] = append(byMember[k.Member], p)
		}
	}
	o := s.Options
	out := make(map[string]MemberHealth, len(members))
	for _, id := range members {
		host := endpoints[id]
		var name, ip coordinate
		for _, p := range byMember[id] {
			switch p.Key.Coordinate.Kind {
			case observation.CoordinateName:
				if p.Key.Coordinate.Address == host {
					name = classifyProbe(p, s.Now, window)
				}
			case observation.CoordinateIP:
				if mip, ok := ips[host]; ok && mip.Address != "" && p.Key.Coordinate.Address == mip.Address {
					ip = classifyProbe(p, s.Now, window)
				}
			}
		}
		mh := MemberHealth{Name: name.health, IP: ip.health}
		mh.Known = name.health.Known || ip.health.Known
		for _, c := range []coordinate{name, ip} {
			if c.health.Known && c.health.Reachable && !mh.Reachable {
				mh.Reachable = true
				mh.ReadOnly, mh.InRecovery = c.last.ReadOnly, c.last.InRecovery
			}
		}
		mh.failed, mh.recovered = gateFlags(o, s.Now, name, ip)
		mh.ipFailed, _ = gateFlags(o, s.Now, ip)
		mh.BecameReadOnly, mh.BecameWritable = writableEdges(s.Probes, lane, id, s.Now)
		mh.WritableFor, mh.LockedFor = steadyRuns(s.Now, name, ip)
		mh.Healthy = healthyIn(mh, inList[host])
		out[id] = mh
	}
	return out
}

// steadyRuns 는 MemberHealth.WritableFor·LockedFor 다. 좌표마다 heldFor 를 재고 지금 상태별로 가장 긴 값을 고른다.
func steadyRuns(now time.Time, cs ...coordinate) (writableFor, lockedFor time.Duration) {
	for _, c := range cs {
		held := heldFor(c, now)
		if held <= 0 {
			continue
		}
		if c.last.ReadOnly || c.last.InRecovery {
			lockedFor = max(lockedFor, held)
		} else {
			writableFor = max(writableFor, held)
		}
	}
	return writableFor, lockedFor
}

// heldFor 는 좌표 하나에서 지금의 쓰기 상태가 이어졌다고 말할 수 있는 시간이다. 지금 결과가 모름·도달 실패면 0 이다.
// Edges 는 쓰기 상태가 이어진 구간마다 마지막 표본만 남기고 응답하지 못한 표본은 넣지 않는다(observation.Probe.Edges).
// 그래서 구간의 시작은 두 시각 중 늦은 쪽으로 막는다 — Level.Since 뒤로는 모든 표본이 기대한 신원으로 도달했고,
// 반대 상태 구간의 마지막 표본 뒤로는 모든 응답이 지금 상태였다. 창보다 오래된 일은 모르므로 창 길이에서 자른다.
func heldFor(c coordinate, now time.Time) time.Duration {
	if !c.health.Known || !c.health.Reachable || c.last == nil || !c.level.Reachable {
		return 0
	}
	locked := c.last.ReadOnly || c.last.InRecovery
	start := now.Add(-observation.EdgeWindow)
	if c.level.Since.After(start) {
		start = c.level.Since
	}
	for _, e := range c.edges {
		if e.Reachable && (e.ReadOnly || e.InRecovery) != locked && e.ObservedAt.After(start) {
			start = e.ObservedAt
		}
	}
	return now.Sub(start)
}

// refineTarget 은 target lane 의 discovery 사본과 member 별 health 다(Blue/Green 일 때만).
// target 의 IP 좌표와 인계할 이름은 current generation 이 근거다.
func refineTarget(s Snapshot, ev *Evidence) {
	d, ok := s.Discovery[observation.LaneTarget]
	if !ok {
		return
	}
	ev.Target = &d
	cur := d.Current
	if cur == nil {
		return
	}
	top := cur.Topology
	members := append([]string(nil), top.Readers...)
	if top.Writer != "" {
		members = append(members, top.Writer)
	}
	sort.Strings(members)
	members = dedupSorted(members)
	ev.TargetHealth = laneHealth(s, observation.LaneTarget, members, top.Endpoints, cur.MemberIPs, nil)
	la := d.LatestAttempt
	ev.TargetCurrentFresh = cur.Source == observation.GenerationLive && la.Checked && !cur.ObservedAt.Before(la.ObservedAt) &&
		s.Now.Sub(cur.ObservedAt) <= freshWithin(s.Timing.DiscoveryInterval, s.Timing) && sameDeployment(s, d)
}

// sameDeployment 는 lane 관측이 지금 판단하는 배포의 것인지다(D-80). 활성 Blue/Green cursor 가 있으면 그 배포,
// 준비 중이면 collect 의 배포다. 둘 다 없으면 Blue/Green 관측이 아니므로 신원 조건이 없다.
func sameDeployment(s Snapshot, d observation.Discovery) bool {
	if bg := activeBlueGreen(s.Transition); bg != nil {
		return d.DeploymentIdentifier == bg.DeploymentIdentifier
	}
	if b := s.Collect.BlueGreen; b != nil {
		return d.DeploymentIdentifier == b.DeploymentIdentifier
	}
	return true
}

// gateFlags 는 health gate 의 두 방향 조건이다.
// failed: 알려진 모든 좌표가 Fresh 한 연속 실패 조건을 넘었다(모르는 좌표가 있으면 false).
// recovered: 어느 좌표든 연속 성공 조건을 넘었다.
func gateFlags(o Options, now time.Time, cs ...coordinate) (failed, recovered bool) {
	known := 0
	failedAll := true
	for _, c := range cs {
		if !c.health.Known {
			if c.health.Address != "" {
				failedAll = false // 구독한 좌표인데 모른다. 인스턴스 전체 실패로 합치지 않는다
			}
			continue
		}
		known++
		lv := c.level
		if lv.Reachable && c.health.Reachable &&
			lv.Count >= o.HealthyThreshold && now.Sub(lv.Since) >= o.HealthyAfter {
			recovered = true
		}
		if !(!lv.Reachable && !c.health.Reachable &&
			lv.Count >= o.UnhealthyThreshold && now.Sub(lv.Since) >= o.UnhealthyAfter) {
			failedAll = false
		}
	}
	return known > 0 && failedAll, recovered
}

// healthyIn 은 방향 있는 health gate 결론이다. 게시 목록 안이면 unhealthy 확정 전까지 true,
// 밖이면 recovered 확정 뒤에만 true 다. 모르면 현재 상태(목록 안/밖)를 유지한다.
func healthyIn(mh MemberHealth, inList bool) bool {
	if !mh.Known {
		return inList
	}
	if inList {
		return !mh.failed
	}
	return mh.recovered
}

// writableEdges 는 60초 Edge 창 안에서 쓰기 가능 여부가 바뀐 순간이 보였는지다.
func writableEdges(probes map[observation.ProbeKey]observation.Probe, lane observation.Lane, id string, now time.Time) (becameRO, becameRW bool) {
	for k, p := range probes {
		if k.Lane != lane || k.Member != id {
			continue
		}
		var prev *observation.ProbeResult
		for i := range p.Edges {
			e := &p.Edges[i]
			if now.Sub(e.ObservedAt) > observation.EdgeWindow || !e.Reachable {
				continue
			}
			if prev != nil {
				wasRO := prev.ReadOnly || prev.InRecovery
				isRO := e.ReadOnly || e.InRecovery
				if !wasRO && isRO {
					becameRO = true
				}
				if wasRO && !isRO {
					becameRW = true
				}
			}
			prev = e
		}
	}
	return becameRO, becameRW
}

// memberByHost 는 게시된 host 문자열에 해당하는 server_id 다.
// 현재 generation 의 ev.Endpoints 를 먼저 보고, 없으면 host 의 첫 점 앞부분을 server_id 로 읽는다.
func memberByHost(ev Evidence, host string) string {
	for id, h := range ev.Endpoints {
		if h == host {
			return id
		}
	}
	if i := strings.IndexByte(host, '.'); i > 0 {
		return host[:i]
	}
	return host
}

// hostReachable 은 게시 host 하나가 Known && Reachable 인지다. Blue/Green 중 target IP 를 게시한 그룹은 host 가
// IP 이므로 target lane 의 IP 좌표로 찾는다. 이름 host 는 source lane 의 member 로 찾는다.
// 같은 IP 를 가진 target member 가 둘 이상이면 그 IP 로 Fresh 하게 도달한 member 가 하나라도 있을 때 참이다 —
// map 순회 순서가 판정을 바꾸지 않게 OR 로 합친다.
func hostReachable(ev Evidence, host string) bool {
	matched := false
	for _, mh := range ev.TargetHealth {
		if mh.IP.Address != host {
			continue
		}
		if mh.IP.Known && mh.IP.Reachable {
			return true
		}
		matched = true
	}
	if matched {
		return false
	}
	mh, ok := ev.Health[memberByHost(ev, host)]
	return ok && mh.Known && mh.Reachable
}

// bgHostOn 은 활성 Blue/Green 전환 중 이 전환이 게시한 IP 와 blue(start) 이름 host 의 traffic 판정이다(§5.11 traffic 의
// Blue/Green 예외, D-132). 그 host 를 겨눈 좌표(두 lane 의 이름·IP) 중 Fresh 하게 도달한 것이 있으면 켜고, Fresh 하게
// 실패한 것만 있으면 끈다. 좌표가 없거나 결과가 없으면 모름이고 끄지 않는다 — 이름 교체로 member id 가 바뀌면 게시 중인
// green IP 를 보는 좌표가 잠시 없고, switch 구간에는 source 이름 좌표가 아예 없다.
func bgHostOn(ev Evidence, host string) bool {
	failed := false
	scan := func(lane map[string]MemberHealth) bool {
		for _, mh := range lane {
			for _, c := range [2]CoordinateHealth{mh.Name, mh.IP} {
				if c.Address != host || !c.Known {
					continue
				}
				if c.Reachable {
					return true
				}
				failed = true
			}
		}
		return false
	}
	if scan(ev.Health) || scan(ev.TargetHealth) {
		return true
	}
	return !failed
}

func refineTraffic(s Snapshot, ev *Evidence) {
	// 활성 Blue/Green 전환 중이면 IP host 와 start 의 표준 이름은 bgHostOn 으로 판정한다. IP 는 전환만 게시한다.
	var bgNames map[string]bool
	if bg := activeBlueGreen(s.Transition); bg != nil {
		bgNames = startNames(bg.SourceStart)
		if bgNames == nil {
			bgNames = map[string]bool{}
		}
	}
	// 그룹 조건은 writer 가 확정된 평상시에만 묻는다. writer 가 정해지지 않은 회차에는 역할이 바뀌는 멤버가 어느
	// 목록에도 없을 수 있다. 전환 중에는 green 의 임시 이름이 include·exclude 와 어긋난다.
	matchable := bgNames == nil && ev.WriterState == WriterPresent
	var sel Tick
	if matchable {
		sel = Tick{Options: s.Options, Evidence: *ev}
	}
	ev.Traffic = make(map[PgBouncerGroup]bool, len(s.Options.ReaderGroups))
	for _, rg := range s.Options.ReaderGroups {
		g := PgBouncerGroup{Role: RoleReader, Name: rg.Name}
		on := false
		if matchable && g != defaultReaderGroup {
			if ids, ok := selectMembers(sel, g); ok && len(ids) == 0 {
				if ev.unmatched == nil {
					ev.unmatched = make(map[PgBouncerGroup]bool)
				}
				ev.unmatched[g] = true
			}
		}
		if p := ev.Published[g]; p != nil && !p.Broken {
			for _, h := range p.Hosts {
				if bgNames != nil && (bgNames[h] || isIPHost(h)) {
					on = on || bgHostOn(*ev, h)
					continue
				}
				// PgBouncer는 목록의 어느 host로든 연결한다. 다른 reader가 살아 있어도
				// 승격된 host가 목록에서 빠질 때까지 추가 그룹 전체를 제외한다.
				if g != defaultReaderGroup && ev.isWriterHost(h) {
					if ev.writerBlocked == nil {
						ev.writerBlocked = make(map[PgBouncerGroup]bool)
					}
					ev.writerBlocked[g] = true
					on = false
					break
				}
				on = on || hostReachable(*ev, h)
				if on && g == defaultReaderGroup {
					break
				}
			}
		}
		ev.Traffic[g] = on && !ev.unmatched[g]
	}
}

// closed 는 추가 reader 그룹 g 의 현행 게시가 빈 목록인지다. 보낼 reader 가 없어 닫은 그룹이고, 다른 그룹이 모두
// 불통이어도 다시 열지 않는다 — 열면 그 Service 로 온 접속이 전부 "no such database" 로 실패한다.
func (ev *Evidence) closed(g PgBouncerGroup) bool {
	cur := ev.Published[g]
	return g != defaultReaderGroup && cur != nil && !cur.Broken && len(cur.Hosts) == 0
}

// SQL discovery와 개별 probe 중 하나가 먼저 승격을 관측해도 차단한다.
func (ev *Evidence) isWriterHost(host string) bool {
	id := memberByHost(*ev, host)
	mh := ev.Health[id]
	return (ev.WriterState == WriterPresent && id == ev.Writer) ||
		(mh.Known && mh.Reachable && !mh.ReadOnly && !mh.InRecovery)
}

func isIPHost(h string) bool {
	_, err := netip.ParseAddr(h)
	return err == nil
}

func refineRDS(s Snapshot, ev *Evidence) {
	ev.MemberZones = map[string]string{}
	if s.RDS == nil || s.RDS.LastSuccess == nil {
		return
	}
	ev.RDSSuccess = s.RDS.LastSuccess
	for _, in := range ev.RDSSuccess.Instances {
		if in.AvailabilityZone != "" {
			ev.MemberZones[in.Identifier] = in.AvailabilityZone
		}
	}
}

func refineMetadata(s Snapshot, ev *Evidence) {
	m := s.Metadata
	if m == nil || !m.Checked || m.Err != "" || m.ObservedAt.IsZero() {
		return
	}
	every := metadataEveryFor(s.Transition, s.Collect.BlueGreen, s.Timing)
	age := s.Now.Sub(m.ObservedAt)
	ev.MetadataFresh = age >= 0 && age <= freshWithin(every, s.Timing)
}
