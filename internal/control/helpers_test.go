// §5.11 · internal/control · 테스트 helper. Snapshot 을 손으로 조립한다. 시계는 값이다.
package control

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

var (
	t0     = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	domain = "abc.example"
)

func host(id string) string { return id + "." + domain }

func opts() Options {
	return Options{
		ClusterName: "orders", EndpointDomain: domain, Port: 5432, Database: "postgres", SSLMode: "verify-full",
		UnhealthyThreshold: 3, UnhealthyAfter: 5 * time.Second, HealthyThreshold: 2, HealthyAfter: 5 * time.Second,
		MissingThreshold: 3, MissingAfter: 30 * time.Second,
		BlueGreenEnabled: true, SwitchTimeout: 2 * time.Minute, SwitchResumeTimeout: 30 * time.Second,
		DropBlueConnections: true, SuspendBlueWriteConnections: true,
		UpgradePolicy: "rollout", PodReclaimTimeout: 5 * time.Minute, UserServerTLSMode: "verify-full",
	}
}

func timing() Timing {
	return Timing{ReconcileInterval: time.Second, ReconcileFastInterval: 100 * time.Millisecond, DiscoveryInterval: 3 * time.Second,
		PostgresTimeout: 1500 * time.Millisecond, PostgresConnectInterval: 600 * time.Second,
		MonitorInterval: 10 * time.Second, MonitorPreparedInterval: time.Second, MonitorFastInterval: 100 * time.Millisecond,
		MetadataFunction: "pg_catalog.get_blue_green_fast_switchover_metadata", MetadataInterval: 60 * time.Second, MetadataPrepared: time.Second, MetadataFast: 100 * time.Millisecond}
}

// gen 은 generation 이다. 첫 member 가 writer. ips 는 id → IP (nil 이면 normal).
func gen(n int64, port int, ips map[string]string, members ...string) *observation.Generation {
	tp := observation.Topology{Port: port, Endpoints: map[string]string{}}
	for i, m := range members {
		role := observation.RoleReader
		if i == 0 && m != "" {
			role, tp.Writer, tp.WriterCount = observation.RoleWriter, m, 1
		}
		if m == "" {
			continue
		}
		if i != 0 {
			tp.Readers = append(tp.Readers, m)
		}
		tp.Rows = append(tp.Rows, observation.ReplicaRow{ServerID: m, Role: role})
		tp.Endpoints[m] = host(m)
	}
	g := &observation.Generation{Number: n, Topology: tp, From: observation.SideWriter, ObservedAt: t0}
	if ips != nil {
		g.MemberIPs = map[string]observation.MemberIP{}
		for id, ip := range ips {
			g.MemberIPs[host(id)] = observation.MemberIP{Address: ip, ResolvedAt: t0}
		}
	}
	return g
}

// probe 는 좌표 하나의 Fresh 한 probe 값이다. count 회 연속 같은 상태, since 는 now-30s.
func probe(lane observation.Lane, id string, kind observation.CoordinateKind, address, identity string, reachable, readOnly bool, count int, now time.Time) (observation.ProbeKey, observation.Probe) {
	key := observation.ProbeKey{Lane: lane, Member: id, Coordinate: observation.Coordinate{Kind: kind, Address: address}}
	last := observation.ProbeResult{StartedAt: now.Add(-time.Second), ObservedAt: now, Reachable: reachable, ReadOnly: readOnly, InRecovery: readOnly, Identity: identity}
	return key, observation.Probe{Key: key, ExpectedIdentity: id, StartedAt: last.StartedAt, ObservedAt: now, Last: &last,
		Level: observation.Level{Reachable: reachable, Count: count, Since: now.Add(-30 * time.Second)}, Edges: []observation.ProbeResult{last}}
}

// snap 은 안정 상태의 기본 Snapshot 이다: writer pg-0, reader pg-1·pg-2, 모두 건강, 게시는 그대로.
func snap(now time.Time) Snapshot {
	s := Snapshot{Now: now, CR: CRFacts{Namespace: "db", Name: "orders", UID: "u1", Generation: 1}, Options: opts(), ContractVersion: 1, Timing: timing(),
		Discovery: map[observation.Lane]observation.Discovery{}, Probes: map[observation.ProbeKey]observation.Probe{}, Manager: ManagerFacts{Image: "agent:v1", ReadyLatestLeader: true}}
	g := gen(5, 5432, nil, "pg-0", "pg-1", "pg-2")
	s.Discovery[observation.LaneSource] = observation.Discovery{Lane: observation.LaneSource, Current: g, LatestAttempt: observation.Attempt{StartedAt: now.Add(-time.Second), ObservedAt: now, Checked: true}}
	for _, id := range []string{"pg-0", "pg-1", "pg-2"} {
		k, p := probe(observation.LaneSource, id, observation.CoordinateName, host(id), id, true, id != "pg-0" || false, 5, now)
		if id == "pg-0" {
			p.Last.ReadOnly, p.Last.InRecovery = false, false
		}
		s.Probes[k] = p
	}
	s.Kubernetes = &KubernetesFacts{Roles: map[Role]RoleFacts{
		RoleWriter: roleFacts([]string{host("pg-0")}, 3, ModeReload, now.Add(-time.Hour), "w-0"),
		RoleReader: roleFacts([]string{host("pg-1"), host("pg-2")}, 7, ModeReload, now.Add(-time.Hour), "r-0", "r-1"),
	}}
	return s
}

// roleFacts 는 현행 key 게시물과 그 generation 을 Ack 한 Ready Pod 들이다.
func roleFacts(hosts []string, gen int64, mode Mode, publishedAt time.Time, pods ...string) RoleFacts {
	rf := RoleFacts{
		ConfigMap:  &ConfigMapFacts{Keys: map[int32]PublishedFacts{1: {Generation: gen, Hosts: hosts, Port: 5432, Mode: mode, ServerTLSMode: "verify-full", PublishedAt: publishedAt}}},
		Deployment: &DeploymentFacts{AgentImage: "agent:v1", Replicas: int32(len(pods)), UpdatedReplicas: int32(len(pods)), ReadyReplicas: int32(len(pods)), LatestRevision: "rev1"},
	}
	for _, p := range pods {
		rf.Pods = append(rf.Pods, PodFacts{Name: p, UID: p + "-uid", CreatedAt: publishedAt.Add(-time.Hour), Ready: true, Revision: "rev1", AgentImage: "agent:v1", AckState: AckOK, AckGeneration: gen})
	}
	return rf
}

// ack 는 역할 Pod 전부가 generation 을 Ack 한 것으로 바꾼다.
func ack(s *Snapshot, role Role, gen int64) {
	rf := s.Kubernetes.Roles[role]
	for i := range rf.Pods {
		rf.Pods[i].AckState, rf.Pods[i].AckGeneration = AckOK, gen
	}
	s.Kubernetes.Roles[role] = rf
}

// publish 는 역할의 현행 key 를 Publication 대로 바꾼다(apply 가 한 일을 흉내 낸다).
func publish(s *Snapshot, role Role, p Publication) {
	rf := s.Kubernetes.Roles[role]
	cur := rf.ConfigMap.Keys[1]
	g := p.Generation
	if g == 0 {
		g = cur.Generation + 1
	}
	rf.ConfigMap.Keys[1] = PublishedFacts{Generation: g, Hosts: p.Hosts, Port: p.Port, Mode: p.Mode, ServerTLSMode: p.ServerTLSMode, PublishedAt: s.Now}
	s.Kubernetes.Roles[role] = rf
}

// apply 는 Decision 의 게시를 Snapshot 에 반영하고 status 를 옮긴다(다음 tick 준비).
func apply(s *Snapshot, d Decision) {
	for role, p := range d.Publish {
		cur := s.Kubernetes.Roles[role].ConfigMap.Keys[1]
		if p.Generation == 0 && sameHosts(cur.Hosts, p.Hosts) && cur.Mode == p.Mode && cur.ServerTLSMode == p.ServerTLSMode && cur.Port == p.Port {
			continue
		}
		if p.Generation != 0 && p.Generation == cur.Generation {
			continue
		}
		publish(s, role, p)
	}
	s.Transition = d.Status.Transition
	s.Collect = d.Status.Collect
	if d.Approval == ApprovalConsumeAfterStatus {
		s.Approval = nil
	}
}
