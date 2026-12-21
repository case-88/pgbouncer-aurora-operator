package control

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

var t0 = time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)

const testDomain = "c9x1.rds"

func host(id string) string { return id + "." + testDomain }

var (
	analyticsGroup = PgBouncerGroup{Role: RoleReader, Name: "analytics"}
	azGroup        = PgBouncerGroup{Role: RoleReader, Name: "az"}
)

// world 는 한 tick 의 바깥 사실이다. snapshot 이 이 값으로 Snapshot 을 만든다.
type world struct {
	now     time.Time
	writer  string
	readers []string
	// health 는 server_id 별 probe 결과다. 없는 멤버는 probe 가 없다(미관측).
	health map[string]probeState
	groups []ReaderGroupOptions
	// published 는 그룹별 현행 key. 없는 그룹은 ConfigMap 이 없다.
	published map[PgBouncerGroup]*PublishedFacts
	// acked 는 그룹별 serving Pod 가 Ack 한 generation 이다. 없으면 Pod 하나가 AckAbsent.
	acked          map[PgBouncerGroup]int64
	transition     *Cursor
	rds            *observation.RDS
	readerRecovery map[PgBouncerGroup]map[string]bool
	noHealthy      NoHealthyReader
}

type probeState struct {
	reachable, readOnly bool
	// steadySince 는 지금 상태가 이어진 시작 시각이다.
	steadySince time.Time
}

func up(readOnly bool) probeState {
	return probeState{reachable: true, readOnly: readOnly, steadySince: t0.Add(-time.Hour)}
}

func stableWorld() *world {
	return &world{
		now:     t0,
		writer:  "orders-1",
		readers: []string{"orders-2", "orders-3"},
		health: map[string]probeState{
			"orders-1": up(false), "orders-2": up(true), "orders-3": up(true),
		},
		groups: []ReaderGroupOptions{{Name: ""}},
		published: map[PgBouncerGroup]*PublishedFacts{
			writerGroup:        pubf(7, "orders-1"),
			defaultReaderGroup: pubf(4, "orders-2", "orders-3"),
		},
		acked: map[PgBouncerGroup]int64{writerGroup: 7, defaultReaderGroup: 4},
	}
}

func pubf(gen int64, ids ...string) *PublishedFacts {
	hs := make([]string, len(ids))
	for i, id := range ids {
		hs[i] = host(id)
	}
	return &PublishedFacts{Generation: gen, Hosts: hs, Port: 5432, Mode: ModeReload, SettingsDigest: "d"}
}

func testTiming() Timing {
	return Timing{
		ReconcileInterval: time.Second, ReconcileFastInterval: 100 * time.Millisecond,
		DiscoveryInterval: 3 * time.Second, PostgresTimeout: 2 * time.Second,
		MonitorInterval: 10 * time.Second, MonitorPreparedInterval: time.Second, MonitorFastInterval: 100 * time.Millisecond,
	}
}

func (w *world) snapshot() Snapshot {
	seen := w.now.Add(-50 * time.Millisecond)
	endpoints := map[string]string{w.writer: host(w.writer)}
	for _, r := range w.readers {
		endpoints[r] = host(r)
	}
	probes := map[observation.ProbeKey]observation.Probe{}
	for id, st := range w.health {
		k := observation.ProbeKey{Lane: observation.LaneSource, Member: id,
			Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: host(id)}}
		probes[k] = observation.Probe{
			Key: k, ObservedAt: seen,
			Last:  &observation.ProbeResult{ObservedAt: seen, Reachable: st.reachable, ReadOnly: st.readOnly, InRecovery: st.readOnly},
			Level: observation.Level{Reachable: st.reachable, Count: 100, Since: st.steadySince},
		}
	}
	k := &KubernetesFacts{Groups: map[PgBouncerGroup]GroupFacts{}}
	for _, g := range append([]PgBouncerGroup{writerGroup}, groupsOf(w.groups)...) {
		gf := GroupFacts{SpecSettingsDigest: "d", Deployment: &DeploymentFacts{}}
		if p := w.published[g]; p != nil {
			cp := *p
			cp.Hosts = append([]string(nil), p.Hosts...)
			gf.ConfigMap = &ConfigMapFacts{Current: &cp}
		}
		pod := PodFacts{Name: g.String() + "-a", Ready: true, AckState: AckAbsent}
		if gen, ok := w.acked[g]; ok {
			pod.AckState, pod.AckGeneration = AckOK, gen
		}
		gf.Pods = []PodFacts{pod}
		k.Groups[g] = gf
	}
	return Snapshot{
		Now:             w.now,
		CR:              CRFacts{Namespace: "db", Name: "orders", UID: "u1", Generation: 1},
		ContractVersion: 1,
		Timing:          testTiming(),
		Options: Options{
			ClusterName: "orders", EndpointDomain: testDomain, Port: 5432,
			UnhealthyThreshold: 3, UnhealthyAfter: 30 * time.Second,
			HealthyThreshold: 3, HealthyAfter: 30 * time.Second,
			ReaderGroups:    w.groups,
			NoHealthyReader: w.noHealthy,
		},
		Transition:     w.transition,
		ReaderRecovery: w.readerRecovery,
		Discovery: map[observation.Lane]observation.Discovery{
			observation.LaneSource: {
				Lane: observation.LaneSource,
				Current: &observation.Generation{
					Number: 1, ObservedAt: seen, Source: observation.GenerationLive,
					Topology: observation.Topology{
						Writer: w.writer, WriterCount: 1, Readers: append([]string(nil), w.readers...),
						Endpoints: endpoints, Port: 5432,
					},
				},
				LatestAttempt: observation.Attempt{StartedAt: seen, ObservedAt: seen, Checked: true},
			},
		},
		Probes:     probes,
		RDS:        w.rds,
		Kubernetes: k,
	}
}

func groupsOf(rgs []ReaderGroupOptions) []PgBouncerGroup {
	out := make([]PgBouncerGroup, len(rgs))
	for i, rg := range rgs {
		out[i] = PgBouncerGroup{Role: RoleReader, Name: rg.Name}
	}
	return out
}

// commit 은 apply·Agent 가 한 일을 다음 tick 의 세상에 반영한다: 게시가 key 에 쓰이고 Pod 가 Ack 한다.
// ack=false 면 게시만 반영하고 Pod 는 이전 세대에 머문다.
func (w *world) commit(d Decision, ack bool, step time.Duration) {
	for g, p := range d.Publish {
		w.published[g] = &PublishedFacts{Generation: p.Generation, Hosts: append([]string(nil), p.Hosts...),
			Port: p.Port, Mode: p.Mode, ServerTLSMode: p.ServerTLSMode, SettingsDigest: "d"}
		if ack {
			w.acked[g] = p.Generation
		}
	}
	w.transition = d.Status.Transition
	w.readerRecovery = d.ReaderRecovery
	w.now = w.now.Add(step)
}

func pubLine(g PgBouncerGroup, p Publication) string {
	return fmt.Sprintf("publish %-18s contract=%d gen=%d hosts=%v mode=%s", g.String(), p.ContractVersion, p.Generation, p.Hosts, p.Mode)
}

func logDecision(t *testing.T, d Decision) {
	t.Helper()
	for _, g := range SortedGroups(d.Publish) {
		t.Log(pubLine(g, d.Publish[g]))
	}
	t.Logf("gate=%s reasons=%v next=%s workload=%v", d.Gate.State, d.Gate.Reasons, d.NextTick, d.Workload)
	if c := d.Status.Transition; c != nil {
		t.Logf("cursor=%s/%s since=%s opened=%s ended=%s exit=%q", c.Phase, c.Step,
			c.Since.Format("15:04:05"), c.OpenedAt.Format("15:04:05"), c.EndedAt, c.Exit)
	}
	for _, c := range d.Status.Conditions {
		t.Logf("condition %-16s status=%-5v reason=%s", c.Type, c.Status, c.Reason)
	}
}

func wantPublish(t *testing.T, d Decision, g PgBouncerGroup, gen int64, ids ...string) {
	t.Helper()
	p, ok := d.Publish[g]
	if !ok {
		t.Fatalf("Publish has no %s; keys=%v", g, SortedGroups(d.Publish))
	}
	want := make([]string, len(ids))
	for i, id := range ids {
		want[i] = host(id)
	}
	if p.Generation != gen || !reflect.DeepEqual(p.Hosts, want) || p.ContractVersion != 1 {
		t.Fatalf("%s = contract %d gen %d hosts %v, want contract 1 gen %d hosts %v", g, p.ContractVersion, p.Generation, p.Hosts, gen, want)
	}
}

func wantCursor(t *testing.T, d Decision, ph Phase, st Step) *Cursor {
	t.Helper()
	c := d.Status.Transition
	if c == nil || c.Transition != TransitionWriterChange || c.Phase != ph || c.Step != st {
		t.Fatalf("cursor = %+v, want WriterChange %s/%s", c, ph, st)
	}
	return c
}

func condition(d Decision, typ string) Condition {
	for _, c := range d.Status.Conditions {
		if c.Type == typ {
			return c
		}
	}
	return Condition{Type: "missing"}
}

// --- 12단계 ---

func TestFirstGoalSingleReader(t *testing.T) {
	d := Decide(stableWorld().snapshot())
	logDecision(t, d)
	wantPublish(t, d, defaultReaderGroup, 4, "orders-2", "orders-3")
	wantPublish(t, d, writerGroup, 7, "orders-1")
	if d.Gate.State != GateOpen || !d.Workload || d.NextTick != time.Second {
		t.Fatalf("gate=%s workload=%v next=%s, want Open true 1s", d.Gate.State, d.Workload, d.NextTick)
	}
	if !reflect.DeepEqual(d.Traffic, map[PgBouncerGroup]bool{defaultReaderGroup: true}) {
		t.Fatalf("traffic = %v", d.Traffic)
	}
	want := map[string]struct {
		status bool
		reason string
	}{
		CondSpecAccepted:    {true, ReasonAccepted},
		CondAgentCompatible: {true, ReasonContractMatch},
		CondReady:           {true, ReasonPublished},
		CondReaderFallback:  {false, ReasonFallbackInactive},
		CondTransitioning:   {false, ReasonStable},
	}
	if len(d.Status.Conditions) != 5 {
		t.Fatalf("conditions = %d, want 5", len(d.Status.Conditions))
	}
	for typ, w := range want {
		if c := condition(d, typ); c.Status != w.status || c.Reason != w.reason {
			t.Fatalf("condition %s = %v/%s, want %v/%s", typ, c.Status, c.Reason, w.status, w.reason)
		}
	}
}

func TestKubernetesNilSingleReader(t *testing.T) {
	s := stableWorld().snapshot()
	s.Kubernetes = nil
	d := Decide(s)
	logDecision(t, d)
	if d.Gate.State != GateClosed || len(d.Publish) != 0 || d.Workload {
		t.Fatalf("gate=%s publish=%d workload=%v, want Closed 0 false", d.Gate.State, len(d.Publish), d.Workload)
	}
	if c := condition(d, CondReady); c.Status || c.Reason != ReasonEvidenceUnknown {
		t.Fatalf("Ready = %v/%s", c.Status, c.Reason)
	}
	if c := condition(d, CondSpecAccepted); !c.Status {
		t.Fatal("SpecAccepted must stay true while kubernetes facts are missing")
	}
	if d.NextTick != time.Second {
		t.Fatalf("next = %s, want 1s", d.NextTick)
	}
}

func TestSameSnapshotSameDecision(t *testing.T) {
	w := stableWorld()
	w.published[defaultReaderGroup] = pubf(4, "orders-3", "orders-2")
	s := w.snapshot()
	before := fmt.Sprintf("%v", s.Kubernetes.Groups[defaultReaderGroup].ConfigMap.Current.Hosts)
	a, b := Decide(s), Decide(s)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("Decide is not deterministic:\n%+v\n%+v", a.Publish, b.Publish)
	}
	if after := fmt.Sprintf("%v", s.Kubernetes.Groups[defaultReaderGroup].ConfigMap.Current.Hosts); after != before {
		t.Fatalf("Decide changed the snapshot: %s -> %s", before, after)
	}
}

func TestReaderDisabledOnlyWriter(t *testing.T) {
	w := stableWorld()
	w.groups = nil
	delete(w.published, defaultReaderGroup)
	d := Decide(w.snapshot())
	logDecision(t, d)
	if len(d.Publish) != 1 {
		t.Fatalf("publish keys = %v, want writer only", SortedGroups(d.Publish))
	}
	wantPublish(t, d, writerGroup, 7, "orders-1")
	if len(d.Traffic) != 0 {
		t.Fatalf("traffic keys = %d, want 0", len(d.Traffic))
	}
}

// --- 13a ---

func TestReaderCandidatesSortedByInstanceName(t *testing.T) {
	w := stableWorld()
	w.published[defaultReaderGroup] = pubf(4, "orders-3", "orders-2")
	d := Decide(w.snapshot())
	logDecision(t, d)
	wantPublish(t, d, defaultReaderGroup, 5, "orders-2", "orders-3")
	wantPublish(t, d, writerGroup, 7, "orders-1")
}

func TestAllReadersDownUsesLastSuccessfulDiscovery(t *testing.T) {
	w := stableWorld()
	w.noHealthy = NoHealthyReaderAllReaders
	down := probeState{steadySince: t0.Add(-time.Minute)}
	w.health["orders-2"] = down
	d := Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 5, "orders-3")
	w.commit(d, true, time.Second)

	// 현재 key에는 마지막 한 대만 있다. discovery까지 실패해도 직전 성공의 두 대를 다시 넣는다.
	w.health["orders-3"] = down
	s := w.snapshot()
	s.Options.WriterIsAlsoReader = true
	src := s.Discovery[observation.LaneSource]
	src.Current.ObservedAt = t0.Add(-time.Minute)
	src.LatestAttempt = observation.Attempt{ObservedAt: w.now, Err: "both endpoints unavailable"}
	s.Discovery[observation.LaneSource] = src
	d = Decide(s)
	wantPublish(t, d, defaultReaderGroup, 6, "orders-2", "orders-3")
	if d.Status.Transition.Active() || condition(d, CondReaderFallback).Status {
		t.Fatal("an observation failure is not a writer switch or a writer fallback")
	}
	w.commit(d, true, time.Second)

	// 목록에 복원했다는 사실만으로 첫 성공을 정상 복구로 판단하지 않는다.
	w.health["orders-2"] = probeState{reachable: true, readOnly: true, steadySince: w.now}
	d = Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 6, "orders-2", "orders-3")
	if d.Status.Report.Health[observation.LaneSource]["orders-2"] != HealthUnhealthy {
		t.Fatal("recovery time threshold bypassed")
	}
	w.commit(d, true, 30*time.Second)
	s = w.snapshot()
	for key, p := range s.Probes {
		if key.Member == "orders-2" {
			p.Level.Count = 1
			s.Probes[key] = p
		}
	}
	wantPublish(t, Decide(s), defaultReaderGroup, 6, "orders-2", "orders-3")
	d = Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 7, "orders-2")
	w.commit(d, true, time.Second)
	w.health["orders-3"] = up(true)
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 8, "orders-2", "orders-3")
}

func TestDiscoveryFallbackRespectsReaderGroup(t *testing.T) {
	w := stableWorld()
	w.readers = []string{"orders-6", "orders-5", "orders-4", "orders-3", "orders-2"}
	w.groups = append(w.groups, ReaderGroupOptions{
		Name: "az", Zone: "a", Include: []string{"orders-2", "orders-3", "orders-4", "orders-5"},
		Exclude: []string{"orders-4"},
	})
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{
		Outcome: observation.RDSSuccess, StartedAt: t0.Add(-time.Minute),
		Instances: []observation.Instance{
			{Identifier: "orders-2", AvailabilityZone: "a"}, {Identifier: "orders-3", AvailabilityZone: "a"},
			{Identifier: "orders-4", AvailabilityZone: "a"}, {Identifier: "orders-5", AvailabilityZone: "c"},
			{Identifier: "orders-6", AvailabilityZone: "a"},
		},
	}}
	w.published[azGroup] = pubf(2, "orders-2")
	w.health["orders-2"] = probeState{steadySince: t0.Add(-time.Minute)}
	w.health["orders-3"] = w.health["orders-2"]
	w.health["orders-5"] = up(true)
	d := Decide(w.snapshot())
	wantPublish(t, d, azGroup, 3, "orders-2", "orders-3")
	wantPublish(t, d, defaultReaderGroup, 5, "orders-5")

	// discovery가 뒤처져도 writable로 응답한 멤버는 전체 목록으로 복원할 때도 제외한다.
	w.health["orders-2"] = up(false)
	wantPublish(t, Decide(w.snapshot()), azGroup, 3, "orders-3")
	w.readers = []string{"orders-5"}
	if _, ok := Decide(w.snapshot()).Publish[azGroup]; ok {
		t.Fatal("empty zone acquired an out-of-zone reader or writer")
	}
}

func TestReaderFallbackRequiresSingleWriter(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics"})
	w.readers = nil
	w.published = map[PgBouncerGroup]*PublishedFacts{}
	w.health = nil
	d := Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 1, "orders-1")
	if _, ok := d.Publish[analyticsGroup]; ok {
		t.Fatal("additional group fell back to a writer")
	}
	w = stableWorld()
	w.readers = []string{"orders-2"}
	w.health["orders-2"] = probeState{steadySince: t0.Add(-time.Minute)}
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-1")
	w.noHealthy = NoHealthyReaderAllReaders
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-2")
	w.noHealthy = ""
	w.readers = nil
	w.health["orders-1"] = up(true)
	if _, ok := Decide(w.snapshot()).Publish[defaultReaderGroup]; ok {
		t.Fatal("writer veto ignored")
	}
	w.health["orders-1"] = up(false)
	s := w.snapshot()
	src := s.Discovery[observation.LaneSource]
	src.LatestAttempt = observation.Attempt{ObservedAt: w.now, Err: "timeout"}
	s.Discovery[observation.LaneSource] = src
	wantPublish(t, Decide(s), defaultReaderGroup, 5, "orders-1")
	// reader 가 건강해 목록을 바꿀 근거가 있어도 writer 가 하나로 확정되지 않으면 게시하지 않는다.
	w.readers = []string{"orders-2"}
	w.health["orders-2"] = up(true)
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-2")
	for _, count := range []int{0, 2} {
		s := w.snapshot()
		s.Discovery[observation.LaneSource].Current.Topology.WriterCount = count
		if _, ok := Decide(s).Publish[defaultReaderGroup]; ok {
			t.Fatalf("ambiguous discovery with %d writers changed the reader list", count)
		}
	}
}

// 기본값에서는 healthy reader가 없을 때 writer가 읽기를 받는다. 추가 그룹에는 writer를 넣지 않는다.
func TestNoHealthyReaderPointsToWriter(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics"})
	w.published[analyticsGroup], w.acked[analyticsGroup] = pubf(1, "orders-3"), 1
	down := probeState{steadySince: t0.Add(-time.Minute)}
	w.health["orders-2"], w.health["orders-3"] = down, down
	d := Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 5, "orders-1")
	wantPublish(t, d, analyticsGroup, 2, "orders-2", "orders-3")
	w.commit(d, true, time.Second)
	if !condition(Decide(w.snapshot()), CondReaderFallback).Status {
		t.Fatal("published writer fallback is not reported")
	}

	// 목록 밖의 reader는 복구 임계값을 채워야 writer를 대신한다.
	w.health["orders-2"] = probeState{reachable: true, readOnly: true, steadySince: w.now}
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-1")
	w.health["orders-2"] = up(true)
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 6, "orders-2")

	// 거부된 writer 대신 reader 전부를 가리킨다.
	w = stableWorld()
	w.health["orders-2"], w.health["orders-3"] = down, down
	w.health["orders-1"] = up(true)
	w.published[defaultReaderGroup] = pubf(4, "orders-2")
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-2", "orders-3")
}

// writer fallback 을 게시한 뒤에는 writer 의 상태를 모르거나 probe 가 한 번 실패한 것만으로 죽은 reader 목록으로 옮기지 않는다.
func TestWriterFallbackHoldsUntilWriterIsConfirmedDown(t *testing.T) {
	down := probeState{steadySince: t0.Add(-time.Minute)}
	fallback := func() *world {
		w := stableWorld()
		w.health["orders-2"], w.health["orders-3"] = down, down
		w.published[defaultReaderGroup], w.acked[defaultReaderGroup] = pubf(5, "orders-1"), 5
		return w
	}
	// Manager 재시작 직후에는 probe 결과가 하나도 없다.
	w := fallback()
	w.health = nil
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-1")
	// writer probe 만 없다.
	w = fallback()
	delete(w.health, "orders-1")
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-1")
	// writer probe 가 방금 한 번 실패했다.
	w.health["orders-1"] = probeState{steadySince: w.now}
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-1")
	// unhealthy 가 확정되면 reader 전부로 내려간다.
	w.health["orders-1"] = down
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 6, "orders-2", "orders-3")
	// writer 가 읽기 전용이나 복구 중으로 확인되면 게시 중이어도 바로 옮긴다.
	w = fallback()
	w.health["orders-1"] = up(true)
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 6, "orders-2", "orders-3")

	// reader 목록을 게시 중이면 방향이 반대다. writer 를 모르면 현행을 두고, 닿지 않으면 reader 전부를 게시한다.
	w = stableWorld()
	w.health["orders-2"], w.health["orders-3"] = down, down
	w.published[defaultReaderGroup] = pubf(4, "orders-2")
	delete(w.health, "orders-1")
	if p, ok := Decide(w.snapshot()).Publish[defaultReaderGroup]; ok {
		t.Fatalf("unknown writer health changed the reader list: %+v", p)
	}
	w.health["orders-1"] = probeState{steadySince: w.now}
	wantPublish(t, Decide(w.snapshot()), defaultReaderGroup, 5, "orders-2", "orders-3")
}

// 한 그룹이 전멸해 후보 전부를 게시해도, 다른 그룹이 목록 안에서 쓰던 같은 reader 의 판정은 바뀌지 않는다.
func TestReaderRecoveryIsPerGroup(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics"})
	w.published[analyticsGroup], w.acked[analyticsGroup] = pubf(1, "orders-3"), 1
	w.health["orders-3"] = probeState{steadySince: t0.Add(-time.Minute)}
	delete(w.health, "orders-2") // 기본 그룹에서는 목록 안이라 healthy 이고, analytics 에서는 목록 밖이라 아니다
	d := Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 5, "orders-2")
	wantPublish(t, d, analyticsGroup, 2, "orders-2", "orders-3")
	w.commit(d, true, time.Second)

	// 첫 성공 하나로는 analytics 목록이 그 한 대로 줄지 않는다. 기본 그룹은 그대로다.
	w.health["orders-2"] = probeState{reachable: true, readOnly: true, steadySince: w.now}
	d = Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 5, "orders-2")
	wantPublish(t, d, analyticsGroup, 2, "orders-2", "orders-3")
	w.health["orders-2"] = up(true)
	wantPublish(t, Decide(w.snapshot()), analyticsGroup, 3, "orders-2")
}

// 그룹 조건을 통과한 reader 가 없어지면 현행 목록의 host 가 닿아도 그 그룹을 Service 에서 뺀다.
func TestUnmatchedGroupLeavesService(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics", Include: []string{"orders-9"}})
	w.published[analyticsGroup], w.acked[analyticsGroup] = pubf(1, "orders-3"), 1
	d := Decide(w.snapshot())
	if _, ok := d.Publish[analyticsGroup]; ok || d.Traffic[analyticsGroup] || !d.Traffic[defaultReaderGroup] {
		t.Fatalf("a group no reader matches stayed in service: publish=%+v traffic=%v", d.Publish[analyticsGroup], d.Traffic)
	}
	if why := d.Status.Report.Groups[analyticsGroup.String()].TrafficReason; !strings.Contains(why, "no reader matches") {
		t.Fatalf("traffic reason = %q", why)
	}
	// 남은 reader 그룹이 그것뿐이면 읽기를 전부 끊지 않는다(D-93).
	w.groups = w.groups[1:]
	if !Decide(w.snapshot()).Traffic[analyticsGroup] {
		t.Fatal("the only reader group was taken out of service")
	}
}

// writer fallback 을 게시 중이던 기본 그룹은 failover 창 안에서도 새 writer 를 따라간다. 이전 writer 하나만 남은 목록을
// 창이 닫힐 때까지 두면 그동안 읽기가 전부 실패한다.
func TestWriterFallbackFollowsFailoverInsideWindow(t *testing.T) {
	w := stableWorld()
	down := probeState{steadySince: t0.Add(-time.Minute)}
	w.published[defaultReaderGroup], w.acked[defaultReaderGroup] = pubf(5, "orders-1"), 5
	w.writer, w.readers = "orders-2", []string{"orders-1", "orders-3"}
	w.health["orders-1"], w.health["orders-2"], w.health["orders-3"] = down, up(false), down
	for range 3 {
		d := Decide(w.snapshot())
		if p, ok := d.Publish[defaultReaderGroup]; ok && sameHosts(p.Hosts, []string{host("orders-2")}) {
			if !d.Status.Transition.Active() {
				t.Fatal("the list moved only after the window closed")
			}
			return
		}
		w.commit(d, true, time.Second)
	}
	t.Fatal("the default group kept pointing at the old writer inside the window")
}

// reader 가 하나뿐인 클러스터(2-node)에서도 같다. 이전 writer 는 창 안에서 후보가 아니므로 남은 후보는 새 writer 뿐이다.
func TestWriterFallbackFollowsTwoNodeFailoverInsideWindow(t *testing.T) {
	w := stableWorld()
	down := probeState{steadySince: t0.Add(-time.Minute)}
	w.published[defaultReaderGroup], w.acked[defaultReaderGroup] = pubf(5, "orders-1"), 5
	w.writer, w.readers = "orders-2", []string{"orders-1"}
	w.health = map[string]probeState{"orders-1": down, "orders-2": up(false)}
	for i := range 3 {
		d := Decide(w.snapshot())
		if p, ok := d.Publish[defaultReaderGroup]; ok && sameHosts(p.Hosts, []string{host("orders-2")}) {
			if !d.Status.Transition.Active() {
				t.Fatalf("tick %d: the list moved only after the window closed", i)
			}
			return
		}
		w.commit(d, true, time.Second)
	}
	t.Fatal("the default group kept pointing at the old writer inside the window")
}

// 후보를 모르는 tick(zone 그룹인데 RDS 자료가 없음)에 writer 가 목록에 남으면 writer 만 뺀다. 같은 목록의 reader 까지
// 끊으며 그룹을 닫지 않는다.
func TestUnknownCandidatesDropOnlyTheWriter(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "az", Zone: "zone-a"})
	w.published[azGroup], w.acked[azGroup] = pubf(6, "orders-1", "orders-3"), 6
	d := Decide(w.snapshot())
	wantPublish(t, d, azGroup, 7, "orders-3")
	w.commit(d, true, time.Second)
	if _, ok := Decide(w.snapshot()).Publish[azGroup]; ok {
		t.Fatal("the list changed again without new facts")
	}
}

// writer 가 확정되지 않은 회차에도 조건에 맞는 reader 가 없는 추가 그룹은 Service 에서 뺀다.
func TestUnmatchedGroupLeavesServiceWithoutWriter(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics", Include: []string{"orders-9"}})
	w.published[analyticsGroup], w.acked[analyticsGroup] = pubf(1, "orders-3"), 1
	s := w.snapshot()
	src := s.Discovery[observation.LaneSource]
	src.Current.Topology.Writer, src.Current.Topology.WriterCount = "", 0
	s.Discovery[observation.LaneSource] = src
	if d := Decide(s); d.Traffic[analyticsGroup] || !d.Traffic[defaultReaderGroup] {
		t.Fatalf("traffic = %v", d.Traffic)
	}
}

// Contract 전환이 아직 오지 않은 그룹(현행 key 없음, 옛 key 만 있음)의 traffic label 은 건드리지 않는다. 다른 그룹이
// 먼저 새 key 를 받아도 그 그룹을 Service 에서 빼거나, writer 를 가리키던 그룹을 다시 넣지 않는다.
func TestTrafficLeavesGroupsWithoutCurrentKey(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "az"})
	delete(w.published, azGroup)
	s := w.snapshot()
	gf := s.Kubernetes.Groups[azGroup]
	gf.ConfigMap = &ConfigMapFacts{Retained: map[int32]struct{}{s.ContractVersion + 1: {}}}
	s.Kubernetes.Groups[azGroup] = gf
	d := Decide(s)
	if _, ok := d.Traffic[azGroup]; ok || !d.Traffic[defaultReaderGroup] {
		t.Fatalf("traffic = %v", d.Traffic)
	}
	if why := d.Status.Report.Groups[azGroup.String()].TrafficReason; !strings.Contains(why, "cutover has not reached") {
		t.Fatalf("traffic reason = %q", why)
	}
}

// endpoint 이름을 모르는 reader 는 "reader 없음"이 아니다. 그 그룹을 닫힌 목록으로 고정하지 않는다.
func TestNoReaderNeedsEndpointNames(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "az", Include: []string{"orders-3"}})
	tickOf := func(s Snapshot) Tick {
		return Tick{Now: s.Now, ContractVersion: s.ContractVersion, Options: s.Options, Timing: s.Timing, Evidence: refine(s)}
	}
	s := w.snapshot()
	delete(s.Discovery[observation.LaneSource].Current.Topology.Endpoints, "orders-3")
	if noReader(tickOf(s), azGroup) {
		t.Fatal("a reader without an endpoint name was taken as no reader")
	}
	w.groups[len(w.groups)-1].Include = []string{"orders-9"}
	if !noReader(tickOf(w.snapshot()), azGroup) {
		t.Fatal("a group no reader matches must count as no reader")
	}
}

// 마지막 discovery 가 실패한 tick 에는 writer 창을 열 수 없다. 그 전의 성공값이 다른 writer 를 가리켜도 reader 쪽만 옮기지 않는다.
func TestStaleWriterChangeKeepsReaders(t *testing.T) {
	w := stableWorld()
	w.writer, w.readers = "orders-2", []string{"orders-1", "orders-3"}
	w.health["orders-1"], w.health["orders-2"] = up(true), up(false)
	s := w.snapshot()
	src := s.Discovery[observation.LaneSource]
	src.LatestAttempt = observation.Attempt{ObservedAt: w.now, Err: "timeout"}
	s.Discovery[observation.LaneSource] = src
	d := Decide(s)
	if p, ok := d.Publish[defaultReaderGroup]; ok || d.Status.Transition.Active() {
		t.Fatalf("a failed round moved the readers without a writer window: %+v", p)
	}
}

func TestNoZoneMatchPolicy(t *testing.T) {
	w := stableWorld()
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{
		Outcome: observation.RDSSuccess, StartedAt: t0.Add(-time.Minute),
		Instances: []observation.Instance{
			{Identifier: "orders-1", AvailabilityZone: "zone-c"},
			{Identifier: "orders-2", AvailabilityZone: "zone-a"},
			{Identifier: "orders-3", AvailabilityZone: "zone-a"},
		},
	}}
	// zone-c의 유일한 reader였던 orders-1이 writer가 됐다.
	w.groups = append(w.groups, ReaderGroupOptions{Name: "az", Zone: "zone-c", Exclude: []string{"orders-3"}})
	w.published[azGroup], w.acked[azGroup] = pubf(1, "orders-1"), 1
	d := Decide(w.snapshot())
	if p, ok := d.Publish[azGroup]; !ok || len(p.Hosts) != 0 || d.Traffic[azGroup] {
		t.Fatalf("exclude must empty the list that holds the writer and keep the group out of service: %+v traffic=%v", p, d.Traffic)
	}

	w.groups[len(w.groups)-1].NoZoneMatch = NoZoneMatchAnyZone
	// AZ를 아직 모르는 reader가 있으면 그 zone일 수 있으므로 넓히지 않는다.
	w.readers = append(w.readers, "orders-5")
	w.health["orders-5"] = up(true)
	if p, ok := Decide(w.snapshot()).Publish[azGroup]; !ok || len(p.Hosts) != 0 {
		t.Fatalf("anyZone widened while a reader's zone is unknown, or the writer stayed listed: ok=%v %+v", ok, p)
	}
	w.readers = w.readers[:len(w.readers)-1]
	d = Decide(w.snapshot())
	wantPublish(t, d, azGroup, 2, "orders-2")
	w.commit(d, true, time.Second)
	if d = Decide(w.snapshot()); !d.Traffic[azGroup] {
		t.Fatal("group serving other-zone readers stayed out of service")
	}

	// 그 zone에 reader가 돌아오면 zone 조건이 다시 이긴다.
	w.readers = append(w.readers, "orders-4")
	w.health["orders-4"] = up(true)
	w.rds.LastSuccess.Instances = append(w.rds.LastSuccess.Instances, observation.Instance{Identifier: "orders-4", AvailabilityZone: "zone-c"})
	wantPublish(t, Decide(w.snapshot()), azGroup, 3, "orders-4")
}

func TestNoSuccessfulDiscoveryKeepsExistingKeys(t *testing.T) {
	for _, initial := range []bool{false, true} {
		w := stableWorld()
		if initial {
			w.published = nil
		}
		s := w.snapshot()
		s.Discovery[observation.LaneSource] = observation.Discovery{
			LatestAttempt: observation.Attempt{ObservedAt: w.now, Err: "timeout"},
		}
		d := Decide(s)
		if len(d.Publish) != 0 || d.Status.Transition.Active() || condition(d, CondReaderFallback).Status {
			t.Fatalf("initial=%t: failed discovery invented topology: %+v", initial, d.Publish)
		}
	}
}

func zoneWorld() *world {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "az", Zone: "ap-northeast-2a"})
	w.published[azGroup] = pubf(6, "orders-2", "orders-3")
	w.acked[azGroup] = 6
	return w
}

func TestZoneGroupHeldWithoutRDS(t *testing.T) {
	d := Decide(zoneWorld().snapshot())
	logDecision(t, d)
	if _, ok := d.Publish[azGroup]; ok {
		t.Fatalf("zone group published without RDS AZ facts: %+v", d.Publish[azGroup])
	}
	wantPublish(t, d, defaultReaderGroup, 4, "orders-2", "orders-3")
}

func TestZoneGroupOmitsMemberWithoutAZ(t *testing.T) {
	w := zoneWorld()
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{
		Outcome: observation.RDSSuccess, StartedAt: t0.Add(-time.Minute),
		Instances: []observation.Instance{
			{Identifier: "orders-1", AvailabilityZone: "ap-northeast-2a"},
			{Identifier: "orders-2", AvailabilityZone: "ap-northeast-2a"},
			{Identifier: "orders-3"},
		},
	}}
	d := Decide(w.snapshot())
	logDecision(t, d)
	wantPublish(t, d, azGroup, 7, "orders-2")
}

// --- 13b ---

func TestFirstTickOpensWriterChange(t *testing.T) {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics"})
	w.published = map[PgBouncerGroup]*PublishedFacts{}
	w.acked = map[PgBouncerGroup]int64{}
	d := Decide(w.snapshot())
	logDecision(t, d)
	c := wantCursor(t, d, PhaseSwitch, StepStarted)
	if !c.Since.Equal(t0) || !c.OpenedAt.Equal(t0) || c.Writer.OldWriter != "" || c.Writer.NewWriter != host("orders-1") {
		t.Fatalf("cursor = %+v writer=%+v", c, c.Writer)
	}
	wantPublish(t, d, writerGroup, 1, "orders-1")
	wantPublish(t, d, defaultReaderGroup, 1, "orders-2", "orders-3")
	if _, ok := d.Publish[analyticsGroup]; ok {
		t.Fatal("an additional reader group must not get a writer fallback")
	}
	if d.Gate.State != GateOpen || d.NextTick != 100*time.Millisecond {
		t.Fatalf("gate=%s next=%s", d.Gate.State, d.NextTick)
	}
	if d.HoldGroupCreate {
		t.Fatal("a writer change window must not hold group creation")
	}
}

// --- 13c ---

func failoverWorld() *world {
	w := stableWorld()
	w.groups = append(w.groups, ReaderGroupOptions{Name: "analytics", Exclude: []string{"orders-1"}})
	w.published[analyticsGroup] = pubf(1, "orders-2", "orders-3")
	w.acked[analyticsGroup] = 1
	w.published[defaultReaderGroup] = pubf(4, "orders-2", "orders-3")
	// orders-2 가 승격됐다. orders-1 은 reader 로 돌아왔다.
	w.writer = "orders-2"
	w.readers = []string{"orders-1", "orders-3"}
	w.health["orders-1"] = up(true)
	w.health["orders-2"] = up(false)
	return w
}

func TestZoneReaderPromotionAndReturn(t *testing.T) {
	w := failoverWorld()
	w.groups = []ReaderGroupOptions{
		{Name: "az", Zone: "zone-c"},
		{Name: "analytics", Zone: "zone-a"},
	}
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{
		Outcome: observation.RDSSuccess, StartedAt: t0.Add(-time.Minute),
		Instances: []observation.Instance{
			{Identifier: "orders-1", AvailabilityZone: "zone-a"},
			{Identifier: "orders-2", AvailabilityZone: "zone-c"},
			{Identifier: "orders-3", AvailabilityZone: "zone-a"},
		},
	}}
	w.published[azGroup], w.acked[azGroup] = pubf(1, "orders-2"), 1
	w.published[analyticsGroup] = pubf(1, "orders-3")
	for i := range 6 {
		d := Decide(w.snapshot())
		if on, ok := d.Traffic[azGroup]; !ok || on || !d.Traffic[analyticsGroup] {
			t.Fatalf("tick %d: expected only zone-a to take traffic: %v", i, d.Traffic)
		}
		// zone-c 에 다른 reader 가 없다. writer 를 넣지 않고, 승격을 본 tick 에 목록을 비워 이미 붙은 접속도 끊는다.
		if p, ok := d.Publish[azGroup]; (i == 0 && !ok) || len(p.Hosts) != 0 {
			t.Fatalf("tick %d: the zone without a reader must publish an empty list: %+v", i, p)
		}
		w.commit(d, true, time.Second)
	}
	if w.transition.Active() || !inHosts(w.published[writerGroup], host("orders-2")) || len(w.published[azGroup].Hosts) != 0 {
		t.Fatal("failover did not settle on orders-2")
	}
	w.writer, w.readers = "orders-1", []string{"orders-2", "orders-3"}
	w.health["orders-1"], w.health["orders-2"] = up(false), up(true)
	for range 6 {
		w.commit(Decide(w.snapshot()), true, time.Second)
	}
	if d := Decide(w.snapshot()); !d.Traffic[azGroup] || !d.Traffic[analyticsGroup] || !sameHosts(w.published[azGroup].Hosts, []string{host("orders-2")}) {
		t.Fatalf("both zones should take traffic after failback: %v az=%v", d.Traffic, w.published[azGroup].Hosts)
	}
}

// 닫힌 그룹은 Manager 가 재시작해도 닫힌 채로 있고, 모든 reader 그룹이 불통이어도 다시 열리지 않는다.
// 그 zone 에 reader 가 생기면 목록을 다시 채운다.
func TestClosedGroupStaysClosedUntilAReaderReturns(t *testing.T) {
	w := stableWorld()
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{
		Outcome: observation.RDSSuccess, StartedAt: t0.Add(-time.Minute),
		Instances: []observation.Instance{
			{Identifier: "orders-1", AvailabilityZone: "zone-c"},
			{Identifier: "orders-2", AvailabilityZone: "zone-a"},
			{Identifier: "orders-3", AvailabilityZone: "zone-a"},
		},
	}}
	w.groups = []ReaderGroupOptions{{Name: "az", Zone: "zone-c"}}
	w.published[azGroup], w.acked[azGroup] = pubf(3), 3 // 빈 목록. 재시작한 Manager 에는 그 밖의 기억이 없다
	d := Decide(w.snapshot())
	if p, ok := d.Publish[azGroup]; (ok && (len(p.Hosts) != 0 || p.Generation != 3)) || d.Traffic[azGroup] {
		t.Fatalf("a closed group changed without a reader: %+v traffic=%v", p, d.Traffic)
	}
	if why := d.Status.Report.Groups[azGroup.String()].TrafficReason; !strings.Contains(why, "list is empty") {
		t.Fatalf("traffic reason = %q", why)
	}

	w.readers = append(w.readers, "orders-4")
	w.health["orders-4"] = up(true)
	w.rds.LastSuccess.Instances = append(w.rds.LastSuccess.Instances, observation.Instance{Identifier: "orders-4", AvailabilityZone: "zone-c"})
	d = Decide(w.snapshot())
	wantPublish(t, d, azGroup, 4, "orders-4")
	w.commit(d, true, time.Second)
	if !Decide(w.snapshot()).Traffic[azGroup] {
		t.Fatal("the reopened group stayed out of service")
	}
}

// 옛 Contract 의 Agent 는 빈 목록을 해석하지 못한다. serving Pod 가 옛 Contract 를 Ack 하는 동안에는 그룹을 닫지 않고,
// cutover 는 넣을 reader 가 없는 그룹을 닫힌 목록으로 고정해 그 그룹 때문에 멈추지 않는다.
func TestClosedGroupWaitsForContractCutover(t *testing.T) {
	w := failoverWorld()
	w.groups = []ReaderGroupOptions{{Name: "az", Include: []string{"orders-2"}}}
	w.published[azGroup], w.acked[azGroup] = pubf(1, "orders-2"), 1
	s := w.snapshot()
	for g, gf := range s.Kubernetes.Groups {
		gf.Pods[0].AckState = AckVersion
		s.Kubernetes.Groups[g] = gf
	}
	d := Decide(s)
	if len(d.Publish) != 0 || d.Status.Transition.Active() {
		t.Fatalf("published to Agents of another Contract: %+v", d.Publish)
	}

	tick := Tick{Now: s.Now, ContractVersion: s.ContractVersion, Options: s.Options, Timing: s.Timing, Evidence: refine(s)}
	tick.Evidence.Published = map[PgBouncerGroup]*PublishedFacts{} // 새 Contract 의 key 는 아직 없다
	tick.Evidence.RetainedKeys = map[PgBouncerGroup][]int32{writerGroup: {1}, azGroup: {1}}
	fixed, ok := cutoverDesired(tick, s.Kubernetes)
	if p, has := fixed[azGroup]; !ok || !has || len(p.Hosts) != 0 || p.Generation != 1 {
		t.Fatalf("cutover must fix the group without a reader as a closed list: ok=%v %+v", ok, fixed)
	}
	if p := fixed[writerGroup]; !sameHosts(p.Hosts, []string{host("orders-2")}) {
		t.Fatalf("writer cutover target = %+v", p)
	}
	// 후보를 모르면(AZ 자료 없음) 닫힌 목록으로 고정하지 않고 cutover 를 미룬다.
	tick.Options.ReaderGroups = []ReaderGroupOptions{{Name: "az", Zone: "zone-a"}}
	if fixed, ok := cutoverDesired(tick, s.Kubernetes); ok {
		t.Fatalf("cutover fixed a group whose readers are unknown: %+v", fixed)
	}
}

func TestAdditionalReaderWriterVeto(t *testing.T) {
	w := stableWorld()
	w.groups = []ReaderGroupOptions{{Name: "az"}}
	w.published[azGroup], w.acked[azGroup] = pubf(1, "orders-3", "orders-2"), 1
	// probe가 discovery보다 먼저 승격을 본다. 앞의 정상 reader와 D-93 모두 차단을 풀 수 없다.
	w.health["orders-2"] = up(false)
	d := Decide(w.snapshot())
	if on, ok := d.Traffic[azGroup]; !ok || on || d.Status.Report.Groups[azGroup.String()].Traffic {
		t.Fatalf("mixed list with a writable host was served: %v", d.Traffic)
	}
	// 단순 도달 실패에는 기존 D-93을 적용한다.
	delete(w.health, "orders-2")
	delete(w.health, "orders-3")
	if !Decide(w.snapshot()).Traffic[azGroup] {
		t.Fatal("unknown health alone must not close every group")
	}
	// discovery가 승격을 확인했다면 probe가 없어도 열지 않는다.
	w.writer, w.readers = "orders-2", []string{"orders-1", "orders-3"}
	if Decide(w.snapshot()).Traffic[azGroup] {
		t.Fatal("all-down fallback reopened a group containing the writer")
	}
}

func TestMixedReaderGroupReturnsBeforeOldWriter(t *testing.T) {
	w := failoverWorld()
	delete(w.health, "orders-1") // 이전 writer는 아직 복귀하지 않았다.
	d := Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepStarted)
	wantPublish(t, d, analyticsGroup, 2, "orders-3")
	if d.Traffic[analyticsGroup] {
		t.Fatal("group still serving the promoted writer")
	}
	w.commit(d, false, time.Second)
	w.acked[writerGroup] = w.published[writerGroup].Generation
	s := w.snapshot()
	s.Kubernetes.Groups[analyticsGroup].Pods[0].TrafficOff = true
	d = Decide(s)
	wantCursor(t, d, PhaseSwitch, StepDone)
	if d.Traffic[analyticsGroup] || d.Status.Report.Groups[analyticsGroup.String()].Traffic {
		t.Fatal("publishing the replacement is not an acknowledgement")
	}
	w.commit(d, true, time.Second)
	s = w.snapshot()
	s.Kubernetes.Groups[analyticsGroup].Pods[0].TrafficOff = true
	d = Decide(s)
	wantCursor(t, d, PhaseSwitch, StepDone)
	if !d.Traffic[analyticsGroup] {
		t.Fatal("safe reader group still waiting for the old writer")
	}
}

func TestWriterFailoverSequence(t *testing.T) {
	w := failoverWorld()

	d := Decide(w.snapshot())
	logDecision(t, d)
	c := wantCursor(t, d, PhaseSwitch, StepStarted)
	if c.Writer.OldWriter != host("orders-1") || c.Writer.NewWriter != host("orders-2") {
		t.Fatalf("writer payload = %+v", c.Writer)
	}
	wantPublish(t, d, writerGroup, 8, "orders-2")
	if _, ok := d.Publish[defaultReaderGroup]; ok {
		t.Fatal("Switch/Started must not republish a reader group that already has a list")
	}

	// writer Ack 전에는 머문다.
	w.commit(d, false, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepStarted)
	wantPublish(t, d, writerGroup, 8, "orders-2")

	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	logDecision(t, d)
	done := wantCursor(t, d, PhaseSwitch, StepDone)
	// cursor 시각은 status 저장 정밀도(초)로 올림한 값이다. 이 tick 은 t0+200ms 다.
	if !done.Since.Equal(t0.Add(time.Second)) {
		t.Fatalf("Switch/Done since = %s, want %s", done.Since, t0.Add(time.Second))
	}

	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	logDecision(t, d)
	wantCursor(t, d, PhaseSettle, StepStarted)
	wantPublish(t, d, defaultReaderGroup, 5, "orders-1", "orders-3")
	wantPublish(t, d, analyticsGroup, 2, "orders-3")

	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	logDecision(t, d)
	end := wantCursor(t, d, PhaseSettle, StepDone)
	if !end.EndedAt.Equal(t0.Add(time.Second)) || end.Exit != "" {
		t.Fatalf("Settle/Done ended=%s exit=%q", end.EndedAt, end.Exit)
	}

	// 종착 기록 다음 tick 은 안정 주기로 돌아온다.
	w.commit(d, true, time.Second)
	d = Decide(w.snapshot())
	if d.NextTick != time.Second || d.Status.Transition.Active() {
		t.Fatalf("after Settle/Done next=%s active=%v", d.NextTick, d.Status.Transition.Active())
	}
}

func TestWriterFailoverExpires(t *testing.T) {
	w := failoverWorld()
	delete(w.health, "orders-1") // 이전 writer 의 health 를 Fresh 하게 보지 못한다

	d := Decide(w.snapshot())
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	done := wantCursor(t, d, PhaseSwitch, StepDone)

	// 만료는 Switch/Done 의 Since(초 단위로 올림한 값)부터 잰다. 경계를 그 값에서 직접 만든다.
	w.commit(d, true, 0)
	w.now = done.Since.Add(writerChangeTimeout - 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone) // 29.9초: 아직 기다린다

	w.commit(d, true, 0)
	w.now = done.Since.Add(writerChangeTimeout)
	d = Decide(w.snapshot())
	logDecision(t, d)
	c := wantCursor(t, d, PhaseSettle, StepStarted) // 30초: 닫는다
	if c.Exit != "" {
		t.Fatalf("expired window: exit=%q", c.Exit)
	}
	wantPublish(t, d, defaultReaderGroup, 5, "orders-3")
}

// 창 안에서 reader 목록은 줄지 않는다(5.3).
func TestWriterWindowDoesNotShrinkReaders(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)

	// Switch/Done 창 안에서 orders-3 이 사라졌다. 창이 닫히기 전에는 목록을 줄이지 않는다.
	delete(w.health, "orders-1")
	w.health["orders-3"] = probeState{reachable: false, steadySince: t0.Add(-time.Hour)}
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)
	if p, ok := d.Publish[defaultReaderGroup]; ok {
		t.Fatalf("nothing to add: the current list must stay as published, got %v", p.Hosts)
	}

	// 새 건강한 reader 가 보이면 목록은 늘기만 한다. unhealthy 인 orders-3 도 현행 순서 그대로 남는다.
	w.readers = append(w.readers, "orders-4")
	w.health["orders-4"] = up(true)
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)
	wantPublish(t, d, defaultReaderGroup, 5, "orders-2", "orders-3", "orders-4")
}

// reader 그룹이 없는 CR 도 writer 창이 끝난다.
func TestWriterOnlyWindowCompletes(t *testing.T) {
	w := stableWorld()
	w.groups = nil
	w.published = map[PgBouncerGroup]*PublishedFacts{}
	w.acked = map[PgBouncerGroup]int64{}
	d := Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepStarted)
	for _, want := range []struct {
		ph Phase
		st Step
	}{{PhaseSwitch, StepDone}, {PhaseSettle, StepStarted}, {PhaseSettle, StepDone}} {
		w.commit(d, true, 100*time.Millisecond)
		d = Decide(w.snapshot())
		wantCursor(t, d, want.ph, want.st)
	}
	if d.Status.Transition.Active() || d.Status.Transition.EndedAt.IsZero() {
		t.Fatal("writer-only window did not end")
	}
}

// B 게시가 나가기 전에 writer 가 A 로 돌아오면 B 를 계속 재생하지 않고 A 로 새 창을 연다.
func TestWriterReturnsBeforePublish(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	wantPublish(t, d, writerGroup, 8, "orders-2")
	w.transition = d.Status.Transition // 게시는 아직 key 에 쓰이지 않았다
	w.now = w.now.Add(100 * time.Millisecond)
	w.writer, w.readers = "orders-1", []string{"orders-2", "orders-3"}
	w.health["orders-1"], w.health["orders-2"] = up(false), up(true)
	d = Decide(w.snapshot())
	c := wantCursor(t, d, PhaseSwitch, StepStarted)
	if c.Writer.NewWriter != host("orders-1") {
		t.Fatalf("window kept the stale writer: %+v", c.Writer)
	}
	wantPublish(t, d, writerGroup, 7, "orders-1")
}

// Kubernetes 를 모르는 tick 에는 Switch/Done 을 닫지 않는다.
func TestSwitchDoneHoldsWithoutKubernetes(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)
	w.commit(d, true, 100*time.Millisecond)
	s := w.snapshot()
	s.Kubernetes = nil
	d = Decide(s)
	wantCursor(t, d, PhaseSwitch, StepDone)
}

// Settle 중 spec 에서 빠진 그룹은 기다리지 않는다.
func TestSettleIgnoresRemovedGroup(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	for i := 0; i < 2; i++ {
		w.commit(d, true, 100*time.Millisecond)
		d = Decide(w.snapshot())
	}
	wantCursor(t, d, PhaseSettle, StepStarted)
	w.commit(d, false, 100*time.Millisecond)
	w.acked[defaultReaderGroup] = w.published[defaultReaderGroup].Generation
	w.groups = w.groups[:1] // analytics 제거
	delete(w.published, analyticsGroup)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSettle, StepDone)
	if _, ok := d.Publish[analyticsGroup]; ok {
		t.Fatal("published a group that left the spec")
	}
}

// 사용자가 server_tls_sslmode 를 적은 CR: 게시물에 그 값이 실리고 override 는 없다. 번호가 오르면 안 된다.
func TestUserTLSSettingDoesNotBumpGeneration(t *testing.T) {
	w := stableWorld()
	s := w.snapshot()
	for g, gf := range s.Kubernetes.Groups {
		gf.SpecServerTLSMode = "verify-full"
		gf.ConfigMap.Current.ServerTLSMode = "verify-full"
		s.Kubernetes.Groups[g] = gf
	}
	d := Decide(s)
	for _, g := range []PgBouncerGroup{writerGroup, defaultReaderGroup} {
		p, ok := d.Publish[g]
		if !ok {
			t.Fatalf("%s: no publication; keys=%v", g, SortedGroups(d.Publish))
		}
		if p.ServerTLSMode != "" {
			t.Fatalf("%s: the user setting must not travel as an override: %q", g, p.ServerTLSMode)
		}
		if cur := s.Kubernetes.Groups[g].ConfigMap.Current; p.Generation != cur.Generation {
			t.Fatalf("%s: generation %d -> %d for unchanged content", g, cur.Generation, p.Generation)
		}
	}
	if c := condition(d, CondReady); !c.Status {
		t.Fatalf("Ready = %+v", c)
	}
	// 같은 그룹에 override(require)가 실려 있는데 사용자 설정이 verify-full 이면 되돌리는 게시가 나가야 한다.
	g := writerGroup
	gf := s.Kubernetes.Groups[g]
	gf.ConfigMap.Current.ServerTLSMode = TLSRequire
	s.Kubernetes.Groups[g] = gf
	d = Decide(s)
	if p, ok := d.Publish[g]; !ok || p.Generation != gf.ConfigMap.Current.Generation+1 {
		t.Fatalf("override left in place must be republished: %+v", d.Publish)
	}
}

func TestFirstCreateImages(t *testing.T) {
	w := stableWorld()
	base := w.snapshot()
	noDep := func(s Snapshot) Snapshot {
		gf := s.Kubernetes.Groups[defaultReaderGroup]
		gf.Deployment = nil
		s.Kubernetes.Groups[defaultReaderGroup] = gf
		return s
	}
	cases := []struct {
		name string
		opt  string
		mgr  ManagerFacts
		want string
	}{
		{"pin wins", "agent:pin", ManagerFacts{Image: "mgr:v1", ReadyLatestLeader: true}, "agent:pin"},
		{"ready latest leader", "", ManagerFacts{Image: "mgr:v1", ReadyLatestLeader: true}, "mgr:v1"},
		{"not latest leader", "", ManagerFacts{Image: "mgr:v1"}, ""},
		{"unknown manager", "", ManagerFacts{}, ""},
	}
	for _, tc := range cases {
		s := noDep(w.snapshot())
		s.Options.AgentImage, s.Manager = tc.opt, tc.mgr
		d := Decide(s)
		if got := d.AgentImage[defaultReaderGroup]; got != tc.want {
			t.Errorf("%s: image = %q", tc.name, got)
		}
		if _, ok := d.AgentImage[writerGroup]; ok {
			t.Errorf("%s: an existing deployment must not get an image", tc.name)
		}
	}
	base.Kubernetes = nil
	base.Manager = ManagerFacts{Image: "mgr:v1", ReadyLatestLeader: true}
	if d := Decide(base); len(d.AgentImage) != 0 {
		t.Fatalf("unknown kubernetes facts must not approve images: %v", d.AgentImage)
	}
}

func addPod(s Snapshot, g PgBouncerGroup, p PodFacts) {
	gf := s.Kubernetes.Groups[g]
	gf.Pods = append(gf.Pods, p)
	s.Kubernetes.Groups[g] = gf
}

// writer 창의 Ack 수렴은 Ready 가 아니고 Ack 도 없는 Pod(노드가 없어 Pending 인 Pod 등)를 기다리지 않는다.
// Ready 인데 Ack 가 없는 Pod 는 트래픽을 받으므로 기다린다(5.2).
func TestWriterWindowSkipsPendingPodWithoutAck(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepStarted)
	w.commit(d, true, 100*time.Millisecond)

	s := w.snapshot()
	addPod(s, writerGroup, PodFacts{Name: "writer-b", Ready: true, AckState: AckAbsent})
	wantCursor(t, Decide(s), PhaseSwitch, StepStarted)

	s = w.snapshot()
	addPod(s, writerGroup, PodFacts{Name: "writer-b", AckState: AckAbsent})
	wantCursor(t, Decide(s), PhaseSwitch, StepDone)

	// 그룹의 유일한 Pod 가 Pending(Ready 아님, Ack 없음)이어도 기다리지 않는다. 노드가 없는 그룹의 창이 끝나야 한다.
	s = w.snapshot()
	gf := s.Kubernetes.Groups[writerGroup]
	gf.Pods = []PodFacts{{Name: "writer-p", AckState: AckAbsent}}
	s.Kubernetes.Groups[writerGroup] = gf
	wantCursor(t, Decide(s), PhaseSwitch, StepDone)
}

// cursor 시각과 RDS 하한은 status 저장 정밀도(초)로 올림해 적는다. status 를 다시 읽은 tick 도 같은 하한을 보고,
// 이전 writer 가 사라지기 전에 시작한 RDS 회차를 "아직 있다" 의 근거로 받지 않는다(5.4).
func TestWriterWindowTimesSurviveStatusRoundTrip(t *testing.T) {
	w := failoverWorld()
	w.readers = []string{"orders-3"} // 이전 writer orders-1 이 topology 에서 사라졌다
	delete(w.health, "orders-1")
	w.now = t0.Add(300 * time.Millisecond)
	snapshot := func() Snapshot {
		s := w.snapshot()
		src := s.Discovery[observation.LaneSource]
		src.Missing = map[string]observation.Missing{"orders-1": {Count: 1, Since: t0.Add(200 * time.Millisecond)}}
		s.Discovery[observation.LaneSource] = src
		return s
	}
	// commit 은 runtime 의 status 왕복을 흉내 낸다: metav1.Time 은 초 아래를 버린다.
	commit := func(d Decision) {
		w.commit(d, true, 100*time.Millisecond)
		c := *w.transition
		c.Since, c.OpenedAt = c.Since.Truncate(time.Second), c.OpenedAt.Truncate(time.Second)
		wp := *c.Writer
		wp.RefreshAfter = wp.RefreshAfter.Truncate(time.Second)
		c.Writer = &wp
		w.transition = &c
	}
	d := Decide(snapshot())
	c := wantCursor(t, d, PhaseSwitch, StepStarted)
	if want := t0.Add(time.Second); !c.Since.Equal(want) || !c.OpenedAt.Equal(want) {
		t.Fatalf("since=%s opened=%s, want both %s", c.Since, c.OpenedAt, want)
	}
	commit(d)
	d = Decide(snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)
	commit(d)
	d = Decide(snapshot())
	if c = wantCursor(t, d, PhaseSwitch, StepDone); !c.Writer.RefreshAfter.Equal(t0.Add(time.Second)) {
		t.Fatalf("refresh lower bound = %s, want %s", c.Writer.RefreshAfter, t0.Add(time.Second))
	}
	commit(d)
	// 부재를 본 시각보다 앞서, 같은 초 안에서 시작한 회차. 그때의 inventory 에는 orders-1 이 아직 있다.
	w.rds = &observation.RDS{LastSuccess: &observation.RDSRound{Outcome: observation.RDSSuccess,
		StartedAt: t0.Add(100 * time.Millisecond), ObservedAt: t0.Add(150 * time.Millisecond),
		Instances: []observation.Instance{{Identifier: "orders-1", Status: "available"},
			{Identifier: "orders-2", Status: "available"}, {Identifier: "orders-3", Status: "available"}}}}
	d = Decide(snapshot())
	if c = wantCursor(t, d, PhaseSwitch, StepDone); c.Writer.RefreshResolved || d.RefreshRDS.IsZero() {
		t.Fatalf("a round started before the absence must not resolve the refresh: resolved=%v refresh=%v",
			c.Writer.RefreshResolved, d.RefreshRDS)
	}
}

// Switch/Done 에서 어느 reader 그룹도 목록을 만들 수 없으면 창이 만료될 때까지 기다린 뒤 reader Receipt 없이 Settle 로
// 가서 끝낸다. 현행 reader 게시는 그대로 남는다(5.5, D-90).
func TestWriterWindowEndsWithoutReaderListsAfterExpiry(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	done := wantCursor(t, d, PhaseSwitch, StepDone)
	// discovery에 reader가 없고 단일 writer에도 연결할 수 없다.
	w.readers = nil
	delete(w.health, "orders-1")
	down := probeState{reachable: false, steadySince: t0.Add(-time.Hour)}
	w.health["orders-2"], w.health["orders-3"] = down, down
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)

	w.commit(d, true, 0)
	w.now = done.Since.Add(writerChangeTimeout)
	d = Decide(w.snapshot())
	c := wantCursor(t, d, PhaseSettle, StepStarted)
	for g := range c.Writer.Published {
		if g.Role == RoleReader {
			t.Fatalf("no reader Receipt expected: %v", SortedGroups(c.Writer.Published))
		}
	}
	if _, ok := d.Publish[defaultReaderGroup]; ok {
		t.Fatal("the current reader list must stay as published")
	}
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	if c = wantCursor(t, d, PhaseSettle, StepDone); c.EndedAt.IsZero() {
		t.Fatal("the window must end")
	}
}

// Settle 중 Receipt 를 남긴 reader 그룹이 모두 spec 에서 빠지면 새로 더한 그룹을 기다리지 않고 창을 끝낸다(5.5).
func TestSettleEndsWhenEveryReceiptGroupLeftSpec(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	for i := 0; i < 2; i++ {
		w.commit(d, true, 100*time.Millisecond)
		d = Decide(w.snapshot())
	}
	wantCursor(t, d, PhaseSettle, StepStarted)
	w.commit(d, false, 100*time.Millisecond)
	// 기본 reader 를 끄고 analytics 를 지운 뒤 reporting 그룹을 새로 더했다.
	w.groups = []ReaderGroupOptions{{Name: "reporting"}}
	delete(w.published, defaultReaderGroup)
	delete(w.published, analyticsGroup)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSettle, StepDone)
}

// ReaderFallback 은 이번 tick 의 게시 의도가 아니라 기본 reader 그룹의 실제 게시(현행 key)를 따른다.
func TestReaderFallbackFollowsPublishedKey(t *testing.T) {
	// 현행 key 가 writer 하나뿐이면 게시하지 않는 tick(gate 닫힘)에도 참이다.
	w := stableWorld()
	w.published[defaultReaderGroup] = pubf(5, "orders-1")
	w.acked[defaultReaderGroup] = 5
	s := w.snapshot()
	s.CR.SpecRejected = []string{"spec.pgbouncer.config: invalid"}
	if c := condition(Decide(s), CondReaderFallback); !c.Status || c.Reason != ReasonWriterInReaders {
		t.Fatalf("published fallback under a closed gate: %+v", c)
	}
	// 의도만 fallback 으로 바뀐 tick 에는 아직 거짓이다. 게시가 key 에 닿은 다음 tick 부터 참이다.
	w = stableWorld()
	w.readers = nil
	d := Decide(w.snapshot())
	wantPublish(t, d, defaultReaderGroup, 5, "orders-1")
	if c := condition(d, CondReaderFallback); c.Status {
		t.Fatalf("fallback before the key is written: %+v", c)
	}
	w.commit(d, true, time.Second)
	if c := condition(Decide(w.snapshot()), CondReaderFallback); !c.Status {
		t.Fatalf("fallback after the key is written: %+v", c)
	}
}

// Manager 가 만들 수 없는 모양의 cursor(종류에 맞는 payload 없음·writer 창이 갖지 않는 단계·모르는 종류)는 실패로 닫고
// 이유를 남긴다. 그대로 두면 어느 시나리오도 전진시키지 못해 failover 추종·회수·교체가 함께 멈춘다.
func TestMalformedCursorClosedAsFailed(t *testing.T) {
	for name, c := range map[string]*Cursor{
		"writer change without payload": {Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted},
		"writer change at a blue/green step": {Transition: TransitionWriterChange, Phase: PhaseResume, Step: StepStarted,
			Writer: &WriterChangePayload{NewWriter: host("orders-1")}},
		"writer change without a writer receipt": {Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted,
			Writer: &WriterChangePayload{NewWriter: host("orders-1")}},
		"writer change with a writer receipt without hosts": {Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted,
			Writer: &WriterChangePayload{NewWriter: host("orders-1"),
				Published: map[PgBouncerGroup]Receipt{writerGroup: {ContractVersion: 1, Generation: 7, Port: 5432, Mode: ModeReload}}}},
		"blue/green at an unknown step": {Transition: TransitionBlueGreen, Phase: PhaseSwitch, Step: "Paused",
			BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1"}},
		"blue/green at an unknown phase": {Transition: TransitionBlueGreen, Phase: "Verify", Step: StepStarted,
			BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1"}},
		"blue/green at a step the phase does not have": {Transition: TransitionBlueGreen, Phase: PhaseConfirm, Step: StepDone,
			BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1"}},
		"unknown kind": {Transition: "Mystery", Phase: PhaseSwitch, Step: StepStarted},
	} {
		w := stableWorld()
		c.Since, c.OpenedAt = t0, t0
		w.transition = c
		d := Decide(w.snapshot())
		if got := d.Status.Transition; got.Active() || got.Exit != ExitFailed || !hasReason(d, "transition closed as failed") {
			t.Fatalf("%s: cursor=%+v reasons=%v", name, got, d.Gate.Reasons)
		}
	}
}

// spec 밖 그룹(apply 가 지울 정리 대상)의 깨진 key·옛 Contract Pod 는 gate 와 불일치의 근거가 아니다(D-91).
func TestSpecOutsideGroupIgnored(t *testing.T) {
	s := stableWorld().snapshot()
	legacy := PgBouncerGroup{Role: RoleReader, Name: "legacy"}
	s.Kubernetes.Groups[legacy] = GroupFacts{
		ConfigMap:  &ConfigMapFacts{Current: &PublishedFacts{Broken: true}},
		Deployment: &DeploymentFacts{},
		Pods:       []PodFacts{{Name: "legacy-a", Ready: true, AckState: AckVersion}},
	}
	d := Decide(s)
	if d.Gate.State != GateOpen || !d.Workload {
		t.Fatalf("gate=%s reasons=%v", d.Gate.State, d.Gate.Reasons)
	}
	if _, ok := d.Publish[legacy]; ok {
		t.Fatal("published a group outside the spec")
	}
}

// B 게시가 나가기 전에 writer 가 A 로 돌아와 연 새 창에는 기다릴 이전 writer 가 없다. 현행 게시가 이미 A 이므로
// 30초 만료를 기다리지 않고 Switch/Done 다음 tick 에 Settle 로 간다(5.4·5.6).
func TestWriterWindowAfterRevertDoesNotWaitForItself(t *testing.T) {
	w := failoverWorld()
	d := Decide(w.snapshot())
	wantPublish(t, d, writerGroup, 8, "orders-2")
	w.transition = d.Status.Transition // 게시는 아직 key 에 쓰이지 않았다
	w.now = w.now.Add(100 * time.Millisecond)
	w.writer, w.readers = "orders-1", []string{"orders-2", "orders-3"}
	w.health["orders-1"], w.health["orders-2"] = up(false), up(true)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepStarted)
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSwitch, StepDone)
	w.commit(d, true, 100*time.Millisecond)
	d = Decide(w.snapshot())
	wantCursor(t, d, PhaseSettle, StepStarted)
}

// 현행 key 없이 옛 Contract key 만 있는 그룹도 report 에 보존 key 를 남긴다(cutover 가 현행 key 를 더하기 전).
func TestReportShowsRetainedKeysWithoutCurrentKey(t *testing.T) {
	d := Decide(oldContractSnapshot())
	want := PublishedReport{RetainedContracts: []int32{0}}
	for _, g := range []PgBouncerGroup{writerGroup, defaultReaderGroup} {
		if got := d.Status.Report.Published[g.String()]; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s published report = %+v, want %+v", g, got, want)
		}
	}
}

// 모르는 Phase 의 활성 Blue/Green cursor 는 settle 로 투영하지 않는다(§5.11 8단계 표의 "그 밖 → normal").
// spec 이 거부된 tick 에는 topology 가 cursor 를 건드리지 않으므로 손으로 고친 Phase 가 그대로 계획까지 온다.
func TestPlanPhaseUnknownBlueGreenPhaseIsNotSettle(t *testing.T) {
	s := stableWorld().snapshot()
	s.CR.SpecRejected = []string{"spec.pgbouncer.config: invalid"}
	s.Transition = &Cursor{Transition: TransitionBlueGreen, Phase: "Verify", Step: StepStarted, Since: t0, OpenedAt: t0,
		BlueGreen: &BlueGreenPayload{DeploymentIdentifier: "bgd-1"}}
	d := Decide(s)
	if !d.Status.Transition.Active() {
		t.Fatal("fixture: a rejected spec must leave the cursor as it is")
	}
	if d.Observation.Phase != observation.PhaseNormal {
		t.Fatalf("plan phase = %s, want %s", d.Observation.Phase, observation.PhaseNormal)
	}
}
