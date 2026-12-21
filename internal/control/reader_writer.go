package control

import (
	"sort"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// writerChangeTimeout 은 Switch/Done 의 Since 부터 이전 writer 의 복귀를 기다리는 내부 상수다.
// CR field 도 process flag 도 아니다. 1차 설계가 일반 failover 창을 30초로 고정했다.
const writerChangeTimeout = 30 * time.Second

var (
	writerGroup        = PgBouncerGroup{Role: RoleWriter}
	defaultReaderGroup = PgBouncerGroup{Role: RoleReader}
)

func readerOptions(o Options, g PgBouncerGroup) (ReaderGroupOptions, bool) {
	if g.Role != RoleReader {
		return ReaderGroupOptions{}, false
	}
	for _, rg := range o.ReaderGroups {
		if rg.Name == g.Name {
			return rg, true
		}
	}
	return ReaderGroupOptions{}, false
}

// selectMembers 는 그룹 하나의 후보 server_id 목록이다(4.2).
// 현재 writer 를 빼고, zone 이 있으면 그 AZ 의 멤버만 남기고, include 교집합과 exclude 차집합을 적용한다.
// zone 까지 통과한 멤버가 없고 NoZoneMatchAnyZone 이면 zone 조건만 빼고 다시 고른다.
// 아직 health gate 를 지나지 않았다. ok=false 는 zone 을 쓴 그룹인데 RDS AZ 자료가 없거나, 그 zone 의 멤버가 없는데
// AZ 를 모르는 후보가 남았다는 뜻이다. 그때 호출한 쪽은 그 그룹의 목록을 새로 만들지 않는다(D-90).
// ok=true 에 빈 목록이면 조건을 통과한 멤버가 확실히 없다. 처음 보는 멤버의 Refresh 하한은 zoneRefresh 가 낸다.
func selectMembers(t Tick, g PgBouncerGroup) (ids []string, ok bool) {
	ev := t.Evidence
	rg, found := readerOptions(t.Options, g)
	if !found || ev.SourceCurrent == nil {
		return nil, false
	}
	if rg.Zone != "" && len(ev.MemberZones) == 0 {
		return nil, false
	}
	var include map[string]bool
	if len(rg.Include) > 0 {
		include = make(map[string]bool, len(rg.Include))
		for _, n := range rg.Include {
			include[n] = true
		}
	}
	exclude := make(map[string]bool, len(rg.Exclude))
	for _, n := range rg.Exclude {
		exclude[n] = true
	}
	readers := ev.SourceCurrent.Topology.Readers
	pick := func(zone string) []string {
		out := make([]string, 0, len(readers))
		for _, id := range readers {
			if id == ev.Writer {
				continue
			}
			if zone != "" && ev.MemberZones[id] != zone {
				continue
			}
			if include != nil && !include[id] {
				continue
			}
			if exclude[id] {
				continue
			}
			out = append(out, id)
		}
		return out
	}
	ids = pick(rg.Zone)
	if len(ids) == 0 && rg.Zone != "" {
		// AZ 를 모르는 후보가 그 zone 에 있을 수 있다. 넓히지도, 멤버가 없다고 단정하지도 않는다.
		wide := pick("")
		for _, id := range wide {
			if ev.MemberZones[id] == "" {
				return nil, false
			}
		}
		if rg.NoZoneMatch == NoZoneMatchAnyZone {
			ids = wide
		}
	}
	sort.Strings(ids)
	return ids, true
}

// zoneRefresh 는 zone 을 쓴 그룹이 있을 때 AZ 를 모르는 처음 보는 멤버의 RDS 회차 하한이다(4.3).
// 하한 뒤에 시작한 성공 회차가 이미 있으면 같은 요청을 반복하지 않는다. 없으면 zero 다.
func zoneRefresh(t Tick) time.Time {
	ev := t.Evidence
	usesZone := false
	for _, rg := range t.Options.ReaderGroups {
		if rg.Zone != "" {
			usesZone = true
			break
		}
	}
	if !usesZone || ev.SourceCurrent == nil {
		return time.Time{}
	}
	var after time.Time
	for _, id := range ev.SourceCurrent.Topology.Readers {
		if id == ev.Writer || ev.MemberZones[id] != "" {
			continue
		}
		seen, ok := ev.FirstSeen[id]
		if !ok || seen.IsZero() {
			continue
		}
		if ev.RDSSuccess != nil && ev.RDSSuccess.StartedAt.After(seen) {
			continue // 하한 뒤의 성공 회차가 답했다. 다시 당기지 않는다
		}
		if seen.After(after) {
			after = seen
		}
	}
	return after
}

func inHosts(p *PublishedFacts, host string) bool {
	if p == nil || p.Broken {
		return false
	}
	for _, h := range p.Hosts {
		if h == host {
			return true
		}
	}
	return false
}

// fallbackWriter 는 healthy reader 가 없는 기본 그룹이 writer 를 게시할지다. health gate 처럼 방향이 있다 —
// 이미 writer 를 게시 중이면 unhealthy 가 확정될 때까지 두고, 아니면 Fresh 하게 도달했을 때만 옮긴다.
// 거부권은 방향과 무관하게 바로 적용한다. known=false 는 writer 의 상태를 몰라 현행 게시를 바꿀 근거가 없다는 뜻이다.
// 호출한 쪽이 writer 확정(WriterPresent)과 port 를 먼저 확인한다.
func fallbackWriter(ev Evidence, cur *PublishedFacts) (host string, use, known bool) {
	host = ev.Endpoints[ev.Writer]
	mh := ev.Health[ev.Writer]
	switch {
	case host == "" || writerVetoed(ev):
		return "", false, true
	case inHosts(cur, host):
		return host, !mh.failed, true
	case mh.Known:
		return host, mh.Reachable, true
	case cur == nil:
		// 첫 게시에는 probe 가 아직 없어도 이번 회차에 확인한 단일 writer 를 쓴다.
		_, confirmed := confirmedWriter(ev)
		return host, confirmed, true
	}
	return "", false, false
}

// writerVetoed 는 monitor 의 거부권이다. Fresh 하게 도달했고 읽기 전용이거나 복구 중이면 그 writer 의 게시를 거부한다.
func writerVetoed(ev Evidence) bool {
	mh := ev.Health[ev.Writer]
	return mh.Known && mh.Reachable && (mh.ReadOnly || mh.InRecovery)
}

// readerCandidates는 그룹별 건강한 reader를 우선한다. 건강한 reader가 없으면 기본 그룹은 NoHealthyReader를 따르고,
// 추가 그룹은 마지막 성공 회차의 reader를 모두 쓴다. fallback은 기본 그룹에 writer를 대신 넣었다는 뜻이다.
// ok=false 는 게시할 후보를 만들 수 없다는 뜻이므로 호출한 쪽이 그 그룹의 현재 게시를 그대로 두어야 한다.
func readerCandidates(t Tick, g PgBouncerGroup) (hosts []string, fallback bool, ok bool) {
	return readerCandidatesExcept(t, g, "")
}

func readerCandidatesExcept(t Tick, g PgBouncerGroup, skip string) (hosts []string, fallback bool, ok bool) {
	ev := t.Evidence
	if ev.WriterState != WriterPresent || ev.Port == 0 {
		return nil, false, false
	}
	ids, ok := selectMembers(t, g)
	if !ok {
		return nil, false, false
	}
	cur := ev.Published[g]
	if len(ids) == 0 {
		// 조회 실패나 필터 결과가 아니라 writer만 있는 토폴로지여야 한다.
		if g != defaultReaderGroup || len(ev.SourceCurrent.Topology.Readers) != 0 {
			return nil, false, false
		}
		if wh, use, _ := fallbackWriter(ev, cur); use {
			return []string{wh}, true, true
		}
		return nil, false, false
	}
	eligible, healthy := splitReaders(t, g, ids, skip)
	if len(healthy) == 0 {
		if len(eligible) == 0 {
			// writer 창 안에서 이전 writer 만 남은 기본 그룹은 writer 만 있는 토폴로지와 같다(2-node failover).
			if g == defaultReaderGroup && skip != "" {
				if wh, use, _ := fallbackWriter(ev, cur); use {
					return []string{wh}, true, true
				}
			}
			return nil, false, false
		}
		if g == defaultReaderGroup && t.Options.NoHealthyReader != NoHealthyReaderAllReaders {
			wh, use, known := fallbackWriter(ev, cur)
			if use {
				return []string{wh}, true, true
			}
			if !known {
				return nil, false, false
			}
		}
		// writer가 거부되거나 닿지 않으면 reader 전부로 내려간다. 둘 다 없는 것보다 회복 경로가 남는다.
		for i, id := range eligible {
			eligible[i] = ev.Endpoints[id]
		}
		return eligible, false, true
	}
	if g == defaultReaderGroup && t.Options.WriterIsAlsoReader {
		if wh := ev.Endpoints[ev.Writer]; wh != "" && !writerVetoed(ev) && healthyIn(ev.Health[ev.Writer], inHosts(cur, wh)) {
			healthy = append(healthy, ev.Writer)
			sort.Strings(healthy)
		}
	}
	for i, id := range healthy {
		healthy[i] = ev.Endpoints[id]
	}
	return healthy, false, true
}

// splitReaders 는 그룹 조건을 통과한 ids 를 둘로 나눈다. eligible 은 승격이 확인되지 않은 전부, healthy 는 그중
// health gate 를 지난 것이고 둘 다 server_id 다. gate 는 그룹마다 따로 본다 — 그 그룹의 게시 목록 안이면 unhealthy
// 확정 전까지, 밖이거나 복구를 기다리는 중이면(readerRecovery) recovered 확정 뒤에만 healthy 다.
// health 만 완화한다. 역할·그룹 필터를 통과하지 못한 멤버는 eligible 에도 없다. ids 의 배열을 다시 쓴다.
func splitReaders(t Tick, g PgBouncerGroup, ids []string, skip string) (eligible, healthy []string) {
	ev := t.Evidence
	cur, pending := ev.Published[g], ev.readerRecovery[g]
	eligible = ids[:0]
	healthy = make([]string, 0, len(ids)+1)
	for _, id := range ids {
		host := ev.Endpoints[id]
		if id == skip || host == "" {
			continue
		}
		mh := ev.Health[id]
		if mh.Known && mh.Reachable && !mh.ReadOnly && !mh.InRecovery {
			continue // probe가 discovery보다 먼저 승격을 확인했다.
		}
		eligible = append(eligible, id)
		if healthyIn(mh, inHosts(cur, host) && !pending[host]) {
			healthy = append(healthy, id)
		}
	}
	return eligible, healthy
}

// readerRecovery 는 다음 tick 이 복구 임계값을 요구할 reader host 다(그룹별). healthy reader 가 하나도 없는 그룹은 후보
// 전부를 health 와 무관하게 게시할 수 있다. 그 host 를 다음 tick 에 목록 안으로 보면 첫 성공 하나로 목록이 그 한 대로
// 줄어든다. 그래서 healthy 가 없던 tick 의 후보는 recovered 가 확정될 때까지 남긴다.
// Blue/Green 전환이 target IP 를 게시한 뒤로는 비운다. 그 뒤 게시되는 이름은 좌표 신원으로 확인한 것이다. 게시 전에는
// 판단하지 않고 그대로 둔다 — 게시 전에 끝난 전환은 목록을 바꾸지 않는다. cursor 는 이 tick 이 커밋할 값이다.
func readerRecovery(s Snapshot, t Tick, cursor *Cursor) map[PgBouncerGroup]map[string]bool {
	ev := t.Evidence
	inBG := false
	for _, c := range []*Cursor{s.Transition, cursor} {
		if bg := activeBlueGreen(c); bg != nil {
			if len(bg.TargetIPPublished) > 0 {
				return nil
			}
			inBG = true
		}
	}
	if inBG || !ev.KubernetesKnown || ev.WriterState != WriterPresent {
		return s.ReaderRecovery // 게시 목록이나 역할을 모르는 tick 에는 판단하지 않는다
	}
	skip := ""
	if cursor.Active() && cursor.Transition == TransitionWriterChange && cursor.Writer != nil && cursor.Writer.OldWriter != "" {
		skip = memberByHost(ev, cursor.Writer.OldWriter)
	}
	var out map[PgBouncerGroup]map[string]bool
	for _, rg := range t.Options.ReaderGroups {
		g := PgBouncerGroup{Role: RoleReader, Name: rg.Name}
		prev := s.ReaderRecovery[g]
		wait := prev
		if ids, ok := selectMembers(t, g); ok {
			wait = nil
			eligible, healthy := splitReaders(t, g, ids, skip)
			for _, id := range eligible {
				host := ev.Endpoints[id]
				if len(healthy) > 0 && !(prev[host] && !ev.Health[id].recovered) {
					continue
				}
				if wait == nil {
					wait = make(map[string]bool, len(eligible))
				}
				wait[host] = true
			}
		}
		if len(wait) > 0 {
			if out == nil {
				out = make(map[PgBouncerGroup]map[string]bool, len(t.Options.ReaderGroups))
			}
			out[g] = wait
		}
	}
	return out
}

// tlsOverride 는 이 tick 의 게시가 실을 TLS override 다. 준비 묶음이 있으면 require, 아니면 사용자 설정 그대로다.
func tlsOverride(t Tick) string {
	return bgPrepareTLS(t.Collect.BlueGreen)
}

func sameHosts(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// sameContent 는 번호를 뺀 다섯 값과 설정 변경 여부로 내용이 같은지 본다(6.1).
// TLS 는 실효 값끼리 견준다 — 게시물에는 override 와 사용자 설정이 같은 자리에 실리므로,
// 의도에 override 가 없으면 그 그룹의 사용자 설정(specTLS)이 게시될 값이다.
func sameContent(cur *PublishedFacts, settingsChanged bool, want Publication, specTLS string) bool {
	return cur != nil && !cur.Broken && !settingsChanged &&
		sameHosts(cur.Hosts, want.Hosts) && cur.Port == want.Port && cur.Mode == want.Mode &&
		cur.ServerTLSMode == effectiveTLS(want.ServerTLSMode, specTLS) && cur.SkipReloadAfter == want.SkipReloadAfter
}

// effectiveTLS 는 게시물에 실릴 server_tls_sslmode 다. apply.Desired 가 override 로 사용자 설정을 덮는 규칙과 같다.
func effectiveTLS(override, spec string) string {
	if override != "" {
		return override
	}
	return spec
}

// proposeGeneration 은 이 tick 에 게시할 desiredGeneration 이다(6.1).
// cur 은 그 그룹의 현행 Contract key 이고, nil 이면 첫 게시라 1 을 돌려준다.
// settingsChanged 는 ev.SettingsChanged[g] 의 값이고, 항목이 없으면 false 를 넘긴다.
// want 는 이 tick 에 게시하려는 내용이다. Generation field 는 읽지 않는다 — 그 값을 정하는 것이 이 함수다.
func proposeGeneration(cur *PublishedFacts, settingsChanged bool, want Publication, specTLS string) int64 {
	if cur == nil || cur.Broken || cur.Generation < 1 {
		return 1
	}
	if sameContent(cur, settingsChanged, want, specTLS) {
		return cur.Generation
	}
	return cur.Generation + 1
}

// numbered 는 게시 의도에 이 tick 의 번호를 채운다.
func numbered(t Tick, g PgBouncerGroup, pub Publication) Publication {
	pub.ContractVersion = t.ContractVersion
	pub.Generation = proposeGeneration(t.Evidence.Published[g], t.Evidence.SettingsChanged[g], pub, t.Evidence.SpecServerTLS[g])
	return pub
}

// stablePublication 은 hosts 로 안정 게시 의도를 만든다. host 와 port 가 현행과 같으면 현행 mode 를 유지해
// 같은 사실에서 새 세대가 생기지 않게 한다. source port 를 모르는 tick 에는 현행 port 를 쓴다 — 그런 tick 에 게시하는
// 것은 그룹을 닫는 빈 목록뿐이다.
func stablePublication(t Tick, g PgBouncerGroup, hosts []string) Publication {
	ev := t.Evidence
	port := int32(ev.Port)
	if cur := ev.Published[g]; port == 0 && cur != nil {
		port = cur.Port
	}
	pub := Publication{Hosts: hosts, Port: port, Mode: ModeReload, ServerTLSMode: tlsOverride(t)}
	// 현행 mode 는 내용이 현행과 같아 새 세대가 생기지 않을 때만 물려받는다. TLS 만 바꾼 새 세대가 reloadKill 을
	// 물려받으면 Agent 가 TLS 변경으로 close_needed 가 된 server 의 client 를 끊는다(5.14 sweep).
	if cur := ev.Published[g]; cur != nil && !cur.Broken && cur.Mode != "" {
		want := pub
		want.Mode = cur.Mode
		if sameContent(cur, ev.SettingsChanged[g], want, ev.SpecServerTLS[g]) {
			pub.Mode = cur.Mode
		}
	}
	return numbered(t, g, pub)
}

// readerList 는 reader 그룹 g 가 이 tick 에 게시할 목록이다. ok=false 면 현행 게시를 둔다.
// 추가 그룹의 현행 목록에 writer 나 Blue/Green 이 남긴 IP 가 있으면 후보가 없어도 그 host 를 뺀다. 후보를 모르면
// 현행 목록에서 그 host 만 빼고, 후보가 확실히 없거나 남는 host 가 없으면 빈 목록으로 그룹을 닫는다. traffic
// 게이트는 새 접속만 막으므로, 이미 붙은 client 와 Service 에서 빠지기 직전에 들어온 접속이 writer 나 IP 로 가지
// 않게 PgBouncer 에서 database 를 내린다. 빈 목록은 후보가 다시 생길 때까지 그대로다.
func readerList(t Tick, g PgBouncerGroup, skip string) (hosts []string, ok bool) {
	hosts, _, known := readerCandidatesExcept(t, g, skip)
	if known && len(hosts) > 0 {
		return hosts, true
	}
	ev := t.Evidence
	cur := ev.Published[g]
	if g == defaultReaderGroup || cur == nil || cur.Broken {
		return nil, false
	}
	var rest []string
	stale := false
	for _, h := range cur.Hosts {
		if ev.isWriterHost(h) || isIPHost(h) {
			stale = true
			continue
		}
		rest = append(rest, h)
	}
	if !stale {
		return nil, false
	}
	if known {
		return []string{}, true
	}
	return rest, true
}

// noReader 는 추가 그룹 g 에 넣을 reader 가 확실히 없는지다. 모름(writer 미확정, AZ 자료 없음, endpoint 이름 없음,
// Blue/Green 전환 중의 임시 이름)은 아니다.
func noReader(t Tick, g PgBouncerGroup) bool {
	ev := t.Evidence
	if g == defaultReaderGroup || ev.WriterState != WriterPresent || ev.Port == 0 || activeBlueGreen(t.Cursor) != nil {
		return false
	}
	ids, ok := selectMembers(t, g)
	if !ok {
		return false
	}
	for _, id := range ids {
		if ev.Endpoints[id] == "" {
			return false
		}
	}
	eligible, _ := splitReaders(t, g, ids, "")
	return len(eligible) == 0
}

// readerPublications 는 이 tick 에 게시할 reader 그룹별 게시 의도다(4.1).
// 목록을 만들 수 없는 그룹은 map 에 넣지 않는다 — 그 그룹은 현행 게시를 유지한다.
func readerPublications(t Tick, groups []PgBouncerGroup) map[PgBouncerGroup]*Publication {
	out := make(map[PgBouncerGroup]*Publication, len(groups))
	for _, g := range groups {
		if g.Role != RoleReader {
			continue
		}
		hosts, ok := readerList(t, g, "")
		if !ok {
			continue
		}
		pub := stablePublication(t, g, hosts)
		out[g] = &pub
	}
	return out
}

// writerPublication 은 안정 tick 에 게시할 writer 그룹의 게시 의도다.
// 현행 key 에 writer 게시가 있고 writer 전환이 열리지 않은 경우에만 쓴다 — 첫 게시는 openWriterChange 가 만든다.
func writerPublication(t Tick) Publication {
	cur := t.Evidence.Published[writerGroup]
	return stablePublication(t, writerGroup, append([]string(nil), cur.Hosts...))
}

// 차단한 Pod에 승격 전 목록이 남아 있으면 ConfigMap만 바뀌어도 다시 열면 안 된다.
func (ev *Evidence) waitingForReaderReload(g PgBouncerGroup) bool {
	cur := ev.Published[g]
	if g == defaultReaderGroup || cur == nil || cur.Broken {
		return false
	}
	for _, pod := range ev.Serving[g] {
		if pod.TrafficOff && pod.Ready && (pod.AckState != AckOK || pod.AckGeneration != cur.Generation) {
			return true
		}
	}
	return false
}

// trafficVerdicts 는 reader 그룹별 traffic 게이트 판정이다(4.10).
// 모든 reader 그룹이 false 면 도달성 때문에 꺼진 그룹만 다시 연다(D-93).
func trafficVerdicts(t Tick, groups []PgBouncerGroup) (verdicts map[PgBouncerGroup]bool, allBad bool) {
	verdicts = make(map[PgBouncerGroup]bool, len(groups))
	readers := 0
	allBad = true
	for _, g := range groups {
		if g.Role != RoleReader {
			continue
		}
		if t.Evidence.Published[g] == nil && len(t.Evidence.RetainedKeys[g]) > 0 {
			continue // Contract 전환이 아직 이 그룹에 오지 않았다. 판정할 현행 목록이 없으니 label 을 그대로 둔다
		}
		readers++
		v := t.Evidence.Traffic[g] && !t.Evidence.waitingForReaderReload(g)
		verdicts[g] = v
		if v {
			allBad = false
		}
	}
	if readers == 0 {
		return verdicts, false
	}
	if allBad {
		for g := range verdicts {
			verdicts[g] = !t.Evidence.writerBlocked[g] && !t.Evidence.closed(g) && !t.Evidence.waitingForReaderReload(g)
		}
	}
	return verdicts, allBad
}

// readerNoShrink 는 writer 창 안의 그룹 하나의 reader 목록이다(5.3).
// cur 의 순서를 그대로 앞에 두고, 현재 건강 후보 중 없는 이름만 뒤에 붙이며 중복을 제거한다.
func readerNoShrink(t Tick, g PgBouncerGroup, cur *PublishedFacts) []string {
	var out []string
	seen := map[string]bool{}
	if cur != nil && !cur.Broken {
		out = make([]string, 0, len(cur.Hosts)+2)
		for _, h := range cur.Hosts {
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
			}
		}
	}
	// 이전 writer는 복귀가 확인돼 창이 닫힐 때만 새 reader로 편입한다.
	old := memberByHost(t.Evidence, t.Cursor.Writer.OldWriter)
	hosts, fallback, ok := readerCandidatesExcept(t, g, old)
	if !ok {
		return out
	}
	if fallback && len(out) > 0 {
		// fallback writer 는 이미 목록이 있는 그룹에 덧붙이지 않는다. 이전 writer 하나만 가리키던 목록은 그 fallback 이
		// 옮겨 간 것이므로 새 writer 로 바꾼다.
		if len(out) == 1 && out[0] == t.Cursor.Writer.OldWriter {
			return hosts
		}
		return out
	}
	for _, h := range hosts {
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	return out
}

// writerMode 는 writer 전환의 적용 방법이다. PAUSE 계열을 쓰지 않는다(5.2).
func writerMode(o Options) Mode {
	if o.DropOldWriterConnections {
		return ModeReloadKill
	}
	return ModeReload
}

func receiptOf(p Publication) Receipt {
	return Receipt{
		ContractVersion: p.ContractVersion, Generation: p.Generation, Hosts: append([]string(nil), p.Hosts...),
		Port: p.Port, Mode: p.Mode, ServerTLSMode: p.ServerTLSMode, SkipReloadAfter: p.SkipReloadAfter,
	}
}

// replay 는 Receipt 내용으로 이 tick 의 게시 의도를 만든다. 번호만 관측에서 다시 계산한다.
func replay(t Tick, g PgBouncerGroup, r Receipt) Publication {
	return numbered(t, g, Publication{
		Hosts: append([]string(nil), r.Hosts...), Port: r.Port, Mode: r.Mode,
		ServerTLSMode: r.ServerTLSMode, SkipReloadAfter: r.SkipReloadAfter,
	})
}

// converged 는 그룹의 serving Pod 전부가 (현행 Contract, gen) 을 Ack 했는지다. Pod 가 없으면 수렴이 아니다.
func converged(t Tick, g PgBouncerGroup, contract int32, gen int64) bool {
	if contract != t.ContractVersion {
		return false
	}
	serving := t.Evidence.Serving[g]
	if len(serving) == 0 {
		return false
	}
	for _, p := range serving {
		if p.AckState != AckOK || p.AckGeneration != gen {
			return false
		}
	}
	return true
}

// windowConverged 는 writer 창의 Started → Done 수렴 확인이다(5.2). converged 와 같되, Ready 가 아니고 Ack 도 없는
// (AckAbsent) Pod 는 기다리지 않는다 — 트래픽을 받지 않는 Pod(노드가 없어 Pending 인 Pod 등)가 창을 붙들면 그동안
// 회수·교체·Blue/Green 입구가 함께 멈춘다. 그런 Pod 는 뜨면서 그때의 최신 게시를 읽는다.
// serving Pod 가 하나도 없으면 수렴이 아니다(아직 Pod 가 만들어지지 않았다). Pod 가 있는데 모두 그런 Pod 면 트래픽을
// 받는 Pod 가 없어 기다릴 것이 없으므로 수렴으로 본다.
func windowConverged(t Tick, g PgBouncerGroup, contract int32, gen int64) bool {
	if contract != t.ContractVersion {
		return false
	}
	serving := t.Evidence.Serving[g]
	if len(serving) == 0 {
		return false
	}
	for _, p := range serving {
		if !p.Ready && p.AckState == AckAbsent {
			continue
		}
		if p.AckState != AckOK || p.AckGeneration != gen {
			return false
		}
	}
	return true
}

// openWriterChange 는 안정 상태에서 창을 열어야 하는지 본다(5.1).
// 열면 Switch/Started cursor를 돌려주고 writer 게시와 필요한 reader 게시를 함께 넣는다.
// 열지 않으면 nil 이다.
func openWriterChange(t Tick, d *Decision) *Cursor {
	host, ok := confirmedWriter(t.Evidence)
	if !ok {
		return nil
	}
	cur := t.Evidence.Published[writerGroup]
	if cur != nil && (cur.Broken || (len(cur.Hosts) == 1 && cur.Hosts[0] == host)) {
		return nil
	}
	return newWriterWindow(t, d, host)
}

// confirmedWriter 는 새 창을 열 근거가 있는 writer host 다. 현행 게시를 확인하지 못한 tick 에는
// "게시와 다르다" 를 판단할 근거가 없으므로 열지 않는다. 조회 실패를 미게시로 읽지 않는다.
func confirmedWriter(ev Evidence) (string, bool) {
	if !ev.KubernetesKnown || !ev.DiscoveryLive || ev.WriterState != WriterPresent || writerVetoed(ev) || ev.Port == 0 {
		return "", false
	}
	host := ev.Endpoints[ev.Writer]
	return host, host != ""
}

// newWriterWindow 는 host 를 writer 로 게시하는 Switch/Started cursor 를 만들고 같은 tick 의 게시를 d 에 넣는다.
func newWriterWindow(t Tick, d *Decision, host string) *Cursor {
	ev := t.Evidence
	cur := ev.Published[writerGroup]
	// 현행 게시가 이미 host 면 기다릴 이전 writer 가 없다(게시 전에 writer 가 원래 host 로 돌아온 창이다).
	var old string
	if cur != nil && len(cur.Hosts) > 0 && cur.Hosts[0] != host {
		old = cur.Hosts[0]
	}
	wpub := numbered(t, writerGroup, Publication{
		Hosts: []string{host}, Port: int32(ev.Port), Mode: writerMode(t.Options), ServerTLSMode: tlsOverride(t),
	})
	pay := &WriterChangePayload{
		NewWriter: host, OldWriter: old,
		Published: map[PgBouncerGroup]Receipt{writerGroup: receiptOf(wpub)},
	}
	d.Publish[writerGroup] = wpub
	// 추가 그룹은 writer를 포함한 동안 닫힌다. 이전 writer의 복귀를 기다리지 않고 같은 tick에
	// 안전한 목록을 게시한다. 다른 reader가 없으면 그 목록은 비어 있다.
	for g := range ev.writerBlocked {
		hosts, ok := readerList(t, g, memberByHost(ev, old))
		if !ok {
			continue
		}
		pub := stablePublication(t, g, hosts)
		pay.Published[g] = receiptOf(pub)
		d.Publish[g] = pub
	}
	if _, inSpec := readerOptions(t.Options, defaultReaderGroup); inSpec && ev.Published[defaultReaderGroup] == nil {
		hosts, _, ok := readerCandidatesExcept(t, defaultReaderGroup, memberByHost(ev, old))
		if ok {
			rpub := stablePublication(t, defaultReaderGroup, hosts)
			pay.Published[defaultReaderGroup] = receiptOf(rpub)
			d.Publish[defaultReaderGroup] = rpub
		}
	}
	return &Cursor{
		Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted,
		Since: stamp(t.Now), OpenedAt: stamp(t.Now), Writer: pay,
	}
}

// copyCursor 는 cursor 를 깊게 복사한다. Snapshot 의 값을 고치지 않기 위해서다.
func copyCursor(c *Cursor) *Cursor {
	if c == nil {
		return nil
	}
	out := *c
	if c.Writer != nil {
		w := *c.Writer
		w.Published = copyReceipts(c.Writer.Published)
		out.Writer = &w
	}
	if c.BlueGreen != nil {
		b := *c.BlueGreen
		b.TargetReaders = append([]string(nil), c.BlueGreen.TargetReaders...)
		b.TargetIPPublished = copyReceipts(c.BlueGreen.TargetIPPublished)
		b.Published = copyReceipts(c.BlueGreen.Published)
		b.SourceStart = copyStart(c.BlueGreen.SourceStart)
		out.BlueGreen = &b
	}
	return &out
}

func copyReceipts(m map[PgBouncerGroup]Receipt) map[PgBouncerGroup]Receipt {
	if m == nil {
		return nil
	}
	out := make(map[PgBouncerGroup]Receipt, len(m))
	for g, r := range m {
		r.Hosts = append([]string(nil), r.Hosts...)
		out[g] = r
	}
	return out
}

// writerScenario 는 활성 WriterChange cursor 를 한 단계만 전진시킨다(5.2~5.6).
// t.Cursor 를 복사해 고친 cursor 를 돌려주고, 그 값이 status 에 커밋된다.
// 창 안에서 또 다른 writer 가 확정되면 새 cursor 로 교체한다.
// payload 와 (Phase, Step) 이 맞지 않는 cursor 는 topology 가 먼저 닫으므로 여기 오지 않는다.
func writerScenario(t Tick, d *Decision) *Cursor {
	ev := t.Evidence
	c := copyCursor(t.Cursor)
	w := c.Writer
	// 5.6 창 안에서 또 다른 writer 가 확정되면 최신 writer 로 새 창을 연다.
	// 비교 대상은 현행 게시가 아니라 이 창의 NewWriter 다. 게시가 아직 나가지 않은 사이 writer 가 원래 host 로
	// 돌아오면 게시와는 같아 보이지만, 옛 Receipt(SQL 이 writer 가 아니라고 한 host)를 계속 재생하면 안 된다.
	if host, ok := confirmedWriter(ev); ok && host != w.NewWriter {
		return newWriterWindow(t, d, host)
	}
	// writer Receipt 는 창이 끝날 때까지 재생한다. 번호만 다시 매기고 Receipt 에 반영한다.
	wr, hasWriter := w.Published[writerGroup]
	var wpub Publication
	if hasWriter {
		wpub = replay(t, writerGroup, wr)
		d.Publish[writerGroup] = wpub
		wr.Generation = wpub.Generation
		w.Published[writerGroup] = wr
	}

	switch {
	case c.Phase == PhaseSwitch && c.Step == StepStarted:
		replayReaders(t, d, w)
		if hasWriter && windowConverged(t, writerGroup, wr.ContractVersion, wpub.Generation) {
			wr.ConvergedGeneration = wpub.Generation
			w.Published[writerGroup] = wr
			c.Step, c.Since = StepDone, stamp(t.Now)
		}
	case c.Phase == PhaseSwitch && c.Step == StepDone:
		windowReaders(t, d, w)
		if !ev.KubernetesKnown {
			break // 현행 게시를 모르는 tick 에 Settle 목록을 Receipt 로 굳히지 않는다. 만료는 다음 tick 에 닫힌다
		}
		returned, closed := writerWindowClosed(t, d, c, w)
		if !closed {
			break
		}
		lists := settleReaders(t, w, returned)
		if len(lists) == 0 && len(t.Options.ReaderGroups) > 0 && t.Now.Sub(c.Since) < writerChangeTimeout {
			// 게시할 목록이 하나도 없으면 창이 만료될 때까지 Switch/Done 에 머문다(5.5). 만료 뒤에는 reader Receipt 없이
			// Settle 로 가서 창을 끝낸다 — 현행 게시는 그대로 남고, 목록을 만들 수 없는 그룹 때문에 창이 영원히 열려
			// 있지 않는다(D-68·D-90). reader 그룹이 없는 CR 은 정리할 목록이 없으므로 기다리지 않는다.
			break
		}
		for g := range w.Published {
			if g.Role == RoleReader {
				delete(w.Published, g)
			}
		}
		for _, g := range SortedGroups(lists) {
			pub := stablePublication(t, g, lists[g])
			d.Publish[g] = pub
			w.Published[g] = receiptOf(pub)
		}
		c.Phase, c.Step, c.Since = PhaseSettle, StepStarted, stamp(t.Now)
	case c.Phase == PhaseSettle && c.Step == StepStarted:
		// 기다리는 것은 이 창이 Receipt 를 남긴 reader 그룹뿐이다. spec 에서 빠진 그룹의 Receipt 는 지우고 기다리지 않으며,
		// 남은 Receipt 가 없으면(전부 빠졌거나 목록 없이 만료로 들어왔다) 바로 끝낸다 — 새로 더한 그룹은 이 창에 끼우지
		// 않고 창이 끝난 뒤 평상시 경로가 게시한다.
		all := true
		for _, g := range SortedGroups(w.Published) {
			if g.Role != RoleReader {
				continue
			}
			if _, inSpec := readerOptions(t.Options, g); !inSpec {
				delete(w.Published, g) // spec 에서 빠진 그룹은 Pod 가 사라지므로 기다리지 않는다
				continue
			}
			r := w.Published[g]
			pub := replay(t, g, r)
			d.Publish[g] = pub
			r.Generation = pub.Generation
			if windowConverged(t, g, r.ContractVersion, pub.Generation) {
				r.ConvergedGeneration = pub.Generation
			} else {
				all = false
			}
			w.Published[g] = r
		}
		if all {
			c.Step, c.Since, c.EndedAt = StepDone, stamp(t.Now), stamp(t.Now)
		}
	}
	return c
}

// replayReaders는 Switch/Started가 함께 고정한 reader Receipt를 재생한다.
func replayReaders(t Tick, d *Decision, w *WriterChangePayload) {
	for _, g := range SortedGroups(w.Published) {
		if g.Role != RoleReader {
			continue
		}
		if _, inSpec := readerOptions(t.Options, g); !inSpec {
			delete(w.Published, g)
			continue
		}
		r := w.Published[g]
		pub := replay(t, g, r)
		d.Publish[g] = pub
		r.Generation = pub.Generation
		w.Published[g] = r
	}
}

// windowReaders 는 Switch/Done 창 안의 reader 게시다. 승격된 writer 를 빼는 것과 이전 writer 하나만 가리키던 fallback
// 목록을 새 writer 로 옮기는 것 외에는 목록을 늘리기만 한다.
func windowReaders(t Tick, d *Decision, w *WriterChangePayload) {
	ev := t.Evidence
	for _, rg := range t.Options.ReaderGroups {
		g := PgBouncerGroup{Role: RoleReader, Name: rg.Name}
		cur := ev.Published[g]
		// writer 게시만 성공한 경우에도 reader 목록에서 승격된 host를 빼는 게시를 재시도한다.
		if r, ok := w.Published[g]; ok && (cur == nil || ev.writerBlocked[g]) {
			pub := replay(t, g, r)
			d.Publish[g] = pub
			r.Generation = pub.Generation
			w.Published[g] = r
			continue
		}
		if cur == nil || cur.Broken {
			continue
		}
		if ev.writerBlocked[g] {
			// 창을 연 뒤에 승격이 보인 그룹이다. 줄이지 않는 규칙보다 writer 를 빼는 것이 먼저다.
			if hosts, ok := readerList(t, g, memberByHost(ev, w.OldWriter)); ok {
				pub := stablePublication(t, g, hosts)
				d.Publish[g] = pub
				w.Published[g] = receiptOf(pub)
			}
			continue
		}
		list := readerNoShrink(t, g, cur)
		if len(list) < len(cur.Hosts) || sameHosts(list, cur.Hosts) {
			continue
		}
		d.Publish[g] = numbered(t, g, Publication{
			Hosts: list, Port: cur.Port, Mode: ModeReload, ServerTLSMode: tlsOverride(t),
		})
	}
}

// writerWindowClosed 는 Switch/Done 창을 닫는 세 근거를 본다(5.4). returned 는 이전 writer 의 건강한 복귀다.
func writerWindowClosed(t Tick, d *Decision, c *Cursor, w *WriterChangePayload) (returned, closed bool) {
	ev := t.Evidence
	if w.OldWriter == "" {
		return false, true // 기다릴 이전 writer 가 없다(첫 게시)
	}
	oldID := memberByHost(ev, w.OldWriter)
	if oldID != ev.Writer {
		if mh, ok := ev.Health[oldID]; ok && healthyIn(mh, false) {
			return true, true
		}
	}
	switch {
	case w.RefreshAfter.IsZero():
		if since, absent := missingObserved(ev, oldID); absent {
			w.RefreshAfter = stamp(since)
			d.RefreshRDS = w.RefreshAfter
		}
	case !w.RefreshResolved:
		r := ev.RDSSuccess
		if r == nil || !r.StartedAt.After(w.RefreshAfter) {
			d.RefreshRDS = w.RefreshAfter
		} else if !rdsHasInstance(r, oldID) {
			return false, true
		} else {
			w.RefreshResolved = true
		}
	}
	return false, t.Now.Sub(c.Since) >= writerChangeTimeout
}

// settleReaders 는 Settle 단계의 그룹별 전체 reader 목록이다(5.5). key 는 PgBouncerGroup 이다.
// oldWriterReturned 는 이전 writer 가 health gate 의 회복 조건을 통과해 돌아왔는지다.
// 목록을 만들 수 없는 그룹은 map 에 없다. map 자체가 비면 창이 만료될 때까지 Switch/Done 에 머물고, 만료 뒤에는
// reader Receipt 없이 Settle 로 넘어간다(writerScenario).
func settleReaders(t Tick, w *WriterChangePayload, oldWriterReturned bool) map[PgBouncerGroup][]string {
	skip := ""
	if !oldWriterReturned && w.OldWriter != "" {
		skip = memberByHost(t.Evidence, w.OldWriter)
	}
	out := make(map[PgBouncerGroup][]string, len(t.Options.ReaderGroups))
	for _, rg := range t.Options.ReaderGroups {
		g := PgBouncerGroup{Role: RoleReader, Name: rg.Name}
		if hosts, ok := readerList(t, g, skip); ok {
			out[g] = hosts
		}
	}
	return out
}

// missingObserved 는 그 인스턴스가 성공한 discovery 에서 사라진 것을 봤는지와 최초 부재 시각이다.
// 이 시각이 RDS Refresh 하한(WriterChangePayload.RefreshAfter)의 값이 된다(5.4).
func missingObserved(ev Evidence, id string) (since time.Time, absent bool) {
	m, ok := ev.Missing[id]
	if !ok || m.Count < 1 || m.Since.IsZero() {
		return time.Time{}, false
	}
	return m.Since, true
}

// rdsHasInstance 는 마지막 RDS 성공 inventory 에 그 인스턴스가 삭제 중이 아닌 상태로 있는지다.
// Instance.Status 는 소문자이므로 "deleting" 과 소문자로 비교한다.
func rdsHasInstance(round *observation.RDSRound, id string) bool {
	for _, in := range round.Instances {
		if in.Identifier == id {
			return in.Status != "deleting"
		}
	}
	return false
}
