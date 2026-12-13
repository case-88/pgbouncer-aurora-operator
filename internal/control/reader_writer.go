// §5.11 · internal/control · reader 목록과 writer failover 시나리오
package control

import (
	"sort"
	"time"
)

// writerChangeTimeout 은 Switch/Done 의 Since 부터 이전 writer 의 복귀를 기다리는 내부 상수다. CR field 도 option 도 아니다(1차).
const writerChangeTimeout = 30 * time.Second

// readerCandidates 는 현재 Evidence 로 만든 reader 목록이다. 정렬된 host 와 writer fallback 여부를 돌려준다.
// 후보를 만들 수 없으면(host 없음·writer 없음) ok=false 다.
func readerCandidates(ev Evidence, o Options) (hosts []string, fallback bool, ok bool) {
	if !ev.Discovered || len(ev.Endpoints) == 0 {
		return nil, false, false
	}
	for _, id := range ev.Members {
		if id == ev.Writer || !ev.healthy(id) {
			continue
		}
		if h := ev.hostOf(id); h != "" {
			hosts = append(hosts, h)
		}
	}
	sort.Strings(hosts)
	if len(hosts) > 0 {
		if o.WriterIsAlsoReader && ev.WriterState == WriterPresent && ev.healthy(ev.Writer) {
			if h := ev.hostOf(ev.Writer); h != "" {
				hosts = append(hosts, h)
				sort.Strings(hosts)
			}
		}
		return hosts, false, true
	}
	if ev.WriterState == WriterPresent {
		if h := ev.hostOf(ev.Writer); h != "" {
			return []string{h}, true, true
		}
	}
	return nil, false, false
}

// readerPublication 은 안정 상태의 reader 게시 의도다. 마지막 host 는 unhealthy 여도 빼지 않는다.
// 후보가 없으면 현재 게시를 유지한다(nil).
func readerPublication(ev Evidence, o Options, cur *PublishedFacts, version int32) (*Publication, bool) {
	hosts, fallback, ok := readerCandidates(ev, o)
	if !ok {
		return nil, false
	}
	return &Publication{ContractVersion: version, Hosts: hosts, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}, fallback
}

// readerNoShrink 는 writer 창 안의 reader 목록이다: 현재 게시 순서를 그대로 두고 새 건강 후보만 뒤에 붙인다. 중복 제거.
func readerNoShrink(ev Evidence, o Options, cur *PublishedFacts) []string {
	var out []string
	seen := map[string]bool{}
	if cur != nil {
		for _, h := range cur.Hosts {
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
			}
		}
	}
	hosts, _, ok := readerCandidates(ev, o)
	if !ok {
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

// writerMode 는 failover 의 적용 방법이다. PAUSE 는 쓰지 않는다.
func writerMode(o Options) Mode {
	if o.DropOldWriterConnections {
		return ModeReloadKill
	}
	return ModeReload
}

// nextGeneration 은 Receipt 에 고정할 desiredGeneration 이다. 현행 key 가 없으면 1.
func nextGeneration(cur *PublishedFacts) int64 {
	if cur == nil {
		return 1
	}
	return cur.Generation + 1
}

// sameHosts 는 순서까지 같은지다.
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

// openWriterChange 는 안정 상태에서 writer 전환을 열어야 하는지 본다. 열면 Switch/Started cursor 와 writer 게시(필요하면 reader fallback)를 만든다.
func openWriterChange(ev Evidence, o Options, s Snapshot, d *Decision) *Cursor {
	if ev.WriterState != WriterPresent || !ev.DiscoveryLive || ev.writerVeto(ev.Writer) {
		return nil
	}
	host := ev.hostOf(ev.Writer)
	if host == "" {
		return nil
	}
	cur := ev.Published[RoleWriter]
	if cur != nil && len(cur.Hosts) == 1 && cur.Hosts[0] == host {
		return nil // 이미 그 writer 다
	}
	old := ""
	if cur != nil && len(cur.Hosts) > 0 {
		old = cur.Hosts[0]
	}
	rec := Receipt{ContractVersion: s.ContractVersion, Generation: nextGeneration(cur), Hosts: []string{host}, Port: int32(ev.Port), Mode: writerMode(o), ServerTLSMode: o.UserServerTLSMode}
	c := &Cursor{Transition: TransitionWriterChange, Phase: PhaseSwitch, Step: StepStarted, Since: s.Now, OpenedAt: s.Now,
		Writer: &WriterChangePayload{NewWriter: host, OldWriter: old, Published: map[Role]Receipt{RoleWriter: rec}}}
	d.Publish[RoleWriter] = receiptPublication(rec)
	// 빈 reader 풀을 막아야 할 때만 fallback 을 같은 tick 에 게시한다. 현재 게시 목록이 비어 있지 않으면 줄이지 않고 그대로 둔다.
	if rcur := ev.Published[RoleReader]; rcur == nil || len(rcur.Hosts) == 0 {
		if hosts, _, ok := readerCandidates(ev, o); ok {
			rr := Receipt{ContractVersion: s.ContractVersion, Generation: nextGeneration(rcur), Hosts: hosts, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
			c.Writer.Published[RoleReader] = rr
			d.Publish[RoleReader] = receiptPublication(rr)
		}
	}
	return c
}

func receiptPublication(r Receipt) Publication {
	return Publication{ContractVersion: r.ContractVersion, Generation: r.Generation, Hosts: append([]string(nil), r.Hosts...), Port: r.Port, Mode: r.Mode, ServerTLSMode: r.ServerTLSMode, SkipReloadAfter: r.SkipReloadAfter}
}

// writerScenario 는 활성 WriterChange cursor 를 한 단계만 전진시킨다. 반환한 cursor 가 status 에 커밋된다.
// 창 안에서 SQL 이 또 다른 writer 를 확정하면 새 WriterChange 로 교체한다.
func writerScenario(ev Evidence, o Options, s Snapshot, d *Decision) *Cursor {
	c := cloneCursor(s.Transition)
	w := c.Writer
	// 새 writer 가 또 나타남 → 새 전환으로 교체
	if ev.WriterState == WriterPresent && ev.DiscoveryLive && !ev.writerVeto(ev.Writer) {
		if host := ev.hostOf(ev.Writer); host != "" && host != w.NewWriter {
			if n := openWriterChange(ev, o, s, d); n != nil {
				return n
			}
		}
	}
	switch {
	case c.Phase == PhaseSwitch && c.Step == StepStarted:
		rec := w.Published[RoleWriter]
		d.Publish[RoleWriter] = receiptPublication(rec) // 재생
		if rr, ok := w.Published[RoleReader]; ok {
			d.Publish[RoleReader] = receiptPublication(rr)
		} else {
			windowAppend(ev, o, s, d)
		}
		if converged(ev, RoleWriter, rec.ContractVersion, rec.Generation) {
			rec.ConvergedGeneration = rec.Generation
			w.Published[RoleWriter] = rec
			c.Step, c.Since = StepDone, s.Now
		}
	case c.Phase == PhaseSwitch && c.Step == StepDone:
		// 이전 writer 의 복귀·삭제·만료 중 하나가 Settle 로 합류한다.
		oldID := memberByHost(ev, w.OldWriter)
		returned := oldID != "" && ev.healthy(oldID)
		_, absent := missingObserved(ev, oldID)
		deleted := false
		if absent && ev.RDSSuccess != nil && ev.RDSSuccess.StartedAt.After(c.Since) {
			deleted = !rdsHasInstance(ev, oldID)
		}
		if absent && (ev.RDSSuccess == nil || !ev.RDSSuccess.StartedAt.After(c.Since)) && d.RefreshRDS.IsZero() {
			d.RefreshRDS = s.Now // 사라짐을 관측한 시각 뒤에 시작한 회차 요청
		}
		expired := s.Now.Sub(c.Since) >= writerChangeTimeout
		if !(returned || deleted || expired) {
			d.Publish[RoleWriter] = receiptPublication(w.Published[RoleWriter])
			windowAppend(ev, o, s, d)
			return c
		}
		hosts := settleReaders(ev, o, w, returned)
		if len(hosts) == 0 {
			return c // 근거 부족: 머문다
		}
		rcur := ev.Published[RoleReader]
		rr := Receipt{ContractVersion: s.ContractVersion, Generation: nextGeneration(rcur), Hosts: hosts, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
		if rcur != nil && sameHosts(rcur.Hosts, hosts) && rcur.Port == rr.Port && rcur.Mode == rr.Mode && rcur.ServerTLSMode == rr.ServerTLSMode {
			rr.Generation = rcur.Generation
		}
		w.Published[RoleReader] = rr
		d.Publish[RoleReader] = receiptPublication(rr)
		c.Phase, c.Step, c.Since = PhaseSettle, StepStarted, s.Now
	case c.Phase == PhaseSettle && c.Step == StepStarted:
		rr := w.Published[RoleReader]
		d.Publish[RoleReader] = receiptPublication(rr)
		if converged(ev, RoleReader, rr.ContractVersion, rr.Generation) {
			rr.ConvergedGeneration = rr.Generation
			w.Published[RoleReader] = rr
			c.Step, c.Since, c.EndedAt = StepDone, s.Now, s.Now
		}
	}
	return c
}

// windowAppend 는 writer 창 안의 reader 규칙이다: 현재 게시 목록을 줄이지 않고, 새로 건강해진 후보만 뒤에 붙인다.
// Receipt 가 아닌 일반 게시(Generation 0)다. 목록이 길어지지 않으면 게시하지 않는다(D-40).
func windowAppend(ev Evidence, o Options, s Snapshot, d *Decision) {
	rcur := ev.Published[RoleReader]
	if rcur == nil {
		return
	}
	if hosts := readerNoShrink(ev, o, rcur); len(hosts) > len(rcur.Hosts) {
		d.Publish[RoleReader] = Publication{ContractVersion: s.ContractVersion, Hosts: hosts, Port: int32(ev.Port), Mode: ModeReload, ServerTLSMode: o.UserServerTLSMode}
	}
}

// settleReaders 는 Settle 의 전체 reader 목록이다. 새 writer 는 제외, 돌아온 이전 writer 는 health 통과 시 포함.
func settleReaders(ev Evidence, o Options, w *WriterChangePayload, returned bool) []string {
	hosts, fallback, ok := readerCandidates(ev, o)
	if !ok {
		return nil
	}
	if fallback {
		return hosts
	}
	var out []string
	for _, h := range hosts {
		if h == w.NewWriter && !o.WriterIsAlsoReader {
			continue
		}
		if h == w.OldWriter && !returned {
			continue
		}
		out = append(out, h)
	}
	if len(out) == 0 {
		return []string{w.NewWriter}
	}
	return out
}

// memberByHost 는 host 의 server_id 다.
func memberByHost(ev Evidence, host string) string {
	for id, h := range ev.Endpoints {
		if h == host {
			return id
		}
	}
	if ev.SourceStart != nil {
		for id, h := range ev.SourceStart.Topology.Endpoints {
			if h == host {
				return id
			}
		}
	}
	// 이름 규칙 <id>.<domain>
	for i := 0; i < len(host); i++ {
		if host[i] == '.' {
			return host[:i]
		}
	}
	return ""
}

// missingObserved 는 인스턴스가 성공한 discovery 에서 사라진 것을 봤는지다.
func missingObserved(ev Evidence, id string) (time.Time, bool) {
	m, ok := ev.Missing[id]
	if !ok {
		return time.Time{}, false
	}
	return m.Since, true
}

// rdsHasInstance 는 마지막 RDS 성공 inventory 에 그 인스턴스가 available 상태로 있는지다.
func rdsHasInstance(ev Evidence, id string) bool {
	for _, in := range ev.RDSSuccess.Instances {
		if in.Identifier == id && in.Status != "deleting" {
			return true
		}
	}
	return false
}

func cloneCursor(c *Cursor) *Cursor {
	if c == nil {
		return nil
	}
	out := *c
	if c.Writer != nil {
		w := *c.Writer
		w.Published = cloneReceipts(c.Writer.Published)
		out.Writer = &w
	}
	if c.BlueGreen != nil {
		b := *c.BlueGreen
		b.TargetIPPublished = cloneReceipts(c.BlueGreen.TargetIPPublished)
		b.Published = cloneReceipts(c.BlueGreen.Published)
		b.TargetReaders = append([]string(nil), c.BlueGreen.TargetReaders...)
		if c.BlueGreen.SourceStartMemberIPs != nil {
			b.SourceStartMemberIPs = map[string]string{}
			for k, v := range c.BlueGreen.SourceStartMemberIPs {
				b.SourceStartMemberIPs[k] = v
			}
		}
		out.BlueGreen = &b
	}
	return &out
}

func cloneReceipts(m map[Role]Receipt) map[Role]Receipt {
	out := map[Role]Receipt{}
	for k, v := range m {
		v.Hosts = append([]string(nil), v.Hosts...)
		out[k] = v
	}
	return out
}
