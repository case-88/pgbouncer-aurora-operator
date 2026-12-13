// §5.7 · internal/observe/pg · SQL discovery worker
package pg

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// DiscoverySQL 은 1차 설계가 정한 discovery 쿼리다. 5분 조건은 Aurora 시계 기준이다.
const DiscoverySQL = `SELECT server_id,
    CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role,
    durable_lsn,
    cpu,
    last_update_timestamp
FROM aurora_replica_status()
WHERE ( last_update_timestamp >= NOW() - INTERVAL '5 minutes'
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID' )`

// DiscoverySuccess 는 성공한 회차의 결과다. Blue/Green mode 면 같은 회차의 DNS 결과가 MemberIPs 에 있다.
type DiscoverySuccess struct {
	Topology  observation.Topology
	From      observation.EndpointSide
	MemberIPs map[string]observation.MemberIP // hostname → IP. normal mode 면 nil
}

// DiscoveryRound 는 한 회차의 완료 결과다. 실패해도 Attempt 는 남고 Success 는 nil 이다.
type DiscoveryRound struct {
	Attempt observation.Attempt
	Success *DiscoverySuccess
}

// DiscoverySink 는 discovery cache slot 이 만족하는 저장소다(D-11). Begin 은 결과보다 먼저 시작 시각을 남긴다.
type DiscoverySink interface {
	Begin(startedAt time.Time)
	Put(round DiscoveryRound)
}

// DiscoveryWorker 는 lane 하나의 discovery actor 다. writer·reader cluster endpoint link 둘을 소유한다.
type DiscoveryWorker struct {
	spec   observation.DiscoverySpec
	writer link
	reader link
	deps   Deps
	sink   DiscoverySink
}

// NewDiscoveryWorker 는 plan 의 DiscoverySpec 과 연결 재료로 worker 를 만든다. 아직 연결하지 않는다.
func NewDiscoveryWorker(spec observation.DiscoverySpec, database, sslMode string, cred observation.Credentials, deps Deps, sink DiscoverySink) *DiscoveryWorker {
	mk := func(e observation.Endpoint) link {
		return link{target: DialTarget{Host: e.Host, Port: e.Port, Database: database, SSLMode: sslMode, Username: cred.Username, Password: cred.Password}}
	}
	return &DiscoveryWorker{spec: spec, writer: mk(spec.Writer), reader: mk(spec.Reader), deps: deps, sink: sink}
}

// Run 은 ctx 가 끝날 때까지 회차를 반복하고, 끝나면 두 연결을 닫는다.
func (w *DiscoveryWorker) Run(ctx context.Context) {
	defer w.writer.close()
	defer w.reader.close()
	for {
		w.round(ctx)
		if !wait(ctx, w.deps.Clock, w.spec.Every) {
			return
		}
	}
}

type sqlResult struct {
	rows []observation.ReplicaRow
	err  error
}

// round 는 두 endpoint 에 동시에 질의하고 writer 우선으로 하나를 고른다. Blue/Green 이면 성공 결과의 hostname 을 같은 회차에서 resolve 한다.
// 회차 전체가 Timeout 하나 안에 있다. ctx 가 취소되면 sink 에 쓰지 않는다.
func (w *DiscoveryWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	var wg sync.WaitGroup
	results := make([]sqlResult, 2)
	for i, l := range []*link{&w.writer, &w.reader} {
		wg.Add(1)
		go func(i int, l *link) {
			defer wg.Done()
			results[i] = w.query(rctx, l)
		}(i, l)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return
	}

	round := DiscoveryRound{Attempt: observation.Attempt{StartedAt: startedAt}}
	var chosen *sqlResult
	from := observation.SideWriter
	switch {
	case results[0].err == nil:
		chosen = &results[0]
	case results[1].err == nil:
		chosen, from = &results[1], observation.SideReader
	default:
		round.Attempt.Err = errors.Join(results[0].err, results[1].err).Error()
	}
	if chosen != nil {
		success := &DiscoverySuccess{Topology: topologyOf(chosen.rows, w.spec.EndpointDomain, w.spec.Writer.Port), From: from}
		if w.spec.Mode == observation.ModeBlueGreen {
			success.MemberIPs = w.resolve(rctx, success.Topology.Endpoints)
		}
		if ctx.Err() != nil {
			return
		}
		round.Success = success
	}
	round.Attempt.Checked = true
	round.Attempt.ObservedAt = w.deps.Clock.Now()
	w.sink.Put(round)
}

// query 는 link 하나에서 discovery SQL 을 실행한다. 쿼리가 실패하면 연결을 닫아 다음 회차가 다시 연다.
func (w *DiscoveryWorker) query(ctx context.Context, l *link) sqlResult {
	c, err := l.ensure(ctx, w.deps)
	if err != nil {
		return sqlResult{err: err}
	}
	rows, err := scanReplicaRows(ctx, c)
	if err != nil {
		l.close()
		return sqlResult{err: err}
	}
	return sqlResult{rows: rows}
}

func scanReplicaRows(ctx context.Context, c Conn) ([]observation.ReplicaRow, error) {
	rs, err := c.Query(ctx, DiscoverySQL)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var out []observation.ReplicaRow
	for rs.Next() {
		var r observation.ReplicaRow
		var role string
		var lsn *int64
		var cpu *float64
		var ts *time.Time
		if err := rs.Scan(&r.ServerID, &role, &lsn, &cpu, &ts); err != nil {
			return nil, err
		}
		r.Role = observation.Role(role)
		if lsn != nil {
			r.DurableLSN = *lsn
		}
		if cpu != nil {
			r.CPU = *cpu
		}
		if ts != nil {
			r.LastUpdate = *ts
		}
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// topologyOf 는 원본 행에서 writer·정렬된 reader·인스턴스 endpoint 를 만든다. 원본 행 순서는 바꾸지 않는다.
func topologyOf(rows []observation.ReplicaRow, domain string, port int) observation.Topology {
	t := observation.Topology{Rows: rows, Port: port, Endpoints: map[string]string{}}
	var writer string
	for _, r := range rows {
		if r.Role == observation.RoleWriter {
			t.WriterCount++
			writer = r.ServerID
		}
	}
	if t.WriterCount == 1 {
		t.Writer = writer
	}
	for _, r := range rows {
		// MASTER 행이 둘 이상이면 어느 것도 reader 가 아니다(unresolved/conflict). 역할로 가른다.
		if r.Role != observation.RoleWriter {
			t.Readers = append(t.Readers, r.ServerID)
		}
		if domain != "" {
			t.Endpoints[r.ServerID] = r.ServerID + "." + domain
		}
	}
	sort.Strings(t.Readers)
	if len(t.Endpoints) == 0 {
		t.Endpoints = nil
	}
	return t
}

// resolve 는 성공 결과의 member hostname 만 같은 회차에서 한 번 resolve 한다. 실패는 그 hostname 의 결과에 남긴다.
// 여러 주소가 오면 정렬해 첫 번째를 쓴다. 같은 hostname 은 항상 같은 선택이 되도록 하기 위해서다.
func (w *DiscoveryWorker) resolve(ctx context.Context, endpoints map[string]string) map[string]observation.MemberIP {
	out := make(map[string]observation.MemberIP, len(endpoints))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, host := range endpoints {
		wg.Add(1)
		go func(host string) {
			defer wg.Done()
			addrs, err := w.deps.Resolver.LookupHost(ctx, host)
			ip := observation.MemberIP{ResolvedAt: w.deps.Clock.Now()}
			switch {
			case err != nil:
				ip.Err = err.Error()
			case len(addrs) == 0:
				ip.Err = "no address"
			default:
				sort.Strings(addrs)
				ip.Address = addrs[0]
			}
			mu.Lock()
			out[host] = ip
			mu.Unlock()
		}(host)
	}
	wg.Wait()
	return out
}
