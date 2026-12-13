package pg

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// DiscoverySQL — 5분 조건은 Aurora 시계 기준이다. master 행은 조건과 무관하게 남긴다.
const DiscoverySQL = `SELECT server_id,
    CASE session_id WHEN 'MASTER_SESSION_ID' THEN 'writer' ELSE 'reader' END AS role,
    durable_lsn,
    cpu,
    last_update_timestamp
FROM aurora_replica_status()
WHERE ( last_update_timestamp >= NOW() - INTERVAL '5 minutes'
   OR last_update_timestamp IS NULL
   OR session_id = 'MASTER_SESSION_ID' )`

// errNoRow 는 한 행을 기대한 쿼리가 행 없이 끝났다는 뜻이다.
var errNoRow = errors.New("query returned no row")

// DiscoverySuccess 는 답을 얻은 회차의 내용이다.
type DiscoverySuccess struct {
	Topology  observation.Topology
	From      observation.EndpointSide        // 이 결과를 준 cluster endpoint 가 writer 쪽인지 reader 쪽인지
	MemberIPs map[string]observation.MemberIP // hostname → IP. normal mode 면 nil
}

// DiscoveryRound 는 한 회차의 완료 결과다. 답을 얻지 못해도 Attempt 는 남고 Success 는 nil 이다.
type DiscoveryRound struct {
	Attempt observation.Attempt
	Success *DiscoverySuccess
}

// DiscoverySink 는 discovery 회차의 저장소다.
type DiscoverySink interface {
	Begin(startedAt time.Time)
	Put(round DiscoveryRound)
}

// DiscoveryWorker 는 lane 하나의 actor 다. link 둘을 소유하고 한 회차에 둘 다 질의한다.
type DiscoveryWorker struct {
	spec           observation.DiscoverySpec
	writer, reader link
	deps           Deps
	sink           DiscoverySink
}

// NewDiscoveryWorker 는 연결하지 않는다. 첫 연결은 첫 회차에서 연다.
func NewDiscoveryWorker(spec observation.DiscoverySpec, database, sslMode string,
	cred observation.Credentials, deps Deps, sink DiscoverySink) *DiscoveryWorker {
	target := func(e observation.Endpoint) DialTarget {
		return DialTarget{Host: e.Host, Port: e.Port, Database: database, SSLMode: sslMode,
			Username: cred.Username, Password: cred.Password}
	}
	return &DiscoveryWorker{
		spec:   spec,
		writer: link{target: target(spec.Writer)},
		reader: link{target: target(spec.Reader)},
		deps:   deps,
		sink:   sink,
	}
}

// Run 은 ctx 가 끝날 때까지 회차와 대기를 반복하고, 돌아오기 전에 두 연결을 닫는다.
func (w *DiscoveryWorker) Run(ctx context.Context) {
	defer w.reader.close()
	defer w.writer.close()
	for {
		w.round(ctx)
		if !wait(ctx, w.deps.Clock, w.spec.Every) {
			return
		}
	}
}

type sideResult struct {
	rows []observation.ReplicaRow
	err  error
}

func (w *DiscoveryWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	var wr, rr sideResult
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); wr = w.query(rctx, &w.writer) }()
	go func() { defer wg.Done(); rr = w.query(rctx, &w.reader) }()
	wg.Wait()

	round := DiscoveryRound{Attempt: observation.Attempt{StartedAt: startedAt}}
	var rows []observation.ReplicaRow
	var from observation.EndpointSide
	switch {
	case wr.err == nil:
		rows, from = wr.rows, observation.SideWriter
	case rr.err == nil:
		rows, from = rr.rows, observation.SideReader
	default:
		round.Attempt.Err = errors.Join(wr.err, rr.err).Error()
	}
	if from != "" {
		round.Attempt.Checked = true
		s := &DiscoverySuccess{Topology: topologyOf(rows, w.spec), From: from}
		if w.spec.Mode == observation.ModeBlueGreen {
			s.MemberIPs = resolveSameRound(rctx, w.deps, s.Topology.Endpoints)
		}
		round.Success = s
	}
	if ctx.Err() != nil {
		return // 우리가 멈춘 회차다. 반쯤 채운 generation 을 게시하지 않는다
	}
	round.Attempt.ObservedAt = w.deps.Clock.Now()
	w.sink.Put(round)
}

// query 는 link 하나에 DiscoverySQL 을 묻는다. 실패하면 그 연결을 닫는다.
func (w *DiscoveryWorker) query(ctx context.Context, l *link) sideResult {
	c, err := l.ensure(ctx, w.deps)
	if err != nil {
		return sideResult{err: err}
	}
	rows, err := readReplicaRows(ctx, c)
	if err != nil {
		l.close()
		return sideResult{err: err}
	}
	return sideResult{rows: rows}
}

func readReplicaRows(ctx context.Context, c Conn) ([]observation.ReplicaRow, error) {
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
		var updatedAt *time.Time
		if err := rs.Scan(&r.ServerID, &role, &lsn, &cpu, &updatedAt); err != nil {
			return nil, err
		}
		r.Role = observation.Role(role)
		if lsn != nil {
			r.DurableLSN = *lsn
		}
		if cpu != nil {
			r.CPU = *cpu
		}
		if updatedAt != nil {
			r.LastUpdate = *updatedAt
		}
		out = append(out, r)
	}
	if err := rs.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// topologyOf 는 SQL 행에서 파생값을 만든다. Writer 는 writer 행이 정확히 하나일 때만 채우고,
// 역할이 확정되지 않은 writer 행은 Readers 에도 넣지 않는다. Rows 는 반환 순서 그대로 둔다.
func topologyOf(rows []observation.ReplicaRow, spec observation.DiscoverySpec) observation.Topology {
	top := observation.Topology{Port: spec.Writer.Port, Rows: rows}
	var writers []string
	readers := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.Role == observation.RoleWriter {
			writers = append(writers, r.ServerID)
		} else {
			readers = append(readers, r.ServerID)
		}
	}
	top.WriterCount = len(writers)
	if len(writers) == 1 {
		top.Writer = writers[0]
	}
	sort.Strings(readers)
	top.Readers = readers
	if spec.EndpointDomain != "" {
		top.Endpoints = make(map[string]string, len(rows))
		if top.Writer != "" {
			top.Endpoints[top.Writer] = top.Writer + "." + spec.EndpointDomain
		}
		for _, id := range readers {
			top.Endpoints[id] = id + "." + spec.EndpointDomain
		}
	}
	return top
}

// resolveSameRound 는 이번 성공 결과의 hostname 을 같은 회차 마감 안에서 resolve 한다.
// 실패는 그 hostname 의 Err 에만 남긴다. 주소가 여럿이면 정렬해 첫 번째를 고른다.
func resolveSameRound(ctx context.Context, deps Deps, endpoints map[string]string) map[string]observation.MemberIP {
	out := make(map[string]observation.MemberIP, len(endpoints))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, h := range endpoints {
		wg.Add(1)
		go func(h string) {
			defer wg.Done()
			addrs, err := deps.Resolver.LookupHost(ctx, h)
			ip := observation.MemberIP{ResolvedAt: deps.Clock.Now()}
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
			out[h] = ip
			mu.Unlock()
		}(h)
	}
	wg.Wait()
	return out
}
