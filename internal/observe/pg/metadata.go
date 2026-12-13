package pg

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// SupportSQL — $1 은 함수 이름이다. 연결이 만들어질 때 한 번 실행한다.
const SupportSQL = `SELECT to_regproc($1) IS NOT NULL`

// MetadataSQL — 함수 이름은 bind parameter 가 될 수 없어 문자열로 끼운다.
// 안전의 근거는 --bluegreen-metadata-func 를 기동 전에 검증하는 §5.4 다.
func MetadataSQL(function string) string {
	return `SELECT endpoint, port, status FROM ` + function + `(NULL) WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET' LIMIT 1`
}

// MetadataSink 는 CR 의 metadata slot 이 만족한다.
type MetadataSink interface {
	Begin(startedAt time.Time)
	Put(m observation.Metadata)
}

// MetadataWorker 는 CR 하나의 actor 다. target 은 spec.Target 이 있을 때만 만든다.
// 연결이 둘이어도 worker 는 하나다 — source 가 먼저 실패하면 같은 회차의 target 결과를 써야 한다.
type MetadataWorker struct {
	spec           observation.MetadataSpec
	source, target *metaLink
	deps           Deps
	sink           MetadataSink
}

// metaLink 는 link 에 "이 연결이 함수를 지원하는가" 를 더한 것이다.
type metaLink struct {
	link
	lane    observation.Lane
	support observation.Support
}

// NewMetadataWorker 는 source link 와, spec.Target 이 있으면 target link 를 만든다.
// 각 link 의 init 이 연결마다 함수 지원을 확인한다.
func NewMetadataWorker(spec observation.MetadataSpec, database, sslMode string,
	cred observation.Credentials, deps Deps, sink MetadataSink) *MetadataWorker {
	mk := func(lane observation.Lane, e observation.Endpoint) *metaLink {
		m := &metaLink{lane: lane, link: link{target: DialTarget{Host: e.Host, Port: e.Port, Database: database,
			SSLMode: sslMode, Username: cred.Username, Password: cred.Password}}}
		m.init = func(ctx context.Context, c Conn) error {
			s, err := supports(ctx, c, spec.Function)
			if err != nil {
				return err // 지원 확인 실패는 그 회차의 연결 실패다
			}
			m.support = s
			return nil
		}
		return m
	}
	w := &MetadataWorker{spec: spec, deps: deps, sink: sink, source: mk(observation.LaneSource, spec.Source)}
	if spec.Target != nil {
		w.target = mk(observation.LaneTarget, *spec.Target)
	}
	return w
}

// Run 은 ctx 가 끝날 때까지 회차와 대기를 반복하고, 돌아오기 전에 연결을 닫는다.
func (w *MetadataWorker) Run(ctx context.Context) {
	defer w.source.close()
	if w.target != nil {
		defer w.target.close()
	}
	for {
		w.round(ctx)
		if !wait(ctx, w.deps.Clock, w.spec.Every) {
			return
		}
	}
}

type metaResult struct {
	m       observation.Metadata // Present·Status·TargetEndpoint·TargetPort
	err     error
	queried bool // 지원하는 연결로 상태 쿼리를 보냈다
}

// round 는 §5.7 metadata 회차다. 지원하는 link 에만 동시에 묻고, 둘 다 끝난 뒤 target 우선으로 하나를 고른다.
func (w *MetadataWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	var src, tgt metaResult
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); src = w.query(rctx, w.source) }()
	if w.target != nil {
		wg.Add(1)
		go func() { defer wg.Done(); tgt = w.query(rctx, w.target) }()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return // 우리가 멈춘 회차다
	}

	m := observation.Metadata{StartedAt: startedAt, Support: map[observation.Lane]observation.Support{
		observation.LaneSource: w.source.support,
		observation.LaneTarget: observation.SupportNotAttached,
	}}
	if w.target != nil {
		m.Support[observation.LaneTarget] = w.target.support
	}
	switch {
	case tgt.queried && tgt.err == nil:
		m = pick(m, tgt.m, observation.LaneTarget)
	case src.queried && src.err == nil:
		m = pick(m, src.m, observation.LaneSource)
	default:
		// 양쪽 실패면 오류를 합친다. 양쪽 미지원(또는 연결 없음)이면 질의하지 않았으므로 Err 도 비어 있다 —
		// 함수가 없다는 것은 배포가 없다는 뜻이 아니다. 배포 존재의 권위는 RDS 다.
		m.Err = joinErr(src.err, tgt.err)
	}
	m.ObservedAt = w.deps.Clock.Now()
	w.sink.Put(m)
}

func pick(m, r observation.Metadata, from observation.Lane) observation.Metadata {
	m.Checked, m.From = true, from
	m.Present, m.Status, m.TargetEndpoint, m.TargetPort = r.Present, r.Status, r.TargetEndpoint, r.TargetPort
	return m
}

func joinErr(errs ...error) string {
	if err := errors.Join(errs...); err != nil {
		return err.Error()
	}
	return ""
}

// query 는 연결을 보장한 뒤(처음 연결이면 init 이 지원을 확인한다) 지원하는 연결에만 상태를 묻는다.
// 미지원 연결은 질의하지 않고 오류도 아니다.
func (w *MetadataWorker) query(ctx context.Context, l *metaLink) metaResult {
	c, err := l.ensure(ctx, w.deps)
	if err != nil {
		l.support = observation.SupportUnknown // 연결이 없으면 지원 여부도 모른다. 다음 연결의 init 이 다시 확인한다
		return metaResult{err: err}
	}
	if l.support != observation.SupportYes {
		return metaResult{}
	}
	rows, err := c.Query(ctx, MetadataSQL(w.spec.Function))
	if err != nil {
		l.close()
		l.support = observation.SupportUnknown
		return metaResult{err: err, queried: true}
	}
	defer rows.Close()
	var r observation.Metadata
	if rows.Next() {
		var endpoint, status string
		var port int32
		if err := rows.Scan(&endpoint, &port, &status); err != nil {
			l.close()
			l.support = observation.SupportUnknown
			return metaResult{err: err, queried: true}
		}
		r.Present, r.TargetEndpoint, r.TargetPort, r.Status = true, endpoint, int(port), observation.SwitchStatus(status)
	}
	if err := rows.Err(); err != nil {
		l.close()
		l.support = observation.SupportUnknown
		return metaResult{err: err, queried: true}
	}
	return metaResult{m: r, queried: true}
}

// supports 는 이 연결에 함수가 있는지다. 연결이 만들어질 때 한 번 묻는다.
func supports(ctx context.Context, c Conn, function string) (observation.Support, error) {
	rows, err := c.Query(ctx, SupportSQL, function)
	if err != nil {
		return observation.SupportUnknown, err
	}
	defer rows.Close()
	var ok bool
	if rows.Next() {
		if err := rows.Scan(&ok); err != nil {
			return observation.SupportUnknown, err
		}
	}
	if err := rows.Err(); err != nil {
		return observation.SupportUnknown, err
	}
	if ok {
		return observation.SupportYes, nil
	}
	return observation.SupportNo, nil
}
