// §5.7 · internal/observe/pg · Blue/Green metadata worker
package pg

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// SupportSQL 은 연결이 metadata 함수를 지원하는지다. $1 은 함수 이름이다.
const SupportSQL = `SELECT to_regproc($1) IS NOT NULL`

// MetadataSQL 은 함수 이름을 끼워 만든다. 이름은 config 가 schema.identifier 형식으로 검증했다.
func MetadataSQL(function string) string {
	return `SELECT endpoint, port, status FROM ` + function + `(NULL) WHERE role = 'BLUE_GREEN_DEPLOYMENT_TARGET' LIMIT 1`
}

// MetadataSink 는 metadata cache slot 이 만족하는 저장소다.
type MetadataSink interface {
	Begin(startedAt time.Time)
	Put(m observation.Metadata)
}

// MetadataWorker 는 CR 하나의 metadata actor 다. source link 하나, target 이 보이면 target link 하나. worker 는 하나다.
type MetadataWorker struct {
	spec   observation.MetadataSpec
	source *metaLink
	target *metaLink
	deps   Deps
	sink   MetadataSink
}

// metaLink 는 link 에 "이 연결이 함수를 지원하는가" 를 더한 것이다. 지원 여부는 연결이 만들어질 때 확인한다.
type metaLink struct {
	link
	lane    observation.Lane
	support observation.Support
}

// NewMetadataWorker 는 아직 연결하지 않는다.
func NewMetadataWorker(spec observation.MetadataSpec, database, sslMode string, cred observation.Credentials, deps Deps, sink MetadataSink) *MetadataWorker {
	w := &MetadataWorker{spec: spec, deps: deps, sink: sink}
	mk := func(lane observation.Lane, e observation.Endpoint) *metaLink {
		ml := &metaLink{lane: lane, link: link{target: DialTarget{Host: e.Host, Port: e.Port, Database: database, SSLMode: sslMode, Username: cred.Username, Password: cred.Password}}}
		ml.link.init = func(ctx context.Context, c Conn) error {
			ok, err := supports(ctx, c, spec.Function)
			if err != nil {
				return err
			}
			if ok {
				ml.support = observation.SupportYes
			} else {
				ml.support = observation.SupportNo
			}
			return nil
		}
		return ml
	}
	w.source = mk(observation.LaneSource, spec.Source)
	if spec.Target != nil {
		w.target = mk(observation.LaneTarget, *spec.Target)
	}
	return w
}

// Run 은 ctx 가 끝날 때까지 회차를 반복하고, 끝나면 연결을 닫는다.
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
	present  bool
	endpoint string
	port     int
	status   observation.SwitchStatus
	err      error
	queried  bool
}

// round 는 양쪽에 동시에 질의하고 target 우선으로 하나를 고른다. 둘 다 미지원이면 질의하지 않고 Checked 로 남긴다.
func (w *MetadataWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	links := []*metaLink{w.source}
	if w.target != nil {
		links = append(links, w.target)
	}
	results := make([]metaResult, len(links))
	var wg sync.WaitGroup
	for i, l := range links {
		wg.Add(1)
		go func(i int, l *metaLink) {
			defer wg.Done()
			results[i] = w.query(rctx, l)
		}(i, l)
	}
	wg.Wait()
	if ctx.Err() != nil {
		return
	}

	m := observation.Metadata{StartedAt: startedAt, Support: map[observation.Lane]observation.Support{
		observation.LaneSource: w.source.support,
		observation.LaneTarget: observation.SupportNotAttached,
	}}
	if w.target != nil {
		m.Support[observation.LaneTarget] = w.target.support
	}
	// target 우선, 실패하면 source. 둘 다 실패면 완료된 실패 하나.
	var errs []error
	chosen := -1
	for i := len(links) - 1; i >= 0; i-- {
		r := results[i]
		if !r.queried {
			continue
		}
		if r.err == nil {
			chosen = i
			break
		}
		errs = append(errs, r.err)
	}
	switch {
	case chosen >= 0:
		r := results[chosen]
		m.Checked, m.From, m.Present, m.TargetEndpoint, m.TargetPort, m.Status = true, links[chosen].lane, r.present, r.endpoint, r.port, r.status
	case len(errs) > 0:
		m.Err = errors.Join(errs...).Error()
	default:
		// 어느 연결도 질의하지 않았다(둘 다 미지원 또는 아직 연결 전). 지원 확인 자체가 실패한 경우는 위 errs 에 있다.
		m.Checked = w.source.support == observation.SupportNo && (w.target == nil || w.target.support == observation.SupportNo)
		if !m.Checked {
			m.Err = "no connection answered"
		}
	}
	m.ObservedAt = w.deps.Clock.Now()
	w.sink.Put(m)
}

// query 는 link 를 확보하고, 지원하는 연결에만 상태 쿼리를 실행한다.
func (w *MetadataWorker) query(ctx context.Context, l *metaLink) metaResult {
	c, err := l.ensure(ctx, w.deps)
	if err != nil {
		return metaResult{err: err, queried: true}
	}
	if l.support != observation.SupportYes {
		return metaResult{}
	}
	r := metaResult{queried: true}
	rs, err := c.Query(ctx, MetadataSQL(w.spec.Function))
	if err != nil {
		l.close()
		return metaResult{err: err, queried: true}
	}
	defer rs.Close()
	if rs.Next() {
		var status string
		if err := rs.Scan(&r.endpoint, &r.port, &status); err != nil {
			l.close()
			return metaResult{err: err, queried: true}
		}
		r.present = true
		r.status = observation.SwitchStatus(status)
	}
	if err := rs.Err(); err != nil {
		l.close()
		return metaResult{err: err, queried: true}
	}
	return r
}

func supports(ctx context.Context, c Conn, function string) (bool, error) {
	rs, err := c.Query(ctx, SupportSQL, function)
	if err != nil {
		return false, err
	}
	defer rs.Close()
	if !rs.Next() {
		if err := rs.Err(); err != nil {
			return false, err
		}
		return false, errNoRow
	}
	var ok bool
	if err := rs.Scan(&ok); err != nil {
		return false, err
	}
	return ok, rs.Err()
}
