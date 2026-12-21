package rds

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// picture 는 한 회차가 모은 리전 그림이다. 모든 단계가 성공했을 때만 쓴다.
type picture struct {
	clusters        map[string]observation.Cluster    // Identifier → cluster
	instances       map[string][]observation.Instance // cluster Identifier → instance
	deployments     map[string]Deployment             // source ARN → 가장 최근 배포
	targetClusters  map[string]observation.Cluster    // target ARN → cluster
	targetInstances map[string][]observation.Instance // target cluster Identifier → instance
	blueGreenRan    bool                              // Blue/Green 사슬을 실제로 돌았는가
}

// round 는 한 회차다(§5.8 5번). 조회는 잠금 밖, 게시는 등록 비교와 같은 잠금 구간에서 한다.
func (w *Worker) round(ctx context.Context) {
	w.mu.Lock()
	started := w.clock.Now()
	scope := maps.Clone(w.managed)
	w.running = &started
	w.mu.Unlock()

	pic, err := w.collect(ctx, scope)
	if ctx.Err() != nil {
		// leader-work 가 끝났다. 게시하지 않는다.
		w.mu.Lock()
		w.running = nil
		w.mu.Unlock()
		return
	}
	observed := w.clock.Now()

	w.mu.Lock()
	defer w.mu.Unlock()
	w.running = nil
	if err != nil {
		w.failures++
		w.retryAt = observed.Add(backoff(w.failures, w.cfg.Interval))
	} else {
		w.failures, w.retryAt = 0, time.Time{}
	}
	for cr, m := range scope {
		if cur, ok := w.managed[cr]; !ok || cur.epoch != m.epoch {
			continue // 회차 중 등록이 바뀌었거나 해제됐다. 이전 설정의 늦은 결과를 버린다
		}
		r := observation.RDSRound{Registration: m.epoch, StartedAt: started, ObservedAt: observed, Duration: observed.Sub(started)}
		switch {
		case m.reg.Cluster == "":
			// 물을 대상이 없는 등록이다. 다른 CR 의 조회가 실패한 회차에서도 이 CR 에는 아무것도 묻지 않았으므로 실패보다 먼저 가른다.
			// 하한을 남겨 두면 Run 이 매 반복 즉시 회차를 당긴다.
			r.Outcome = observation.RDSSkipped
			delete(w.wanted, cr)
		case err != nil:
			r.Outcome, r.Err = observation.RDSFailed, err.Error()
		default:
			r.Outcome = observation.RDSSuccess
			pic.fill(&r, m.reg)
			w.lastSuccess[cr] = started
			if want, ok := w.wanted[cr]; ok && started.After(want) {
				delete(w.wanted, cr)
			}
		}
		w.sink.Put(cr, r)
	}
}

// backoff 는 1s·2^(failures-1) 이고 Interval 을 넘지 않는다.
func backoff(failures int, limit time.Duration) time.Duration {
	d := time.Second
	for i := 1; i < failures && d < limit; i++ {
		d *= 2
	}
	return min(d, limit)
}

// collect 는 조회 사슬 전체다. 한 페이지라도 실패하면 임시 결과를 버리고 오류다.
func (w *Worker) collect(ctx context.Context, scope map[observation.CRKey]managed) (picture, error) {
	var pic picture
	ids := make([]string, 0, len(scope))
	for _, m := range scope {
		ids = append(ids, m.reg.Cluster)
	}
	ids = sortedUnique(ids)
	if len(ids) == 0 {
		return pic, nil
	}
	clusters, err := pages(ctx, w, "DescribeDBClusters", func(c context.Context, mk string) ([]observation.Cluster, string, error) {
		return w.api.DescribeDBClusters(c, ids, mk)
	})
	if err != nil {
		return picture{}, err
	}
	instances, err := pages(ctx, w, "DescribeDBInstances", func(c context.Context, mk string) ([]observation.Instance, string, error) {
		return w.api.DescribeDBInstances(c, ids, mk)
	})
	if err != nil {
		return picture{}, err
	}
	pic.clusters = byIdentifier(clusters)
	pic.instances = byCluster(instances)

	// Blue/Green 사슬은 켠 등록의 cluster 가 이번 응답에 있을 때만이다 — source ARN 을 알아야 한다.
	var sources []string
	for _, m := range scope {
		if c, ok := pic.clusters[m.reg.Cluster]; ok && m.reg.BlueGreenEnabled {
			sources = append(sources, c.ARN)
		}
	}
	sources = sortedUnique(sources)
	if len(sources) == 0 {
		return pic, nil
	}
	deps, err := pages(ctx, w, "DescribeBlueGreenDeployments", func(c context.Context, mk string) ([]Deployment, string, error) {
		return w.api.DescribeBlueGreenDeployments(c, sources, mk)
	})
	if err != nil {
		return picture{}, err
	}
	pic.blueGreenRan = true
	pic.deployments = latestBySource(deps)
	var targets []string
	for _, d := range pic.deployments {
		targets = append(targets, d.TargetARN)
	}
	targets = sortedUnique(targets)
	if len(targets) == 0 {
		return pic, nil
	}
	tclusters, err := pages(ctx, w, "DescribeDBClusters", func(c context.Context, mk string) ([]observation.Cluster, string, error) {
		return w.api.DescribeDBClusters(c, targets, mk)
	})
	if err != nil {
		return picture{}, err
	}
	pic.targetClusters = make(map[string]observation.Cluster, len(tclusters))
	var tids []string
	for _, c := range tclusters {
		pic.targetClusters[c.ARN] = c
		tids = append(tids, c.Identifier)
	}
	tids = sortedUnique(tids)
	if len(tids) == 0 {
		return pic, nil
	}
	tinst, err := pages(ctx, w, "DescribeDBInstances", func(c context.Context, mk string) ([]observation.Instance, string, error) {
		return w.api.DescribeDBInstances(c, tids, mk)
	})
	if err != nil {
		return picture{}, err
	}
	pic.targetInstances = byCluster(tinst)
	return pic, nil
}

// pages 는 한 단계의 모든 페이지다. 페이지마다 호출률을 기다리고, 페이지 하나에만 Timeout 을 건다.
func pages[T any](ctx context.Context, w *Worker, stage string, call func(context.Context, string) ([]T, string, error)) ([]T, error) {
	var out []T
	marker := ""
	for {
		if err := w.limiter.Wait(ctx); err != nil {
			return nil, fmt.Errorf("%s: %w", stage, err)
		}
		pctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
		page, next, err := call(pctx, marker)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", stage, err)
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		marker = next
	}
}

// fill 은 CR 하나의 그림을 회차 그림에서 고른다(§5.8 Blue/Green 사슬 규칙).
func (p picture) fill(r *observation.RDSRound, reg Registration) {
	c, ok := p.clusters[reg.Cluster]
	if ok {
		r.Cluster = &c
	}
	r.Instances = p.instances[reg.Cluster]
	if !reg.BlueGreenEnabled || !ok || !p.blueGreenRan {
		return // 조회하지 않았다
	}
	r.BlueGreen.Checked = true
	d, ok := p.deployments[c.ARN]
	if !ok {
		return // 배포 부재가 사실이다
	}
	bg := &r.BlueGreen
	bg.Exists = true
	bg.DeploymentIdentifier, bg.Status, bg.CreateTime = d.Identifier, d.Status, d.CreateTime
	bg.Tasks, bg.Relations = d.Tasks, d.Relations
	tc, ok := p.targetClusters[d.TargetARN]
	if !ok {
		bg.Partial = len(d.Relations) > 0
		return
	}
	bg.TargetClusterIdentifier = tc.Identifier
	bg.TargetWriterEndpoint, bg.TargetReaderEndpoint, bg.TargetPort = tc.Endpoint, tc.ReaderEndpoint, tc.Port
	bg.TargetInstances = p.targetInstances[tc.Identifier]
	have := make(map[string]bool, len(bg.TargetInstances))
	for _, in := range bg.TargetInstances {
		have[in.Identifier] = true
	}
	for _, rel := range d.Relations {
		if !have[rel.TargetName] {
			bg.Partial = true
			break
		}
	}
}

// latestBySource 는 source ARN 마다 CreateTime 이 가장 최근인 배포 하나다(D-33).
func latestBySource(deps []Deployment) map[string]Deployment {
	out := make(map[string]Deployment, len(deps))
	for _, d := range deps {
		if cur, ok := out[d.SourceARN]; !ok || d.CreateTime.After(cur.CreateTime) {
			out[d.SourceARN] = d
		}
	}
	return out
}

func byIdentifier(cs []observation.Cluster) map[string]observation.Cluster {
	out := make(map[string]observation.Cluster, len(cs))
	for _, c := range cs {
		out[c.Identifier] = c
	}
	return out
}

// byCluster 는 instance 를 cluster 별로 나누고 이름순으로 둔다.
func byCluster(ins []observation.Instance) map[string][]observation.Instance {
	out := map[string][]observation.Instance{}
	for _, in := range ins {
		out[in.ClusterIdentifier] = append(out[in.ClusterIdentifier], in)
	}
	for _, l := range out {
		sort.Slice(l, func(i, j int) bool { return l[i].Identifier < l[j].Identifier })
	}
	return out
}

// sortedUnique 는 빈 값을 빼고 중복을 지운 뒤 정렬한다. 필터는 매 회차 같은 입력이면 같아야 한다.
func sortedUnique(s []string) []string {
	sort.Strings(s)
	out := s[:0]
	for i, v := range s {
		if v != "" && (i == 0 || v != s[i-1]) {
			out = append(out, v)
		}
	}
	return out
}
