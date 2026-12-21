package agent

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Env 는 Pod 가 환경 변수로 주는 값이다(D-25). 이름은 contract 가 정한다.
type Env struct {
	Namespace       string        // PGBA_NAMESPACE
	PodName         string        // PGBA_POD_NAME
	Group           string        // PGBA_GROUP           g.String()
	Role            string        // PGBA_ROLE            writer | reader
	ConfigMap       string        // PGBA_CONFIGMAP       자기 그룹 ConfigMap 이름
	LogFormat       string        // PGBA_LOG_FORMAT      plain | json
	SelfResumeAfter time.Duration // PGBA_SELF_RESUME_AFTER
}

// Options 는 sidecar 의 Agent 시간이다. 사용자 설정이 아니다.
type Options struct {
	DialTimeout  time.Duration // 관리 연결 성립 제한
	ReadEvery    time.Duration // C 연결 읽기 주기
	PublishEvery time.Duration // state·stats annotation 갱신 주기
}

func DefaultOptions() Options {
	return Options{DialTimeout: 5 * time.Second, ReadEvery: 10 * time.Second, PublishEvery: time.Minute}
}

// groupPattern 은 g.String() 형식이다. 이름 자리에 writer·reader 는 오지 않는다(아래에서 따로 거른다).
var groupPattern = regexp.MustCompile(`^(writer|reader|reader-[a-z0-9]([-a-z0-9]*[a-z0-9])?)$`)

// ReadEnv 는 일곱 값을 읽는다. PGBA_LOG_FORMAT 을 뺀 여섯 개가 필수이고, 위반 전부를 모은다.
// Group 과 Role 은 각자 형식만 보고 서로 견주지 않는다. 기본값을 만들지 않는다.
func ReadEnv(get func(name string) string) (Env, error) {
	e := Env{
		Namespace: get(contract.EnvNamespace),
		PodName:   get(contract.EnvPodName),
		Group:     get(contract.EnvGroup),
		Role:      get(contract.EnvRole),
		ConfigMap: get(contract.EnvConfigMap),
		LogFormat: get(contract.EnvLogFormat),
	}
	var errs []error
	for _, req := range []struct{ name, v string }{
		{contract.EnvNamespace, e.Namespace},
		{contract.EnvPodName, e.PodName},
		{contract.EnvGroup, e.Group},
		{contract.EnvRole, e.Role},
		{contract.EnvConfigMap, e.ConfigMap},
		{contract.EnvSelfResumeAfter, get(contract.EnvSelfResumeAfter)},
	} {
		if req.v == "" {
			errs = append(errs, fmt.Errorf("%s is required", req.name))
		}
	}
	if e.Group != "" && (!groupPattern.MatchString(e.Group) || e.Group == "reader-writer" || e.Group == "reader-reader") {
		errs = append(errs, fmt.Errorf("%s=%q is not writer, reader or reader-<name>", contract.EnvGroup, e.Group))
	}
	if e.Role != "" && e.Role != string(contract.RoleWriter) && e.Role != string(contract.RoleReader) {
		errs = append(errs, fmt.Errorf("%s=%q is not writer or reader", contract.EnvRole, e.Role))
	}
	switch e.LogFormat {
	case "":
		e.LogFormat = "plain"
	case "plain", "json":
	default:
		errs = append(errs, fmt.Errorf("%s=%q is not plain or json", contract.EnvLogFormat, e.LogFormat))
	}
	if raw := get(contract.EnvSelfResumeAfter); raw != "" {
		d, err := time.ParseDuration(raw)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s=%q: %v", contract.EnvSelfResumeAfter, raw, err))
		case d <= 0:
			errs = append(errs, fmt.Errorf("%s=%q must be positive", contract.EnvSelfResumeAfter, raw))
		default:
			e.SelfResumeAfter = d
		}
	}
	return e, errors.Join(errs...)
}

// latestBox 는 watch 콜백과 적용 loop 사이의 최신 게시물이다. pending 은 용량 1 — 바뀔 일이 있었다는 사실만 필요하다.
type latestBox struct {
	mu      sync.Mutex
	raw     []byte
	pending chan struct{}
}

func newLatestBox() *latestBox { return &latestBox{pending: make(chan struct{}, 1)} }

func (b *latestBox) set(data map[string]string) {
	var raw []byte
	if v, ok := data[contract.CurrentKey]; ok {
		raw = []byte(v)
	}
	b.mu.Lock()
	b.raw = raw
	b.mu.Unlock()
	select {
	case b.pending <- struct{}{}:
	default:
	}
}

func (b *latestBox) get() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.raw
}

// RunInit 은 자기 key 에 유효한 게시물이 나올 때까지 기다린 뒤 두 파일과 marker 를 쓰고 nil 로 끝난다(D-103).
// 없거나 깨졌거나 신원이 다르면 아무것도 쓰지 않고 기다린다. ctx 가 끝나면 ctx.Err() 를 돌려준다.
// 기다리는 사유는 바뀔 때마다 로그와 state annotation(initWaiting)에 남긴다. 렌더·쓰기 실패는 Secret 을 고치면 풀리는데
// Secret 변화는 알림을 만들지 않으므로 applyRetry 마다 다시 본다.
func RunInit(ctx context.Context, env Env, k Kube, p Paths, log Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	box := newLatestBox()
	watchDone := make(chan error, 1)
	go func() { watchDone <- k.WatchConfigMap(ctx, env.Namespace, env.ConfigMap, box.set) }()
	defer func() { cancel(); <-watchDone }()

	store := podStore{k: k, namespace: env.Namespace, pod: env.PodName}
	var retry <-chan time.Time
	logged, published, publishFailed := "", "", ""
	// waiting 은 사유(오류 문구 포함)가 바뀌면 다시 로그하고 state annotation 에 쓴다. again 이면 applyRetry 뒤 다시 깨운다.
	waiting := func(reason string, err error, again bool) {
		msg := reason
		if err != nil {
			msg += ": " + err.Error()
		}
		if msg != logged {
			logged = msg
			if err != nil {
				log.Error("init waiting: "+reason, err)
			} else {
				log.Info("init waiting: " + reason)
			}
		}
		if msg != published {
			st := &State{}
			st.waiting(msg)
			if perr := store.StoreState(ctx, st.json()); perr == nil {
				published = msg
			} else if ctx.Err() == nil {
				again = true // 못 쓴 사유는 다시 써 본다
				if publishFailed != msg {
					publishFailed = msg
					log.Error("record init waiting reason", perr)
				}
			}
		}
		if again {
			retry = time.After(applyRetry)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-box.pending:
		case <-retry:
		}
		// select 는 준비된 갈래 가운데 하나를 무작위로 고른다. ctx 가 끝났으면 게시물이 와 있어도 렌더를 시작하지 않는다.
		if err := ctx.Err(); err != nil {
			return err
		}
		retry = nil
		raw := box.get()
		if len(raw) == 0 {
			waiting("no desired published", nil, false)
			continue
		}
		d, err := contract.Decode(raw)
		if err != nil {
			waiting("desired is not readable", err, false)
			continue
		}
		if d.Group != env.Group || string(d.Role) != env.Role {
			waiting("desired is for another identity", fmt.Errorf("desired group=%q role=%q, pod group=%q role=%q", d.Group, d.Role, env.Group, env.Role), false)
			continue
		}
		m, err := renderInit(d, p)
		if err != nil {
			// Secret 을 고치거나 다음 게시가 오면 풀릴 수 있다. Secret 변화는 알림이 없으므로 시간으로 다시 본다.
			waiting("render failed", err, true)
			continue
		}
		if published != "" {
			// 남긴 사유를 지운다. 지우지 못해도 sidecar 의 첫 게시가 state annotation 을 통째로 바꾼다.
			if perr := store.StoreState(ctx, (&State{}).json()); perr != nil {
				log.Error("clear init waiting reason", perr)
			}
		}
		log.Info("init rendered", "contract", m.ContractVersion, "generation", m.DesiredGeneration)
		return nil
	}
}

func renderInit(d contract.Desired, p Paths) (Marker, error) {
	// socket 좌표는 Manager 의 Validate·Pod 렌더와 같은 규칙으로 읽는다. ConfigMap 을 손으로 고쳐도 marker 가 PgBouncer 가
	// 실제로 여는 socket 과 갈리지 않게 한다 — PgBouncer 는 "06432" 를 8진수로 읽고 값 앞뒤 공백을 뗀다.
	port := pgbouncer.ListenPort(pgbouncer.Config{Settings: pgbouncer.Section(d.Settings)})
	dir := d.Settings["unix_socket_dir"]
	if port == 0 || dir == "" || strings.TrimSpace(dir) != dir {
		return Marker{}, fmt.Errorf("desired settings lack a usable unix_socket_dir/listen_port: unix_socket_dir=%q listen_port=%q", dir, d.Settings["listen_port"])
	}
	s, err := ReadSecrets(p.ManagerSecretDir, p.UserSecretDir)
	if err != nil {
		return Marker{}, err
	}
	files, err := Render(d, s)
	if err != nil {
		return Marker{}, err
	}
	if _, err := WriteAtomic(p.INI, files.INI); err != nil {
		return Marker{}, err
	}
	if _, err := WriteAtomic(p.Userlist, files.Userlist); err != nil {
		return Marker{}, err
	}
	m := Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration, SocketDir: dir, ListenPort: port}
	return m, WriteMarker(p.Marker, m)
}

// applyRetry 는 필수 적용이 실패한 뒤 같은 게시물을 다시 시도하기까지의 간격이다. init 의 렌더 실패도 이 간격으로 다시 본다.
const applyRetry = 5 * time.Second

// ackLoadRetry 는 기동 때 Ack 를 읽지 못하면 다시 읽기까지의 첫 간격이다. 실패마다 두 배, ackLoadRetryMax 까지 는다.
const ackLoadRetry, ackLoadRetryMax = time.Second, 30 * time.Second

// refreshEvery 는 Secret 이 바뀐 줄 모르더라도 Ack 한 세대를 다시 렌더해 보는 주기다(Applier.Refresh).
// secretCheckEvery 는 Secret mount 의 `..data` 대상을 견주는 주기다. 바뀌었으면 refreshEvery 를 기다리지 않고 Refresh 한다.
const refreshEvery, secretCheckEvery = 30 * time.Second, 2 * time.Second

// Run 은 sidecar 다. marker 의 socket 좌표로 B·C 를 열고 display·watch 를 띄운 뒤, Ack 를 읽고 적용 loop 를 돈다.
// Display(자가 해제 감시)는 Ack 를 읽기 전부터 돈다 — Ack 를 못 읽는 동안(API 단절)에는 적용하지 않지만 남은 pause 는 풀어야 한다.
// ctx 가 끝나면 goroutine 들을 합류시키고, 재고 있던 pause 를 RESUME 한 번으로 푼 뒤 B·C 연결을 닫는다.
func Run(ctx context.Context, env Env, k Kube, p Paths, opt Options, clock func() time.Time, log Logger) error {
	m, err := ReadMarker(p.Marker)
	if err != nil {
		return fmt.Errorf("read render marker: %w", err)
	}
	if m.SocketDir == "" || m.ListenPort == 0 {
		return errors.New("render marker has no socket coordinates; the init container did not run")
	}
	secrets := func() (Secrets, error) { return ReadSecrets(p.ManagerSecretDir, p.UserSecretDir) }
	dialer := &SocketDialer{Dir: m.SocketDir, Port: m.ListenPort, Secrets: secrets, Userlist: p.Userlist, Timeout: opt.DialTimeout, Log: log}
	store := podStore{k: k, namespace: env.Namespace, pod: env.PodName}
	state := &State{}
	b, c := newLink(dialer, opt.DialTimeout), newLink(dialer, opt.DialTimeout)
	defer b.close()
	defer c.close()
	var applier atomic.Pointer[Applier] // Ack 를 읽은 뒤에 채운다
	disp := &Display{
		C: c, B: b, Store: store, State: state, Clock: clock, Log: log,
		SelfResumeAfter: env.SelfResumeAfter, ReadEvery: opt.ReadEvery, PublishEvery: opt.PublishEvery,
		CurrentAck: func() (contract.Ack, bool) {
			if a := applier.Load(); a != nil {
				return a.Current()
			}
			return contract.Ack{}, false
		},
		OnSelfResume: func(ctx context.Context, tuple contract.Ack) error {
			return applier.Load().MarkSelfResumed(ctx, tuple) // 세대가 정해진 기록만 온다. 세대는 Ack 를 읽은 뒤에만 정해진다
		},
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	box := newLatestBox()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); disp.Run(ctx) }()
	go func() {
		defer wg.Done()
		if err := k.WatchConfigMap(ctx, env.Namespace, env.ConfigMap, box.set); err != nil {
			log.Error("configmap watch ended", err)
		}
	}()
	defer disp.releaseOnExit()
	defer wg.Wait()
	defer cancel()

	ap := loadApplier(ctx, p, secrets, dialer, store, clock, log, state, disp)
	if ap == nil {
		return nil // Ack 를 읽기 전에 ctx 가 끝났다
	}
	ap.group, ap.role, ap.dialTimeout = env.Group, env.Role, opt.DialTimeout
	applier.Store(ap)
	disp.bindAck(ap.Current())

	mounts := newSecretMounts(p.ManagerSecretDir, p.UserSecretDir)
	check := time.NewTicker(secretCheckEvery)
	defer check.Stop()
	lastRefresh := time.Now()
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-box.pending:
		case <-retry:
		case <-check.C:
			// Refresh 는 적용과 같은 goroutine 에서 돈다 — 적용 회차와 겹치지 않는다.
			if mounts.changed() || time.Since(lastRefresh) >= refreshEvery {
				lastRefresh = time.Now()
				ap.Refresh(ctx)
			}
			continue
		}
		retry = nil
		if out := ap.Apply(ctx, box.get()); out == OutcomeFailed && ctx.Err() == nil {
			// 같은 Desired 를 다시 읽어 다시 한다. 재시도 상태를 따로 두지 않는다.
			retry = time.After(applyRetry)
		}
	}
}

// loadApplier 는 Ack 를 읽을 때까지 NewApplier 를 다시 부른다(ackLoadRetry 부터 두 배씩). ctx 가 끝나면 nil 이다.
// Ack 를 못 읽은 채 시작하면 이미 적용한 세대를 새 Pod 처럼 처음부터 다시 하게 되므로 기다린다.
func loadApplier(ctx context.Context, p Paths, secrets func() (Secrets, error), dial Dialer, store podStore,
	clock func() time.Time, log Logger, state *State, disp *Display) *Applier {
	wait, lastErr := ackLoadRetry, ""
	for {
		ap, err := NewApplier(ctx, p, secrets, dial, store, clock, log, state, disp)
		if err == nil {
			return ap
		}
		if ctx.Err() != nil {
			return nil
		}
		if msg := err.Error(); msg != lastErr {
			lastErr = msg
			log.Error("cannot read the ack annotation; not applying until it is read", err)
			state.applyError(msg)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
		wait = min(wait*2, ackLoadRetryMax)
	}
}

func parseInt(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }
