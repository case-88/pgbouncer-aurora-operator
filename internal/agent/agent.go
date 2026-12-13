package agent

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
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
func RunInit(ctx context.Context, env Env, k Kube, p Paths, log Logger) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	box := newLatestBox()
	watchDone := make(chan error, 1)
	go func() { watchDone <- k.WatchConfigMap(ctx, env.Namespace, env.ConfigMap, box.set) }()
	defer func() { cancel(); <-watchDone }()

	lastReason := ""
	waiting := func(reason string, err error) {
		if reason == lastReason {
			return
		}
		lastReason = reason
		if err != nil {
			log.Error("init waiting: "+reason, err)
		} else {
			log.Info("init waiting: " + reason)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-box.pending:
		}
		raw := box.get()
		if len(raw) == 0 {
			waiting("no desired published", nil)
			continue
		}
		d, err := contract.Decode(raw)
		if err != nil {
			waiting("desired is not readable", err)
			continue
		}
		if d.Group != env.Group || string(d.Role) != env.Role {
			waiting("desired is for another identity", fmt.Errorf("desired group=%q role=%q, pod group=%q role=%q", d.Group, d.Role, env.Group, env.Role))
			continue
		}
		m, err := renderInit(d, p)
		if err != nil {
			// 렌더·쓰기 실패는 기다려도 같은 결과일 수 있지만, Secret 교체나 다음 게시로 풀릴 수 있다. 다음 알림을 기다린다.
			waiting("render failed", err)
			continue
		}
		log.Info("init rendered", "contract", m.ContractVersion, "generation", m.DesiredGeneration)
		return nil
	}
}

func renderInit(d contract.Desired, p Paths) (Marker, error) {
	s, err := ReadSecrets(p.ManagerSecretDir, p.UserSecretDir)
	if err != nil {
		return Marker{}, err
	}
	files, err := Render(d, s)
	if err != nil {
		return Marker{}, err
	}
	port, err := strconv.Atoi(d.Settings["listen_port"])
	if err != nil || port < 1 || port > 65535 || d.Settings["unix_socket_dir"] == "" {
		return Marker{}, fmt.Errorf("desired settings lack a usable unix_socket_dir/listen_port")
	}
	if _, err := WriteAtomic(p.INI, files.INI); err != nil {
		return Marker{}, err
	}
	if _, err := WriteAtomic(p.Userlist, files.Userlist); err != nil {
		return Marker{}, err
	}
	m := Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration,
		SocketDir: d.Settings["unix_socket_dir"], ListenPort: port}
	return m, WriteMarker(p.Marker, m)
}

// applyRetry 는 필수 적용이 실패한 뒤 같은 게시물을 다시 시도하기까지의 간격이다.
const applyRetry = 5 * time.Second

// Run 은 sidecar 다. marker 의 socket 좌표로 B·C 를 열고 display·watch·적용 loop 를 띄운다.
// ctx 가 끝나면 셋을 합류시킨 뒤 B·C 연결을 닫는다.
func Run(ctx context.Context, env Env, k Kube, p Paths, opt Options, clock func() time.Time, log Logger) error {
	m, err := ReadMarker(p.Marker)
	if err != nil {
		return fmt.Errorf("read render marker: %w", err)
	}
	if m.SocketDir == "" || m.ListenPort == 0 {
		return errors.New("render marker has no socket coordinates; the init container did not run")
	}
	secrets := func() (Secrets, error) { return ReadSecrets(p.ManagerSecretDir, p.UserSecretDir) }
	dialer := SocketDialer{Dir: m.SocketDir, Port: m.ListenPort, Secrets: secrets, Timeout: opt.DialTimeout}
	store := podStore{k: k, namespace: env.Namespace, pod: env.PodName}
	state := &State{}
	b, c := newLink(dialer, opt.DialTimeout), newLink(dialer, opt.DialTimeout)
	defer b.close()
	defer c.close()
	disp := &Display{
		C: c, B: b, Store: store, State: state, Clock: clock, Log: log,
		SelfResumeAfter: env.SelfResumeAfter, ReadEvery: opt.ReadEvery, PublishEvery: opt.PublishEvery,
	}
	ap, err := NewApplier(ctx, p, secrets, dialer, store, clock, log, state, disp)
	if err != nil {
		return err
	}
	ap.group, ap.role, ap.dialTimeout = env.Group, env.Role, opt.DialTimeout
	disp.OnSelfResume, disp.CurrentAck = ap.MarkSelfResumed, ap.Current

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
	defer wg.Wait()
	defer cancel()

	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-box.pending:
		case <-retry:
		}
		retry = nil
		if out := ap.Apply(ctx, box.get()); out == OutcomeFailed && ctx.Err() == nil {
			// 같은 Desired 를 다시 읽어 다시 한다. 재시도 상태를 따로 두지 않는다.
			retry = time.After(applyRetry)
		}
	}
}

func parseInt(s string) (int64, error) { return strconv.ParseInt(s, 10, 64) }
