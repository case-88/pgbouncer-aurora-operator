// §5.14 · internal/agent · 진입점: 환경 변수 → init 한 번 렌더 / sidecar 적용 loop
//
// 같은 바이너리를 --init 으로 실행하면 자기 Contract key 의 현재 Desired 를 한 번 렌더하고 marker 를 남긴 뒤 종료한다.
// flag 가 없으면 sidecar 로 ConfigMap watch → 적용 → Ack 를 계속하고, C 연결로 표시와 자가 해제 감시를 유지한다.
package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/pgbouncer"
)

// Env 는 Pod 가 환경 변수로 주는 값이다(D-25). 이름은 contract 가 정한다.
type Env struct {
	Namespace       string
	PodName         string
	Role            string
	ConfigMap       string
	LogFormat       string
	SelfResumeAfter time.Duration
}

// ReadEnv 는 여섯 환경 변수를 읽는다. 하나라도 비면 기동 오류다.
func ReadEnv(get func(string) string) (Env, error) {
	e := Env{Namespace: get(contract.EnvNamespace), PodName: get(contract.EnvPodName), Role: get(contract.EnvRole), ConfigMap: get(contract.EnvConfigMap), LogFormat: get(contract.EnvLogFormat)}
	var errs []error
	for name, v := range map[string]string{contract.EnvNamespace: e.Namespace, contract.EnvPodName: e.PodName, contract.EnvRole: e.Role, contract.EnvConfigMap: e.ConfigMap} {
		if v == "" {
			errs = append(errs, fmt.Errorf("환경 변수 %s 가 비어 있다", name))
		}
	}
	if e.Role != string(contract.RoleWriter) && e.Role != string(contract.RoleReader) {
		errs = append(errs, fmt.Errorf("%s 는 writer 또는 reader 여야 한다: %q", contract.EnvRole, e.Role))
	}
	if raw := get(contract.EnvSelfResumeAfter); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s 는 양의 duration 이어야 한다: %q", contract.EnvSelfResumeAfter, raw))
		}
		e.SelfResumeAfter = d
	} else {
		errs = append(errs, fmt.Errorf("환경 변수 %s 가 비어 있다", contract.EnvSelfResumeAfter))
	}
	if e.LogFormat == "" {
		e.LogFormat = "plain"
	}
	return e, errors.Join(errs...)
}

// currentDesired 는 ConfigMap data 에서 자기 Contract key 의 바이트다. 없으면 nil.
func currentDesired(data map[string]string) []byte {
	if data == nil {
		return nil
	}
	s, ok := data[contract.CurrentKey]
	if !ok || s == "" {
		return nil
	}
	return []byte(s)
}

// RunInit 은 init container 다. 게시된 Desired 가 없으면 marker (0,0) 을 쓰고 기본 설정으로 둔다.
func RunInit(ctx context.Context, env Env, k Kube, p Paths, log Logger) error {
	var raw []byte
	first := make(chan struct{}, 1)
	wctx, cancel := context.WithCancel(ctx)
	go func() {
		_ = k.WatchConfigMap(wctx, env.Namespace, env.ConfigMap, func(data map[string]string) {
			raw = currentDesired(data)
			select {
			case first <- struct{}{}:
			default:
			}
		})
	}()
	select {
	case <-first:
	case <-ctx.Done():
		cancel()
		return ctx.Err()
	}
	cancel()
	if raw == nil {
		log.Info("게시된 Desired 가 없다. marker (0,0) 을 남기고 기본 설정을 유지한다", "contract", contract.Version)
		return WriteMarker(p.Marker, Marker{})
	}
	d, err := contract.Decode(raw)
	if err != nil {
		// 깨진 현행 게시물: 오류를 남기고 기본 설정으로 시작한다. sidecar 가 같은 오류를 계속 보고한다.
		log.Error("현행 key 의 Desired 를 해석할 수 없다. marker (0,0)", err)
		return WriteMarker(p.Marker, Marker{})
	}
	secrets, err := ReadSecrets(p.ManagerSecretDir, p.UserSecretDir)
	if err != nil {
		return err
	}
	files, err := Render(d, secrets)
	if err != nil {
		return err
	}
	if _, err := writeFiles(p, files); err != nil {
		return err
	}
	if err := WriteMarker(p.Marker, Marker{ContractVersion: d.ContractVersion, DesiredGeneration: d.DesiredGeneration}); err != nil {
		return err
	}
	log.Info("첫 설정을 렌더했다", "contract", d.ContractVersion, "generation", d.DesiredGeneration)
	return nil
}

// Options 는 sidecar 의 Agent 시간이다. 사용자 설정이 아니다.
type Options struct {
	DialTimeout  time.Duration // 관리 연결 성립 제한
	ReadEvery    time.Duration // C 연결 읽기 주기(10초)
	PublishEvery time.Duration // annotation 갱신 주기(1분)
}

// DefaultOptions 는 1차 값이다.
func DefaultOptions() Options {
	return Options{DialTimeout: 5 * time.Second, ReadEvery: 10 * time.Second, PublishEvery: time.Minute}
}

// Run 은 sidecar 다. ctx 가 끝나면 B·C 연결을 닫고 돌아온다.
func Run(ctx context.Context, env Env, k Kube, p Paths, opt Options, clock func() time.Time, log Logger) error {
	secrets := func() (Secrets, error) { return ReadSecrets(p.ManagerSecretDir, p.UserSecretDir) }
	s, err := secrets()
	if err != nil {
		return err
	}
	// Admin 연결 재료: 파일이 아직 없으면 기본값(init 이 (0,0) 을 남긴 경우)이다. listen_port·socket_dir 은 Desired 의 settings 에 있으므로 적용마다 갱신한다.
	dialer := &dynamicDialer{user: s.AdminUser, password: s.AdminPassword, timeout: opt.DialTimeout, dir: pgbouncer.DefaultUnixSocketDir, port: defaultPort()}
	store := podStore{k: k, namespace: env.Namespace, name: env.PodName}
	state := &State{}
	display := &Display{C: &link{dial: dialer}, B: &link{dial: dialer}, Store: store, State: state, Clock: clock, Log: log, SelfResumeAfter: env.SelfResumeAfter,
		ReadEvery: opt.ReadEvery, PublishEvery: opt.PublishEvery, NewTimer: func(d time.Duration) <-chan time.Time { return time.After(d) }}
	applier, err := NewApplier(ctx, p, secrets, dialer, store, clock, log, state, display)
	if err != nil {
		return err
	}
	applier.B = display.B // RELOAD·KILL_CLIENT·RESUME 과 안전망 RESUME 은 같은 B 연결이다
	display.OnSelfResume = applier.MarkSelfResumed

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); display.Run(ctx) }()

	// ConfigMap watch → 최신 바이트 하나로 합쳐 적용한다. 적용 중 온 변화는 다음 회차 하나로 남긴다.
	var mu sync.Mutex
	var latest []byte
	pending := make(chan struct{}, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = k.WatchConfigMap(ctx, env.Namespace, env.ConfigMap, func(data map[string]string) {
			mu.Lock()
			latest = currentDesired(data)
			mu.Unlock()
			select {
			case pending <- struct{}{}:
			default:
			}
		})
	}()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			display.B.drop()
			return nil
		case <-pending:
		}
		mu.Lock()
		raw := latest
		mu.Unlock()
		if raw != nil {
			if d, err := contract.Decode(raw); err == nil {
				dialer.update(d)
			}
		}
		if out := applier.Apply(ctx, raw); out == OutcomeFailed {
			// 필수 실패: 같은 Desired 를 다음 회차에 다시 적용한다. 별도 retry 상태 없이 잠깐 뒤 다시 깨운다.
			go func() {
				select {
				case <-ctx.Done():
				case <-time.After(opt.DialTimeout):
					select {
					case pending <- struct{}{}:
					default:
					}
				}
			}()
		}
	}
}

// dynamicDialer 는 Desired 의 listen_port·unix_socket_dir 을 따라가는 SocketDialer 다.
type dynamicDialer struct {
	mu       sync.Mutex
	user     string
	password string
	timeout  time.Duration
	dir      string
	port     int
}

func (d *dynamicDialer) update(desired contract.Desired) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if v := desired.Settings["unix_socket_dir"]; v != "" {
		d.dir = v
	}
	if v := desired.Settings["listen_port"]; v != "" {
		if p, err := strconv.Atoi(v); err == nil {
			d.port = p
		}
	}
}

func (d *dynamicDialer) Dial(ctx context.Context) (Admin, error) {
	d.mu.Lock()
	sd := SocketDialer{Dir: d.dir, Port: d.port, User: d.user, Password: d.password, Timeout: d.timeout}
	d.mu.Unlock()
	return sd.Dial(ctx)
}

// OSEnv 는 os.Getenv 다.
func OSEnv(name string) string { return os.Getenv(name) }

func defaultPort() int {
	p, _ := strconv.Atoi(pgbouncer.DefaultListenPort)
	return p
}
