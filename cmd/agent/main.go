// §5.15 · cmd/agent · Agent 프로세스
//
// 공개 flag 는 --init 하나다. 나머지는 Pod 계약의 환경 변수(D-25)와 고정 mount 경로다. Secret API 를 부르지 않는다.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, "agent:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	opts, err := config.ParseAgent(args)
	if err != nil {
		return err
	}
	env, err := agent.ReadEnv(agent.OSEnv)
	if err != nil {
		return err
	}
	log := newLogger(env)
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("in-cluster config: %w", err)
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	kube := agent.ClientKube{Client: cs}
	paths := agent.DefaultPaths()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if opts.Init {
		return agent.RunInit(ctx, env, kube, paths, log)
	}
	log.Info("Agent sidecar 기동", "role", env.Role, "configmap", env.ConfigMap, "selfResumeAfter", env.SelfResumeAfter.String())
	return agent.Run(ctx, env, kube, paths, agent.DefaultOptions(), time.Now, log)
}

// slogLogger 는 agent.Logger 를 slog 로 잇는다. 1차 로그 어휘: component=agent, 사건별 data 는 kv.
type slogLogger struct{ l *slog.Logger }

func (s slogLogger) Info(msg string, kv ...any) { s.l.Info(msg, kv...) }
func (s slogLogger) Error(msg string, err error, kv ...any) {
	s.l.Error(msg, append(kv, "error", err)...)
}

func newLogger(env agent.Env) agent.Logger {
	var h slog.Handler
	if env.LogFormat == "json" {
		h = slog.NewJSONHandler(os.Stdout, nil)
	} else {
		h = slog.NewTextHandler(os.Stdout, nil)
	}
	return slogLogger{slog.New(h).With("component", "agent", "role", env.Role, "pod", env.PodName)}
}
