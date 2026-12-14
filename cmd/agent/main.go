// §5.15 · Agent 기동 배선. --init 이면 init container, 아니면 sidecar 다.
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

	"k8s.io/client-go/rest"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
)

func main() {
	opt, err := config.ParseAgent(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	env, err := agent.ReadEnv(os.Getenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := run(opt, env); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(opt config.Agent, env agent.Env) error {
	component := "agent"
	if opt.Init {
		component = "agent-init"
	}
	var h slog.Handler
	if env.LogFormat == "json" {
		h = slog.NewJSONHandler(os.Stderr, nil)
	} else {
		h = slog.NewTextHandler(os.Stderr, nil)
	}
	log := slogLogger{slog.New(h).With("component", component, "role", env.Role, "group", env.Group, "pod", env.PodName)}

	cfg, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("in-cluster config: %w", err)
	}
	// watch 가 아닌 호출의 client 에만 rest.Config.Timeout 을 건다. watch 는 Timeout 없는 별도 client 로 연다.
	k, err := agent.NewClientKube(cfg, log)
	if err != nil {
		return fmt.Errorf("kubernetes client: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if opt.Init {
		return agent.RunInit(ctx, env, k, agent.DefaultPaths(), log)
	}
	return agent.Run(ctx, env, k, agent.DefaultPaths(), agent.DefaultOptions(), time.Now, log)
}

// slogLogger 는 agent.Logger 를 slog 로 채운다.
type slogLogger struct{ l *slog.Logger }

func (s slogLogger) Info(msg string, kv ...any) { s.l.Info(msg, kv...) }
func (s slogLogger) Error(msg string, err error, kv ...any) {
	s.l.Error(msg, append([]any{"err", err}, kv...)...)
}
