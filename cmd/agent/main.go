// The config-agent runs beside PgBouncer: init mode prepares config files
// before first start, run mode converges PgBouncer onto the operator's
// desired state. All real work lives in internal/agent; this file only
// starts the program.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/case-88/pgbouncer-aurora-operator/internal/agent"
)

func main() {
	opts, err := agent.ParseOptions(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := agent.Run(ctx, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
