// Tests for the agent apply flow: generation handling, apply-mode
// execution order, and ack correctness (including failure reporting).
package agent

import (
	"strings"
	"testing"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

func TestRenderINIWriterSingleHost(t *testing.T) {
	got := RenderINI(contract.Desired{
		Role:         contract.RoleWriter,
		BackendHosts: []string{"db-1.example"},
		BackendPort:  5432,
		Settings: map[string]string{
			"pool_mode":   "transaction",
			"listen_port": "6432",
		},
	})
	want := "[databases]\n" +
		"* = host=db-1.example port=5432\n" +
		"\n" +
		"[pgbouncer]\n" +
		"listen_port = 6432\n" +
		"pool_mode = transaction\n"
	if got != want {
		t.Fatalf("writer ini mismatch:\n got: %q\nwant: %q", got, want)
	}
}

func TestRenderINIReaderJoinsHostsInDecidedOrder(t *testing.T) {
	got := RenderINI(contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"db-0.example", "db-2.example"},
		BackendPort:  5432,
		Database: map[string]string{
			"server_login_retry": "1",
			"load_balance_hosts": "round-robin",
		},
	})
	if !strings.Contains(got, "* = host=db-0.example,db-2.example port=5432 load_balance_hosts=round-robin server_login_retry=1\n") {
		t.Fatalf("reader databases line mismatch:\n%s", got)
	}
}

func TestRenderINIIsDeterministic(t *testing.T) {
	d := contract.Desired{
		Role:         contract.RoleReader,
		BackendHosts: []string{"a.example", "b.example"},
		BackendPort:  5432,
		Settings:     map[string]string{"b": "2", "a": "1", "c": "3"},
		Database:     map[string]string{"y": "2", "x": "1"},
	}
	first := RenderINI(d)
	for i := 0; i < 32; i++ {
		if RenderINI(d) != first {
			t.Fatalf("render is not deterministic")
		}
	}
	if !strings.Contains(first, "a = 1\nb = 2\nc = 3\n") {
		t.Fatalf("settings must render sorted by key:\n%s", first)
	}
}
