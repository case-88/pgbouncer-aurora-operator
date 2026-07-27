// The layout lock: this repository's Go files are fixed to the list
// below. Adding, renaming, or removing a Go file fails go test until this
// list is deliberately updated too.
package layout

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const (
	crdByteBudget = 256 * 1024
	crdLineBudget = 6000
)

var fixed = []string{
	"api/v1alpha1/deepcopy.go",
	"api/v1alpha1/types.go",
	"api/v1alpha1/types_test.go",
	"cmd/agent/agent.go",
	"cmd/agent/config.go",
	"cmd/agent/main.go",
	"cmd/manager/config.go",
	"cmd/manager/main.go",
	"cmd/manager/manager.go",
	"internal/agent/admin.go",
	"internal/agent/agent_test.go",
	"internal/agent/applier.go",
	"internal/agent/files.go",
	"internal/agent/init.go",
	"internal/agent/kubeio.go",
	"internal/agent/render.go",
	"internal/agent/runner.go",
	"internal/agent/secrets.go",
	"internal/apply/apply.go",
	"internal/apply/apply_test.go",
	"internal/apply/config.go",
	"internal/apply/copytypes.go",
	"internal/apply/defaults.go",
	"internal/apply/render.go",
	"internal/apply/save.go",
	"internal/apply/service.go",
	"internal/apply/validate.go",
	"internal/apply/workload.go",
	"internal/contract/contract.go",
	"internal/contract/contract_test.go",
	"internal/control/bluegreen.go",
	"internal/control/bluegreen_coordinates.go",
	"internal/control/bluegreen_return.go",
	"internal/control/bluegreen_switch.go",
	"internal/control/control.go",
	"internal/control/control_test.go",
	"internal/control/evidence.go",
	"internal/control/failover.go",
	"internal/control/gate.go",
	"internal/control/health.go",
	"internal/control/readers.go",
	"internal/control/reclaim.go",
	"internal/control/status.go",
	"internal/control/upgrade.go",
	"internal/layout/layout_test.go",
	"internal/logging/logging.go",
	"internal/observe/coordinator.go",
	"internal/observe/discovery.go",
	"internal/observe/kube.go",
	"internal/observe/monitor.go",
	"internal/observe/monitor_test.go",
	"internal/observe/observe.go",
	"internal/observe/observe_test.go",
	"internal/observe/postgres.go",
	"internal/observe/rds.go",
	"internal/runtime/acceptance_test.go",
	"internal/runtime/claims.go",
	"internal/runtime/manager.go",
	"internal/runtime/reconcile.go",
	"internal/runtime/reconcile_test.go",
	"internal/runtime/rds_worker.go",
	"internal/runtime/schedule.go",
	"internal/runtime/upgrade.go",
	"internal/web/web.go",
	"internal/web/web_test.go",
}

func TestControlScenarioOwnership(t *testing.T) {
	tests := []struct {
		file      string
		forbidden []string
	}{
		{
			file: "internal/control/readers.go",
			forbidden: []string{
				"WriterVerdict",
				"BlueGreenVerdict",
				"Resource.Status.BlueGreen",
				"BlueGreenTargetMonitor",
				"greenClonePattern",
			},
		},
		{
			file: "internal/control/failover.go",
			forbidden: []string{
				"BlueGreenVerdict",
				"Status.BlueGreen",
				"BlueGreenTargetDiscovery",
				"BlueGreenTargetMonitor",
			},
		},
	}

	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join("../..", test.file))
		if err != nil {
			t.Fatalf("read %s: %v", test.file, err)
		}
		for _, token := range test.forbidden {
			if bytes.Contains(data, []byte(token)) {
				t.Errorf("%s must not own scenario state %q", test.file, token)
			}
		}
	}
}

func TestBlueGreenEntryStaysReadable(t *testing.T) {
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, filepath.Join("../..", "internal/control/bluegreen.go"), nil, 0)
	if err != nil {
		t.Fatalf("parse bluegreen.go: %v", err)
	}

	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Name.Name != "decideBlueGreen" {
			continue
		}
		lines := set.Position(function.End()).Line - set.Position(function.Pos()).Line + 1
		if lines > 80 {
			t.Fatalf("decideBlueGreen is %d lines; keep the entry flow at 80 lines or fewer", lines)
		}
		return
	}
	t.Fatal("decideBlueGreen not found")
}

func TestLayoutIsFixed(t *testing.T) {
	var got []string
	for _, root := range []string{"api", "cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join("../..", root), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(path, ".go") {
				return nil
			}
			rel, err := filepath.Rel("../..", path)
			if err != nil {
				return err
			}
			got = append(got, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}
	sort.Strings(got)
	want := append([]string(nil), fixed...)
	sort.Strings(want)

	wantSet := make(map[string]bool, len(want))
	for _, f := range want {
		wantSet[f] = true
	}
	gotSet := make(map[string]bool, len(got))
	for _, f := range got {
		gotSet[f] = true
	}
	for _, f := range want {
		if !gotSet[f] {
			t.Errorf("missing fixed file: %s", f)
		}
	}
	for _, f := range got {
		if !wantSet[f] {
			t.Errorf("unexpected go file (the layout is fixed; update the layout contract first): %s", f)
		}
	}
}

func TestCRDSizeBudget(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("../..", "deploy", "crd.yaml"))
	if err != nil {
		t.Fatalf("read generated CRD: %v", err)
	}
	if len(data) > crdByteBudget {
		t.Fatalf("generated CRD is %d bytes; budget is %d bytes", len(data), crdByteBudget)
	}
	lines := bytes.Count(data, []byte{'\n'})
	if len(data) > 0 && data[len(data)-1] != '\n' {
		lines++
	}
	if lines > crdLineBudget {
		t.Fatalf("generated CRD is %d lines; budget is %d lines", lines, crdLineBudget)
	}
}

func TestCRDContainsBlueGreenLifecycleSchema(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("../..", "deploy", "crd.yaml"))
	if err != nil {
		t.Fatalf("read generated CRD: %v", err)
	}
	for _, field := range [][]byte{
		[]byte("coordinates:"),
		[]byte("targetInventory:"),
		[]byte("sourceName:"),
		[]byte("targetName:"),
	} {
		if !bytes.Contains(data, field) {
			t.Errorf("generated CRD is missing %s", field)
		}
	}
	coordinateSchema := []byte("coordinates:\n                    type: object\n                    x-kubernetes-preserve-unknown-fields: true")
	if !bytes.Contains(data, coordinateSchema) {
		t.Errorf("generated CRD must keep controller-owned coordinates as a preserved object")
	}
}
