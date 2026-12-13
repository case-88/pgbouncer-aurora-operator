// §5.2 · 금지 목록을 AST 로 검사한다. 이 패키지는 제품 코드가 아니라 테스트가 전부다

package guard

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// modulePath 는 go.mod 의 module 줄이다. 우리 import 는 이 접두사를 떼고 비교한다.
const modulePath = "github.com/case-88/pgbouncer-aurora-operator"

const rulesPath = "../../.blueprint/05-building-blocks/README.md"

// Finding 은 위반 하나다.
type Finding struct {
	Package string
	Kind    string
	Item    string
	Pos     string // 파일:행
}

func (f Finding) String() string {
	return fmt.Sprintf("%s: %s %s (%s)", f.Package, f.Kind, f.Item, f.Pos)
}

func TestRules(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("cwd: %s", cwd)

	rules, err := ReadRules(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	byPackage := rulesByPackage(rules)
	t.Logf("rules: %d items, %d packages", len(rules), len(byPackage))
	for _, pkg := range sortedPackages(byPackage) {
		t.Logf("%s: %d rules", pkg, len(byPackage[pkg]))
	}
	t.Logf("rules=%d packages=%d", len(rules), len(byPackage))
	if len(rules) == 0 {
		t.Error("금지 목록에서 규칙을 하나도 읽지 못했다")
	}
	if len(byPackage) == 0 {
		t.Error("금지 목록에서 패키지를 하나도 읽지 못했다")
	}
}

func TestBoundariesHold(t *testing.T) {
	rules, err := ReadRules(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	byPackage := rulesByPackage(rules)

	var skipped, checked []string
	var findings []Finding
	for _, pkg := range sortedPackages(byPackage) {
		dir := filepath.Join("..", pkg)
		if _, err := os.Stat(dir); err != nil {
			if os.IsNotExist(err) {
				skipped = append(skipped, pkg)
				continue
			}
			t.Fatalf("패키지 %q 확인: %v", pkg, err)
		}
		checked = append(checked, pkg)
		got, err := ScanDir(pkg, dir, byPackage[pkg])
		if err != nil {
			t.Errorf("패키지 %q 검사: %v", pkg, err)
			continue
		}
		findings = append(findings, got...)
	}

	t.Logf("skipped (not yet created): %v", skipped)
	t.Logf("checked: %v", checked)
	t.Logf("findings: %d", len(findings))
	for _, f := range findings {
		t.Error(f)
	}
}

func TestScanCatchesViolations(t *testing.T) {
	rules, err := ReadRules(rulesPath)
	if err != nil {
		t.Fatal(err)
	}
	control := rulesByPackage(rules)["control"]
	if len(control) == 0 {
		t.Fatal("control 규칙이 없다")
	}

	findings, err := ScanDir("control", "testdata/violations", control)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range findings {
		t.Logf("%s", f)
		got = append(got, f.Kind+" "+f.Item)
	}
	for _, want := range []string{"import os", "call time.Now"} {
		found := false
		for _, g := range got {
			if g == want {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("스캐너가 %q 를 잡지 못했다: %v", want, got)
		}
	}
}

// ScanDir 은 pkg 디렉터리의 제품 코드(.go, _test.go 제외)만 검사한다.
// 하위 디렉터리는 보지 않는다 — pkg 는 패키지 하나다.
func ScanDir(pkg, dir string, rules []Rule) ([]Finding, error) {
	var findings []Finding
	fset := token.NewFileSet()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != dir {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		for _, imp := range file.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			p = trimModule(p)
			for _, r := range rules {
				if r.Kind != "import" || !importMatches(p, r.Item) {
					continue
				}
				findings = append(findings, Finding{pkg, r.Kind, r.Item, fileLine(fset, imp.Pos())})
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			name := ident.Name + "." + sel.Sel.Name
			for _, r := range rules {
				if r.Kind != "call" || r.Item != name {
					continue
				}
				findings = append(findings, Finding{pkg, r.Kind, r.Item, fileLine(fset, call.Pos())})
			}
			return true
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return findings, nil
}

// importMatches 는 규칙 항목이 import 경로와 같거나 그 아래 디렉터리인지 본다.
func importMatches(path, item string) bool {
	item = strings.TrimSuffix(item, "/")
	if item == "" {
		return false
	}
	return path == item || strings.HasPrefix(path, item+"/")
}

func trimModule(path string) string {
	if path == modulePath {
		return ""
	}
	return strings.TrimPrefix(path, modulePath+"/")
}

// fileLine 은 보고를 파일:행 으로 줄인다. 열은 규칙 판정에 쓰지 않는다.
func fileLine(fset *token.FileSet, pos token.Pos) string {
	p := fset.Position(pos)
	return fmt.Sprintf("%s:%d", p.Filename, p.Line)
}

func rulesByPackage(rules []Rule) map[string][]Rule {
	out := make(map[string][]Rule)
	for _, r := range rules {
		out[r.Package] = append(out[r.Package], r)
	}
	return out
}

func sortedPackages(byPackage map[string][]Rule) []string {
	out := make([]string, 0, len(byPackage))
	for pkg := range byPackage {
		out = append(out, pkg)
	}
	sort.Strings(out)
	return out
}
