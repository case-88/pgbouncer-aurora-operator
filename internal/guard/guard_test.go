// §5.2 · internal/guard
package guard

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	rulesDoc   = "../../.blueprint/05-building-blocks/README.md"
	modulePath = "github.com/case-88/pgbouncer-aurora-operator"
)

// TestBoundaries 는 저장소 전체를 §5.2 금지 목록과 대조한다. 위반 하나가 곧 실패다.
func TestBoundaries(t *testing.T) {
	rules, err := ParseRules(rulesDoc)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) == 0 {
		t.Fatal("규칙이 하나도 없다")
	}
	violations, skipped, err := Check("../..", modulePath, rules)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range skipped {
		t.Logf("아직 없는 패키지, 건너뜀: internal/%s", s)
	}
	for _, v := range violations {
		t.Error(v)
	}
}

// TestCheckerDetects 는 검사기 자체를 가짜 모듈로 시험한다. 규칙을 못 읽는 검사기는 통과만 시키기 때문이다.
func TestCheckerDetects(t *testing.T) {
	root := t.TempDir()
	write := func(rel, src string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("internal/control/a.go", `package control
import (
	"encoding/json"
	"net/http"
	clock "time"
	"example.com/m/internal/observe/cache"
	"example.com/m/internal/observation"
)
var _ = json.Marshal
var _ = http.Get
var _ = cache.X
var _ = observation.X
func f() { _ = clock.Now(); _ = clock.Duration(1); g := clock.Now; _ = g }
`)
	write("internal/control/a_test.go", `package control
import "time"
var _ = time.Now
`)
	write("internal/control/sub/b.go", `package sub
import "os"
var _ = os.Getenv
`)
	write("internal/observe/pg/c.go", `package pg
import "example.com/m/internal/observe/cache"
var _ = cache.X
`)
	write("internal/observe/cache/d.go", `package cache
var X = 1
`)
	write("rules.md", "```guard\ncontrol      import  net os encoding/json internal/observe\ncontrol      call    time.Now\nobserve/pg   import  internal/observe/cache\nmissing      import  os\n```\n")

	rules, err := ParseRules(filepath.Join(root, "rules.md"))
	if err != nil {
		t.Fatal(err)
	}
	violations, skipped, err := Check(root, "example.com/m", rules)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(skipped, ",") != "missing" {
		t.Errorf("skipped = %v, want [missing]", skipped)
	}
	want := []string{
		"internal/control/a.go: control import 금지인데 encoding/json",
		"internal/control/a.go: control import 금지인데 example.com/m/internal/observe/cache",
		"internal/control/a.go: control import 금지인데 net/http",
		"internal/control/a.go:13: control call 금지인데 clock.Now",
		"internal/control/a.go:13: control call 금지인데 clock.Now",
		"internal/control/sub/b.go: control import 금지인데 os",
		"internal/observe/pg/c.go: observe/pg import 금지인데 example.com/m/internal/observe/cache",
	}
	var got []string
	for _, v := range violations {
		got = append(got, v.String())
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("위반 목록이 다르다.\n got:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestImportMatches(t *testing.T) {
	cases := []struct {
		p, item string
		want    bool
	}{
		{"k8s.io/api/core/v1", "k8s.io/", true},
		{"net", "net", true},
		{"net/http", "net", true},
		{"netip", "net", false},
		{"example.com/m/internal/observe/pg", "internal/observe", true},
		{"example.com/m/internal/observation", "internal/observe", false},
		{"example.com/m/api/v1alpha1", "api/v1alpha1", true},
		{"github.com/aws/aws-sdk-go-v2/service/rds", "github.com/aws/", true},
		{"github.com/jackc/pgx/v5", "github.com/", true},
		{"example.com/m/internal/config", "internal/", true},
	}
	for _, c := range cases {
		if got := importMatches("example.com/m", c.p, c.item); got != c.want {
			t.Errorf("importMatches(%q, %q) = %v, want %v", c.p, c.item, got, c.want)
		}
	}
}
