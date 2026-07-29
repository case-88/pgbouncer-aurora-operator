package guard

import (
	"path/filepath"
	"strings"
	"testing"
)

const module = "github.com/case-88/pgbouncer-aurora-operator"

func pkg(name string) string { return module + "/internal/" + name }

// api 는 사용자 대면 CRD 스키마다. 버전이 붙으므로 control 이 여기 묶이면
// API 전환이 곧 판단 변경이 된다. 바깥 이름과 안쪽 이름을 잇는 번역은
// 조립(observe)과 apply 두 곳에만 둔다.
const api = module + "/api/v1alpha1"

// clockCalls are the ways a package can read the wall clock. control takes
// `now` as an argument precisely so that it never needs any of them: a tick
// has exactly one instant, and a table test can name it.
var clockCalls = []string{
	"time.Now", "time.Since", "time.Until",
	"time.After", "time.Tick", "time.Sleep",
	"time.NewTimer", "time.NewTicker",
}

// boundaries is docs/spec/boundaries.md, in a form that fails the build.
//
// Adding a package here is cheap. Removing a rule is a design change and
// belongs in an ADR first.
var boundaries = map[string]Rules{
	// control decides and nothing else. It reaches for no client, no clock,
	// no randomness, and no sibling package: every input arrives as an
	// argument. Only contract is allowed, since a Decision names the payload
	// that will be published.
	"control": {
		Imports: []string{
			"k8s.io/", "sigs.k8s.io/", "github.com/aws/",
			"net", "os", "math/rand", "crypto/rand",
			pkg("observe"), pkg("apply"), pkg("runtime"), pkg("agent"), pkg("guard"),
			api,
		},
		Calls: clockCalls,
	},

	// observe reports facts. Writing anything is someone else's job.
	"observe": {
		Imports: []string{pkg("apply"), pkg("runtime"), pkg("agent")},
	},

	// apply executes a Decision. Reaching back into observation would mean
	// re-deriving the decision it was handed.
	"apply": {
		Imports: []string{pkg("observe")},
	},

	// agent sees the contract and nothing else. That is what stops it from
	// having an opinion about topology.
	"agent": {
		Imports: []string{pkg("control"), pkg("observe"), pkg("apply"), pkg("runtime"), api},
	},
}

// TestGuardCatchesViolations is the red half. Without it, a Scan that quietly
// stopped inspecting anything would leave every boundary below reporting
// success while enforcing nothing — which is exactly the failure mode this
// package exists to prevent.
func TestGuardCatchesViolations(t *testing.T) {
	findings, err := Scan(filepath.Join("testdata", "violations"), boundaries["control"])
	if err != nil {
		t.Fatalf("scan fixture: %v", err)
	}

	want := []string{"os", "time.Now"}
	for _, w := range want {
		if !hasFinding(findings, w) {
			t.Errorf("guard missed %q in the fixture; findings=%v", w, findings)
		}
	}
}

// TestBoundariesHold is the green half: the rules above, against real code.
func TestBoundariesHold(t *testing.T) {
	for name, rules := range boundaries {
		t.Run(name, func(t *testing.T) {
			findings, err := Scan(filepath.Join("..", name), rules)
			if err != nil {
				t.Fatalf("scan %s: %v", name, err)
			}
			for _, f := range findings {
				t.Errorf("%s\n  see docs/spec/boundaries.md", f)
			}
		})
	}
}

func hasFinding(findings []Finding, what string) bool {
	for _, f := range findings {
		if strings.Contains(f.What, what) {
			return true
		}
	}
	return false
}
