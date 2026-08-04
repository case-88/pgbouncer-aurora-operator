package guard

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const module = "github.com/case-88/pgbouncer-aurora-operator"

func pkg(name string) string { return module + "/internal/" + name }

// api 는 사용자 대면 CRD 스키마다. agent 는 그것을 볼 수 없다 — 보면 topology
// 를 해석할 수 있게 되고, 그것이 I-4 가 막는 것이다.
//
// control 은 볼 수 있다. 커서와 정책이 CR 에 있으므로 타입을 막으면 조립이
// 그것을 손으로 번역해야 하고, 그 매핑을 빠뜨리면 커서가 조용히 사라진다.
// 판단이 워크로드를 못 보게 하는 것은 import 금지가 아니라 Snapshot 에 그
// 필드를 두지 않는 것으로 한다 (docs/boundaries.md).
const api = module + "/api/v1alpha1"

// clockCalls are the ways a package can read the wall clock. control takes
// `now` as an argument precisely so that it never needs any of them: a tick
// has exactly one instant, and a table test can name it.
var clockCalls = []string{
	"time.Now", "time.Since", "time.Until",
	"time.After", "time.Tick", "time.Sleep",
	"time.NewTimer", "time.NewTicker",
}

// boundaries is docs/boundaries.md, in a form that fails the build.
//
// Adding a package here is cheap. Removing a rule is a design change and
// belongs in an ADR first.
var boundaries = map[string]Rules{
	// control decides and nothing else. It reaches for no client, no clock,
	// no randomness, and no sibling package: every input arrives as an
	// argument. Only contract is allowed, since a Decision names the payload
	// that will be published.
	//
	// encoding/json is banned for a different reason than the rest. Turning a
	// Decision into bytes is apply's job; an encoder here means the wire is
	// being built in the wrong place. It also means a decision can never pry
	// open the agent's display annotations, whatever else changes.
	"control": {
		Imports: []string{
			"k8s.io/", "sigs.k8s.io/", "github.com/aws/",
			"net", "os", "math/rand", "crypto/rand", "encoding/json",
			pkg("observe"), pkg("apply"), pkg("runtime"), pkg("agent"), pkg("guard"),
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
				t.Errorf("%s\n  see docs/boundaries.md", f)
			}
		})
	}
}

// controlExports is what control may expose as behaviour.
//
// boundaries.md: "동작은 Decide 하나, 데이터 타입은 필요한 만큼." Types are not
// checked here — Snapshot and Decision have to be exported for anything to call
// Decide at all. Behaviour is the half that has to stay at one.
//
// Adding a name here is allowed and cheap. It just has to happen in a diff
// someone reads, which is the entire point: a scenario helper that quietly went
// exported is how runtime ends up re-judging.
var controlExports = []string{"Decide"}

func TestControlExportsOneFunction(t *testing.T) {
	got, err := ExportedFuncs(filepath.Join("..", "control"))
	if err != nil {
		t.Fatalf("scan control: %v", err)
	}

	want := map[string]bool{}
	for _, n := range controlExports {
		want[n] = true
	}

	for _, n := range got {
		if !want[n] {
			t.Errorf("control exports %q; only %v may be exported\n  see docs/boundaries.md", n, controlExports)
		}
		delete(want, n)
	}
	for n := range want {
		t.Errorf("control no longer exports %q; drop it from controlExports", n)
	}
}

// TestBoundariesMatchDoc pins the Go table above to the list printed in
// boundaries.md.
//
// Without it the two drift, and drift here is not symmetric: a ban that exists
// only in Go has no written rationale, so the next person to hit it finds a
// code comment and treats it as settled design. That happened — the ban on
// importing api/v1alpha1 was never in any ADR, yet ADR 0014 cited it as a
// reason. A test is what keeps the doc the place you argue with.
func TestBoundariesMatchDoc(t *testing.T) {
	doc := filepath.Join("..", "..", "docs", "boundaries.md")
	fromDoc, err := RulesFromDoc(doc, module)
	if err != nil {
		t.Fatalf("read %s: %v", doc, err)
	}

	for _, name := range slices.Sorted(maps.Keys(boundaries)) {
		t.Run(name, func(t *testing.T) {
			docRules, ok := fromDoc[name]
			if !ok {
				t.Fatalf("boundaries.md has no line for %q", name)
			}
			diffSet(t, "import", boundaries[name].Imports, docRules.Imports)
			diffSet(t, "call", boundaries[name].Calls, docRules.Calls)
		})
	}

	for name := range fromDoc {
		if _, ok := boundaries[name]; !ok {
			t.Errorf("boundaries.md forbids things for %q but the Go table has no such package", name)
		}
	}
}

// diffSet reports both directions. Reporting only one lets a doc that quietly
// dropped an entry look like a doc that never had it.
func diffSet(t *testing.T, kind string, code, doc []string) {
	t.Helper()

	inDoc := map[string]bool{}
	for _, e := range doc {
		inDoc[e] = true
	}
	inCode := map[string]bool{}
	for _, e := range code {
		inCode[e] = true
	}

	for _, e := range slices.Sorted(maps.Keys(inCode)) {
		if !inDoc[e] {
			t.Errorf("%s %q is forbidden in Go but missing from boundaries.md", kind, e)
		}
	}
	for _, e := range slices.Sorted(maps.Keys(inDoc)) {
		if !inCode[e] {
			t.Errorf("%s %q is listed in boundaries.md but not forbidden in Go", kind, e)
		}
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
