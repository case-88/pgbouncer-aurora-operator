package guard

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// 문서의 Go 블록은 설계의 정본이다 (.docs/overview.md). 코드가 아직 없으므로
// 컴파일러가 봐 주지 않고, 그동안 두 가지가 사람 눈에만 맡겨져 있었다.
//
//	같은 타입이 한 문서 안에서 두 번, 서로 다르게 정의되는 것
//	정의된 적 없는 타입을 필드나 시그니처가 참조하는 것
//
// 둘 다 실제로 일어났다. 여기서 잡는다 (E2).

var (
	reGoFence = regexp.MustCompile("(?s)```go\\n(.*?)```")
	// `type worker[R any]` · `func newWorker[R any](` 의 대괄호 안.
	reTypeParams = regexp.MustCompile(`(?:type|func)\s+\w+\[([^\]]+)\]`)
	reTypeDecl   = regexp.MustCompile(`(?m)^type\s+([A-Z][A-Za-z0-9_]*)\b`)
	reConstTyp   = regexp.MustCompile(`(?m)^\s+[A-Za-z0-9_]+\s+([A-Z][A-Za-z0-9_]*)\s*=`)
	reField      = regexp.MustCompile(`(?m)^\s+[A-Za-z_][A-Za-z0-9_]*\s+([\[\]\*A-Za-z0-9_.\s]+?)(?://.*)?$`)
	reSigTypes   = regexp.MustCompile(`[\(\[,]\s*[a-z][A-Za-z0-9_]*\s+([\[\]\*A-Za-z0-9_.]+)`)
	reIdent      = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_.]*`)
)

// docGoBuiltin 은 문서 밖에서 오는 이름들이다. 여기 없는 대문자 미한정 이름은
// 문서가 스스로 정의했어야 한다.
var docGoBuiltin = map[string]bool{
	"string": true, "bool": true, "int": true, "int32": true, "int64": true,
	"uint64": true, "float64": true, "byte": true, "error": true, "any": true,
	"map": true, "chan": true, "func": true, "struct": true, "interface": true,
	"time": true, "sync": true, "atomic": true, "context": true, "sql": true,
	"metav1": true, "corev1": true, "appsv1": true, "v1alpha1": true,
	"contract": true, "control": true, "observe": true, "apply": true,
	"config": true, "logging": true, "metrics": true, "logr": true, "prometheus": true,
	"pgx": true, "client": true, // client 는 controller-runtime 의 client 패키지다
	"rate": true, // golang.org/x/time/rate — 이미 indirect 로 들어와 있다
}

// docGoPending 은 아직 설계되지 않은 타입이다. 참조는 있는데 정의가 없는 것이
// 실수인지 순서인지를 가르는 자리이고, **이 목록이 곧 빚 목록이다.**
// 그 타입을 설계하면 여기서 지운다.
var docGoPending = map[string]string{}

// ref 는 Go 블록 안에서 쓰인 타입 이름 하나다.
type ref struct {
	name string
	file string
	line int
}

type docGoDecl struct {
	file string
	line int
	pkg  string // 이 문서가 대응하는 패키지. 없으면 빈 문자열
}

// checkDocGo 는 docs 전체의 Go 블록을 모아 위 둘을 본다.
func checkDocGo(files map[string][]string) []DocFinding {
	declared := map[string][]docGoDecl{}
	var refs []ref

	// 제네릭 타입 매개변수는 타입이 아니다. `type worker[R any]` 의 R 은
	// 그 선언 안에서만 산다 — 문서 어디에도 정의가 없는 것이 정상이다.
	typeParams := map[string]bool{}
	for _, lines := range files {
		for _, m := range reTypeParams.FindAllStringSubmatch(strings.Join(lines, "\n"), -1) {
			for _, id := range identsOf(m[1]) {
				typeParams[id] = true
			}
		}
	}

	pkgOf := map[string]string{}
	for rel, lines := range files {
		pkgOf[rel] = docPackage(lines)
	}

	for rel, lines := range files {
		text := strings.Join(lines, "\n")
		for _, block := range reGoFence.FindAllStringSubmatchIndex(text, -1) {
			body := text[block[2]:block[3]]
			base := strings.Count(text[:block[2]], "\n") + 1

			for _, m := range reTypeDecl.FindAllStringSubmatchIndex(body, -1) {
				name := body[m[2]:m[3]]
				declared[name] = append(declared[name], docGoDecl{rel, base + strings.Count(body[:m[0]], "\n"), pkgOf[rel]})
			}
			// 상수 블록의 타입도 선언으로 치지는 않되 참조로 본다.
			for _, m := range reConstTyp.FindAllStringSubmatch(body, -1) {
				refs = append(refs, ref{m[1], rel, base})
			}
			for _, m := range reField.FindAllStringSubmatchIndex(body, -1) {
				for _, id := range identsOf(body[m[2]:m[3]]) {
					refs = append(refs, ref{id, rel, base + strings.Count(body[:m[0]], "\n")})
				}
			}
			for _, m := range reSigTypes.FindAllStringSubmatchIndex(body, -1) {
				for _, id := range identsOf(body[m[2]:m[3]]) {
					refs = append(refs, ref{id, rel, base + strings.Count(body[:m[0]], "\n")})
				}
			}
		}
	}

	var out []DocFinding

	var dupNames []string
	for name, ds := range declared {
		if len(ds) > 1 {
			dupNames = append(dupNames, name)
		}
	}
	sort.Strings(dupNames)
	for _, name := range dupNames {
		ds := declared[name]
		var where []string
		for _, d := range ds {
			where = append(where, d.file+":"+strconv.Itoa(d.line))
		}
		out = append(out, DocFinding{
			File: ds[0].file, Line: ds[0].line,
			What: "타입 " + name + " 이 여러 번 정의됨 — " + strings.Join(where, " · "),
		})
	}

	seen := map[string]bool{}
	var missing []ref
	for _, r := range refs {
		if typeParams[r.name] {
			continue
		}
		if docGoBuiltin[r.name] || declared[r.name] != nil || docGoPending[r.name] != "" {
			continue
		}
		if strings.Contains(r.name, ".") { // 한정된 이름은 밖에서 온다
			if docGoBuiltin[strings.SplitN(r.name, ".", 2)[0]] {
				continue
			}
		}
		if seen[r.name] {
			continue
		}
		seen[r.name] = true
		missing = append(missing, r)
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i].name < missing[j].name })
	for _, r := range missing {
		out = append(out, DocFinding{
			File: r.file, Line: r.line,
			What: "타입 " + r.name + " 을 참조하는데 어느 문서도 정의하지 않는다",
		})
	}
	return append(out, checkDocGoPackages(refs, declared, pkgOf)...)
}

// 이름이 어디 있는지는 봤으니 이제 **어느 패키지에** 있는지 본다.
//
// 문서의 Go 블록은 한 패키지 것처럼 읽히지만 실제로는 여러 패키지가 섞여 있다.
// `observe` 문서에서 control 소유 타입을 `control.` 없이 쓰면 사람 눈에는
// 자연스러운데 **컴파일은 안 된다.** 지금까지 그것이 통과했다.
//
// 각 문서가 어느 패키지인지는 머리말 `대응:` 줄이 이미 말한다.
func checkDocGoPackages(refs []ref, declared map[string][]docGoDecl, pkgOf map[string]string) []DocFinding {
	var out []DocFinding
	seen := map[string]bool{}
	for _, r := range refs {
		here := pkgOf[r.file]
		if here == "" || strings.Contains(r.name, ".") {
			continue // 패키지를 모르는 문서이거나 이미 한정된 이름이다
		}
		ds := declared[r.name]
		if len(ds) == 0 {
			continue // 미정의는 위에서 이미 보고했다
		}
		owner := ds[0].pkg
		if owner == "" || owner == here {
			continue
		}
		key := r.file + " " + r.name
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, DocFinding{
			File: r.file, Line: r.line,
			What: "타입 " + r.name + " 은 " + owner + " 의 것인데 한정 없이 쓴다 — " + owner + "." + r.name,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].File != out[j].File {
			return out[i].File < out[j].File
		}
		return out[i].Line < out[j].Line
	})
	return out
}

// docPackage 는 머리말 `대응:` 줄에서 첫 internal/<이름> 을 집는다.
func docPackage(lines []string) string {
	for _, l := range lines {
		if !strings.HasPrefix(l, "대응:") {
			continue
		}
		if m := rePkgPath.FindStringSubmatch(l); m != nil {
			return m[1]
		}
		return ""
	}
	return ""
}

var rePkgPath = regexp.MustCompile(`internal/(\w+)`)

func identsOf(s string) []string {
	var out []string
	for _, id := range reIdent.FindAllString(s, -1) {
		if id == "" {
			continue
		}
		c := id[0]
		if c >= 'A' && c <= 'Z' || strings.Contains(id, ".") {
			out = append(out, id)
		}
	}
	return out
}

// 백틱 안의 문서 이름과 배치 번호도 실재해야 한다.
//
// 링크는 대상을 검사하는데 **백틱은 빠져나간다.** 실제로 `spec/contract.md` ·
// `modules/apply.md` · `runtime/reconcile.md` 가 링크 없이 산문에만 남아
// 오래 살아 있었다. 배치 번호도 같다 — 문서들이 "그 배치가 와야 정해진다" 고
// 쓰는데 그 번호가 계획에 없으면 그 문장은 아무 말도 아니다.
var (
	reTickedDoc = regexp.MustCompile("`([a-z0-9/-]+\\.md)`")
	reBatchRef  = regexp.MustCompile(`\b([BD]-\d+[a-z]?)\b`)
	reBatchDef  = regexp.MustCompile(`\|[^|]*?\b([BD]-\d+[a-z]?)\b[^|]*\|`)
)

func checkTickedNames(docsDir string, files map[string][]string) []DocFinding {
	var out []DocFinding

	batches := map[string]bool{}
	for _, line := range files["build/plan.md"] {
		for _, m := range reBatchDef.FindAllStringSubmatch(line, -1) {
			batches[m[1]] = true
		}
	}

	for rel, lines := range files {
		for i, line := range lines {
			// 아직 없는 것을 가리키는 줄은 그 사실을 밝히고 있어야 한다.
			if strings.Contains(line, "예정") || strings.Contains(line, "만들지 않") {
				continue
			}
			for _, m := range reTickedDoc.FindAllStringSubmatch(line, -1) {
				name := m[1]
				if _, err := os.Stat(filepath.Join(docsDir, name)); err == nil {
					continue
				}
				if _, err := os.Stat(filepath.Join(docsDir, filepath.Dir(rel), name)); err == nil {
					continue
				}
				out = append(out, DocFinding{rel, i + 1,
					"백틱 안의 " + name + " 이 실재하지 않는다"})
			}
			if len(batches) == 0 {
				continue
			}
			for _, m := range reBatchRef.FindAllStringSubmatch(line, -1) {
				if !batches[m[1]] && !hasPrefixed(batches, m[1]) {
					out = append(out, DocFinding{rel, i + 1,
						"배치 " + m[1] + " 이 build/plan.md 에 없다"})
				}
			}
		}
	}
	return out
}

// hasPrefixed 는 B-06 처럼 묶음을 가리키는 참조를 받아 준다 — B-06a 가 있으면 통과.
func hasPrefixed(defined map[string]bool, ref string) bool {
	for k := range defined {
		if strings.HasPrefix(k, ref) {
			return true
		}
	}
	return false
}

// 문서의 Go 블록은 설계의 정본인데, **비어 있어도 문법은 맞다.** 빈 struct 본문과
// `{ /* ... */ }` 리터럴과 반환 타입 없는 func 은 전부 파싱을 통과하고, 이름이
// 문서에 있으므로 "그 타입이 있나" 를 세는 검사도 통과한다.
//
// 그래서 실제로 `type RDSCollect struct{}` 와 허용 전이 쌍 placeholder 가
// "설계 완료" 라고 보고된 채로 남아 있었다. 자리만 잡은 것은 설계가 아니다.
//
// 미확정인 것 자체는 잘못이 아니다. 문서의 "미확정" 절에 적으면 된다 — 잘못은
// 그것이 완성된 선언처럼 보이는 것이다.
func checkDocGoStubs(files map[string][]string) []DocFinding {
	var out []DocFinding
	for rel, lines := range files {
		text := strings.Join(lines, "\n")
		for _, block := range reGoFence.FindAllStringSubmatchIndex(text, -1) {
			body := text[block[2]:block[3]]
			base := strings.Count(text[:block[2]], "\n") + 1
			for i, line := range strings.Split(body, "\n") {
				var kind string
				switch {
				case reEmptyStruct.MatchString(line):
					kind = "empty type"
				case reStubLiteral.MatchString(line):
					kind = "placeholder literal"
				case reElidedResult.MatchString(line):
					kind = "func without result"
				default:
					continue
				}
				out = append(out, DocFinding{rel, base + i,
					fmt.Sprintf("%s: %s", kind, strings.TrimSpace(line))})
			}
		}
	}
	return out
}

var (
	// `chan struct{}` 는 신호이지 설계 구멍이 아니다. 선언된 타입만 본다.
	reEmptyStruct = regexp.MustCompile(`^\s*type\s+\w+\s+struct\s*{\s*}\s*$`)
	// 본문이 주석 하나뿐인 복합 리터럴.
	reStubLiteral = regexp.MustCompile(`=\s*[\w\[\]{}*.]*\s*{\s*/\*.*\*/\s*}`)
	// 인자 목록을 닫은 뒤가 `...` 이면 무엇을 돌려주는지 정해지지 않은 것이다.
	reElidedResult = regexp.MustCompile(`^\s*func\s+\w+\(.*\)\s*\.\.\.\s*$`)
)
