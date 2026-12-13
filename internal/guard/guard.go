// §5.2 · internal/guard · 의존 금지 규칙
//
// .blueprint/05-building-blocks/README.md 의 ```guard 블록이 규칙이다. 이 패키지는 그 블록을 읽어
// 실제 import 와 호출을 대조한다. 표에 없는 것은 허용이다. 규칙 문장은 문서에만 있고 여기에는 없다.
package guard

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Kind 는 규칙 종류다. import 는 import 경로, call 은 패키지 함수 호출이다.
type Kind string

const (
	KindImport Kind = "import"
	KindCall   Kind = "call"
)

// Rule 은 ```guard 블록의 한 줄이다.
type Rule struct {
	// Package 는 internal/ 아래 디렉터리 이름이다(예 control, observe/pg). 그 디렉터리와 하위 디렉터리에 적용한다.
	Package string
	Kind    Kind
	// Items 는 금지 항목이다. import 는 경로 접두어(끝이 / 이면 접두어, 아니면 정확히 같거나 / 로 이어지는 하위),
	// call 은 "패키지.함수" 다.
	Items []string
}

// Violation 은 위반 하나다.
type Violation struct {
	File string
	Rule Rule
	// What 은 실제로 발견한 import 경로 또는 호출식이다.
	What string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s: %s %s 금지인데 %s", v.File, v.Rule.Package, v.Rule.Kind, v.What)
}

// ParseRules 는 마크다운 파일에서 ```guard 블록 하나를 읽는다. 블록이 없거나 둘 이상이면 error 다.
func ParseRules(markdownPath string) ([]Rule, error) {
	f, err := os.Open(markdownPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var rules []Rule
	blocks := 0
	in := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), " \t")
		switch {
		case line == "```guard":
			in = true
			blocks++
			continue
		case in && strings.HasPrefix(line, "```"):
			in = false
			continue
		case !in || line == "":
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			return nil, fmt.Errorf("%s: guard 줄은 '패키지 종류 항목…' 이어야 한다: %q", markdownPath, line)
		}
		kind := Kind(fields[1])
		if kind != KindImport && kind != KindCall {
			return nil, fmt.Errorf("%s: 알 수 없는 종류 %q", markdownPath, fields[1])
		}
		rules = append(rules, Rule{Package: fields[0], Kind: kind, Items: fields[2:]})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if blocks != 1 {
		return nil, fmt.Errorf("%s: ```guard 블록이 %d개다. 하나여야 한다", markdownPath, blocks)
	}
	return rules, nil
}

// Check 는 모듈 루트 아래 internal/<Package> 의 비테스트 .go 파일을 규칙과 대조한다.
// 디렉터리가 아직 없는 규칙은 건너뛰고 skipped 에 패키지 이름을 넣는다.
func Check(moduleRoot, modulePath string, rules []Rule) (violations []Violation, skipped []string, err error) {
	seen := map[string]bool{}
	for _, r := range rules {
		dir := filepath.Join(moduleRoot, "internal", filepath.FromSlash(r.Package))
		if st, statErr := os.Stat(dir); statErr != nil || !st.IsDir() {
			if !seen[r.Package] {
				seen[r.Package] = true
				skipped = append(skipped, r.Package)
			}
			continue
		}
		files, walkErr := goFiles(dir)
		if walkErr != nil {
			return nil, nil, walkErr
		}
		for _, file := range files {
			vs, checkErr := checkFile(moduleRoot, modulePath, file, r)
			if checkErr != nil {
				return nil, nil, checkErr
			}
			violations = append(violations, vs...)
		}
	}
	sort.Slice(violations, func(i, j int) bool {
		if violations[i].File != violations[j].File {
			return violations[i].File < violations[j].File
		}
		return violations[i].What < violations[j].What
	})
	sort.Strings(skipped)
	return violations, skipped, nil
}

// goFiles 는 dir 아래 모든 비테스트 .go 파일이다.
func goFiles(dir string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		out = append(out, p)
		return nil
	})
	return out, err
}

func checkFile(moduleRoot, modulePath, file string, r Rule) ([]Violation, error) {
	rel, err := filepath.Rel(moduleRoot, file)
	if err != nil {
		return nil, err
	}
	rel = filepath.ToSlash(rel)

	fset := token.NewFileSet()
	mode := parser.ImportsOnly
	if r.Kind == KindCall {
		mode = 0
	}
	f, err := parser.ParseFile(fset, file, nil, mode)
	if err != nil {
		return nil, err
	}

	var out []Violation
	switch r.Kind {
	case KindImport:
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			for _, item := range r.Items {
				if importMatches(modulePath, p, item) {
					out = append(out, Violation{File: rel, Rule: r, What: p})
					break
				}
			}
		}
	case KindCall:
		// 금지 항목의 패키지(예 time)가 이 파일에서 어떤 이름으로 import 됐는지 먼저 찾는다.
		alias := map[string]string{} // 파일 안 식별자 → import 경로
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			name := path.Base(p)
			if imp.Name != nil {
				name = imp.Name.Name
			}
			alias[name] = p
		}
		// 호출식만 보면 `f := time.Now` 로 우회할 수 있다. 참조(SelectorExpr) 자체를 잡는다.
		ast.Inspect(f, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			id, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			pkg, ok := alias[id.Name]
			if !ok {
				return true
			}
			want := pkg + "." + sel.Sel.Name
			for _, item := range r.Items {
				if item == want {
					pos := fset.Position(sel.Pos())
					out = append(out, Violation{File: fmt.Sprintf("%s:%d", rel, pos.Line), Rule: r, What: id.Name + "." + sel.Sel.Name})
					break
				}
			}
			return true
		})
	}
	return out, nil
}

// importMatches 는 import 경로 p 가 금지 항목 item 에 걸리는지 본다.
// item 이 internal/ 또는 api/ 로 시작하면 이 모듈의 경로로 본다. 끝이 / 이면 접두어 일치,
// 아니면 정확히 같거나 item + "/" 로 시작하는 하위 패키지다.
func importMatches(modulePath, p, item string) bool {
	if strings.HasPrefix(item, "internal/") || strings.HasPrefix(item, "api/") {
		item = modulePath + "/" + item
	}
	if strings.HasSuffix(item, "/") {
		return strings.HasPrefix(p, item)
	}
	return p == item || strings.HasPrefix(p, item+"/")
}
