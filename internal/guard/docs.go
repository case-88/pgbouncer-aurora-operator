package guard

// 이 파일은 .docs/overview.md 의 문서 체계 규칙을 검사로 바꾼다.
//
// 그 규칙들은 원래 산문이었고, 지키는 장치가 사람의 기억뿐이었다. 문서가
// 20개를 넘자 실제로 무너졌다 — 존재하지 않는 CRD 필드가 표에 남고, 편집이
// 제목 위에 블록을 삽입하고, 폐기된 서술이 다른 파일에 살아남았다. 전부
// 정규식 하나로 잡히는 것들이다.
//
// 강제 사다리는 자기 자신에게도 적용된다.

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// DocFinding 은 문서 규칙 위반 하나다.
type DocFinding struct {
	File string
	Line int // 0 이면 파일 전체
	What string
}

func (f DocFinding) String() string {
	if f.Line == 0 {
		return fmt.Sprintf("%s: %s", f.File, f.What)
	}
	return fmt.Sprintf("%s:%d: %s", f.File, f.Line, f.What)
}

var (
	// 장르: 설계 · 수명: 리팩터링 시
	//
	// 분량 상한은 없다. 장르가 섞였는지는 사람이 본다 — 자동으로 잡을 좋은
	// 대리 지표가 없고, 크기로 강제하면 함수 스펙까지 내려가는 문서를
	// 쪼개도록 압박한다. .docs/overview.md가 이것을 E4 로 명시한다.
	headerRe = regexp.MustCompile(`장르:\s*\S+.*수명:`)
	linkRe   = regexp.MustCompile(`\]\(([^)]+)\)`)
	// 텍스트가 파일명 모양인 링크. 그 이름은 대상과 같아야 한다.
	namedLinkRe   = regexp.MustCompile(`\[([^\]]*[a-z0-9-]+\.md)\]\(([^)]+)\)`)
	codeDocPathRe = regexp.MustCompile(`(?:\.docs|docs)/[A-Za-z0-9_./-]+\.md`)
	headingRe     = regexp.MustCompile(`^#{1,6}\s+(.*)$`)
	slugDropRe    = regexp.MustCompile("[^\\p{L}\\p{N}\\s_-]")
	// 문서가 언급하는 CR 경로. 앞에 무언가.가 붙은 것은 다른 객체의 경로이므로
	// 제외한다 — Deployment.spec.template 을 우리 CR 로 오인하지 않기 위해서다.
	// CR 경로는 소문자로 시작한다. `spec.Targets` 처럼 대문자면 Go 필드다.
	// 파일 이름(spec.go)도 CR 경로가 아니다 — 확장자로 끝나면 잡지 않는다.
	specPathRe = regexp.MustCompile(`(?:^|[^\w.])(spec\.[a-z][a-zA-Z0-9.]*)`)
	// spec. 접두어 없이 쓴 경로. 문서는 `topologyPolicy.switchTimeout` 처럼
	// 갈래 이름부터 적는 일이 잦고, 그것이 검사 사각지대였다 — 없는 필드가
	// 그렇게 살아남은 적이 있다. 갈래 이름은 types.go 에서 뽑는다.
	groupPathRe = regexp.MustCompile(`(?:^|[^\w.])([a-z][a-zA-Z0-9]*\.[a-z][a-zA-Z0-9.]*)`)
	goFileRe    = regexp.MustCompile(`\.go$`)
	// 파일 이름과 도메인은 CR 경로가 아니다. 문서 안에 md·ini·yaml 과
	// apiVersion 의 그룹 도메인이 점 표기로 흔하다.
	fileNameRe = regexp.MustCompile(`\.(go|md|ini|ya?ml|json|sh|txt|conf|io|com|net|org|dev)$`)
)

// 헤더와 미확정 절을 요구하지 않는 문서. 각각 이유가 있다.
var docExempt = map[string]string{
	"README.md":           "체계 자신을 설명한다",
	"decisions/README.md": "색인이다",
	"build/plan.md":       "작업 문서이고 끝나면 삭제한다",
	"build/gates.md":      "작업 문서다",
}

// CheckDocs 는 .docs/ 전체를 훑어 위반을 모은다. root 는 저장소 루트다.
func CheckDocs(root string) ([]DocFinding, error) {
	return checkDocs(filepath.Join(root, ".docs"), filepath.Join(root, "api", "v1alpha1", "types.go"))
}

func checkDocs(docsDir, typesFile string) ([]DocFinding, error) {
	var files []string
	err := filepath.Walk(docsDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() && path == filepath.Join(docsDir, "archive") {
			return filepath.SkipDir
		}
		if !info.IsDir() && strings.HasSuffix(path, ".md") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	specPaths, mapPaths, err := crPaths(typesFile)
	if err != nil {
		return nil, err
	}

	anchors, err := docAnchors(files)
	if err != nil {
		return nil, err
	}

	out := checkDocMap(docsDir, files)
	if _, err := os.Stat(filepath.Join(docsDir, "decisions", "README.md")); err == nil {
		out = append(out, checkADRIndex(docsDir, files)...)
	}

	byRel := map[string][]string{}
	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		byRel[rel] = strings.Split(string(raw), "\n")
	}
	out = append(out, checkDocGo(byRel)...)
	out = append(out, checkDocGoStubs(byRel)...)
	out = append(out, checkTickedNames(docsDir, byRel)...)

	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		text := string(raw)
		lines := strings.Split(text, "\n")
		isADR := strings.HasPrefix(rel, "decisions/") && rel != "decisions/README.md"

		out = append(out, checkShape(rel, lines, isADR)...)
		out = append(out, checkLinks(docsDir, rel, lines, anchors)...)
		out = append(out, checkLinkNames(rel, lines)...)
		out = append(out, checkCRPaths(rel, lines, specPaths, mapPaths)...)
		out = append(out, checkFences(rel, lines)...)
	}
	return out, nil
}

// checkFrozenDocs는 동결한 archive가 현재 API·Go 선언과 같다고 요구하지 않는다.
// 파일 지도, ADR 색인, 문서 모양과 내부 링크만 검사한다.
func checkFrozenDocs(docsDir string) ([]DocFinding, error) {
	var files []string
	err := filepath.Walk(docsDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && strings.HasSuffix(path, ".md") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	anchors, err := docAnchors(files)
	if err != nil {
		return nil, err
	}
	out := checkDocMap(docsDir, files)
	out = append(out, checkADRIndex(docsDir, files)...)
	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		lines := strings.Split(string(raw), "\n")
		isADR := strings.HasPrefix(rel, "decisions/") && rel != "decisions/README.md"
		out = append(out, checkShape(rel, lines, isADR)...)
		out = append(out, checkLinks(docsDir, rel, lines, anchors)...)
		out = append(out, checkLinkNames(rel, lines)...)
		out = append(out, checkFences(rel, lines)...)
	}
	return out, nil
}

// checkActiveDocs는 .docs의 모양, 지도, 링크를 검사한다.
// 공개 type과 Go snippet 정합성은 별도 corpus 검증이 담당한다.
func checkActiveDocs(root string) ([]DocFinding, error) {
	var files []string
	docsDir := filepath.Join(root, ".docs")
	err := filepath.Walk(docsDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() && path == filepath.Join(docsDir, "archive") {
			return filepath.SkipDir
		}
		if !info.IsDir() && strings.HasSuffix(path, ".md") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	anchors, err := docAnchors(files)
	if err != nil {
		return nil, err
	}
	var out = checkDocMap(docsDir, files)
	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		lines := strings.Split(string(raw), "\n")
		out = append(out, checkShape(rel, lines, false)...)
		out = append(out, checkLinks(docsDir, rel, lines, anchors)...)
		out = append(out, checkLinkNames(rel, lines)...)
		out = append(out, checkFences(rel, lines)...)
	}
	return out, nil
}

func checkFences(rel string, lines []string) []DocFinding {
	open := 0
	for index, line := range lines {
		if !strings.HasPrefix(strings.TrimSpace(line), "```") {
			continue
		}
		if open == 0 {
			open = index + 1
		} else {
			open = 0
		}
	}
	if open != 0 {
		return []DocFinding{{rel, open, "닫히지 않은 Markdown code fence"}}
	}
	return nil
}

func checkCodeDocLinks(root string) ([]DocFinding, error) {
	var out []DocFinding
	for _, directory := range []string{"api", "internal"} {
		base := filepath.Join(root, directory)
		err := filepath.Walk(base, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() || !strings.HasSuffix(path, ".go") {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			for index, line := range strings.Split(string(raw), "\n") {
				for _, target := range codeDocPathRe.FindAllString(line, -1) {
					if _, err := os.Stat(filepath.Join(root, target)); err != nil {
						out = append(out, DocFinding{rel, index + 1, "존재하지 않는 문서 참조 " + target})
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// checkDocMap 은 지도 문서가 실제 파일 집합과 같은지 본다.
// 문서를 새로 만들고 지도에 안 넣으면 아무도 읽지 않는다.
func checkDocMap(docsDir string, files []string) []DocFinding {
	mapName := "README.md"
	if _, err := os.Stat(filepath.Join(docsDir, mapName)); err != nil {
		mapName = "overview.md"
	}

	raw, err := os.ReadFile(filepath.Join(docsDir, mapName))
	if err != nil {
		return []DocFinding{{mapName, 0, "읽을 수 없다: " + err.Error()}}
	}
	listed := map[string]bool{}
	for _, m := range linkRe.FindAllStringSubmatch(string(raw), -1) {
		t := m[1]
		if strings.Contains(t, "://") || !strings.HasSuffix(strings.SplitN(t, "#", 2)[0], ".md") {
			continue
		}
		listed[filepath.Clean(strings.SplitN(t, "#", 2)[0])] = true
	}

	var out []DocFinding
	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		// 지도 문서 자신과 개별 ADR 은 지도에 낱개로 오르지 않는다.
		if rel == mapName || (strings.HasPrefix(rel, "decisions/") && rel != "decisions/README.md") {
			continue
		}
		if !listed[rel] {
			out = append(out, DocFinding{mapName, 0,
				"문서 지도에 " + rel + " 이 없다 — 지도에 없으면 아무도 읽지 않는다"})
		}
	}
	return out
}

// checkADRIndex 는 decisions/README.md 의 표가 실제 ADR 파일 집합과 같은지 본다.
//
// 위 checkDocMap 은 개별 ADR 을 일부러 건너뛴다 — 문서 지도에 ADR 열여섯 개를
// 낱개로 올릴 이유가 없기 때문이다. 그 예외가 구멍이 됐다. ADR 0014·0015 가
// 인덱스에 없는 채로 며칠 있었고 어떤 검사도 알려 주지 않았다.
//
// 인덱스에 없는 ADR 은 결정이 내려진 적 없는 것과 같다. 아무도 그것을 찾지
// 못하고, 그래서 다시 결정된다.
func checkADRIndex(docsDir string, files []string) []DocFinding {
	index := filepath.Join("decisions", "README.md")
	raw, err := os.ReadFile(filepath.Join(docsDir, index))
	if err != nil {
		return []DocFinding{{index, 0, "읽을 수 없다: " + err.Error()}}
	}

	listed := map[string]bool{}
	for _, m := range linkRe.FindAllStringSubmatch(string(raw), -1) {
		t := strings.SplitN(m[1], "#", 2)[0]
		// 같은 디렉터리의 파일만 ADR 후보다. `../`처럼 바깥 링크는
		// 인덱스 표가 아니라 본문 설명이다.
		if strings.ContainsAny(t, "/:") || !strings.HasSuffix(t, ".md") {
			continue
		}
		listed[t] = true
	}

	onDisk := map[string]bool{}
	var out []DocFinding
	for _, path := range files {
		rel, _ := filepath.Rel(docsDir, path)
		name := filepath.Base(rel)
		if filepath.Dir(rel) != "decisions" || name == "README.md" || name == "0000-template.md" {
			continue
		}
		onDisk[name] = true
		if !listed[name] {
			out = append(out, DocFinding{index, 0,
				"ADR 인덱스에 " + name + " 이 없다 — 찾지 못하는 결정은 다시 결정된다"})
		}
	}

	for name := range listed {
		if !onDisk[name] && name != "0000-template.md" {
			out = append(out, DocFinding{index, 0,
				"ADR 인덱스가 " + name + " 을 가리키는데 그런 파일이 없다"})
		}
	}
	return out
}

// checkShape 는 첫 줄·머리말·ADR 모양을 본다.
func checkShape(rel string, lines []string, isADR bool) []DocFinding {
	var out []DocFinding
	n := len(lines)
	if n > 0 && lines[n-1] == "" {
		n-- // 파일 끝 개행
	}

	// 제목이 첫 줄이어야 한다. 잘못된 편집이 앞에 블록을 삽입하는 것을 잡는다.
	if len(lines) == 0 || !strings.HasPrefix(lines[0], "# ") {
		out = append(out, DocFinding{rel, 1, "첫 줄이 `# 제목`이 아니다"})
	}

	if isADR {
		if n > 100 {
			out = append(out, DocFinding{rel, 0, fmt.Sprintf("ADR 분량 %d줄 > 100", n)})
		}
		for _, want := range []string{"## 맥락", "## 결정", "## 대안과 기각 이유", "## 결과"} {
			if !hasLine(lines, want) {
				out = append(out, DocFinding{rel, 0, "ADR 에 " + want + " 절이 없다"})
			}
		}
		return out
	}

	if _, ok := docExempt[rel]; ok {
		return out
	}

	if !headerRe.MatchString(strings.Join(lines[:min(12, len(lines))], "\n")) {
		out = append(out, DocFinding{rel, 0, "머리말에 `장르: … 수명: …` 이 없다"})
	}
	return out
}

// headingSlug 는 GitHub 이 헤딩에 붙이는 앵커 이름을 만든다.
func headingSlug(text string) string {
	t := strings.ToLower(strings.TrimSpace(text))
	t = strings.ReplaceAll(t, "`", "")
	t = strings.ReplaceAll(t, "*", "")
	t = slugDropRe.ReplaceAllString(t, "")
	t = strings.Join(strings.Fields(t), "-")
	return strings.Trim(t, "-")
}

// docAnchors 는 파일마다 실제 존재하는 앵커 집합을 만든다.
func docAnchors(files []string) (map[string]map[string]bool, error) {
	out := map[string]map[string]bool{}
	for _, path := range files {
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		set := map[string]bool{}
		inFence := false
		for _, line := range strings.Split(string(raw), "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "```") {
				inFence = !inFence
				continue
			}
			if inFence {
				continue
			}
			if m := headingRe.FindStringSubmatch(line); m != nil {
				set[headingSlug(m[1])] = true
			}
		}
		out[filepath.Clean(path)] = set
	}
	return out, nil
}

// checkLinkNames 는 링크 텍스트가 파일명 모양일 때 그 이름이 대상과 같은지 본다.
//
// 대상만 검사하면 문서를 옮겼을 때 **텍스트가 옛 경로로 남는다.** 링크는 멀쩡히
// 동작하므로 아무도 모르고, 읽는 사람만 없는 경로를 본다. 실제로 문서를 평평하게
// 편 뒤 마흔 곳 넘게 그렇게 남아 있었다.
func checkLinkNames(rel string, lines []string) []DocFinding {
	var out []DocFinding
	inFence := false
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		for _, m := range namedLinkRe.FindAllStringSubmatch(line, -1) {
			text, target := m[1], m[2]
			if strings.Contains(target, "://") {
				continue
			}
			path := strings.SplitN(target, "#", 2)[0]
			// 경로 그대로도, basename 도 받는다 — build/gates.md 처럼
			// 디렉터리를 보여 주는 편이 나은 자리가 있다.
			if text != path && text != filepath.Base(path) {
				out = append(out, DocFinding{rel, i + 1,
					"링크 이름 " + text + " 이 대상 " + path + " 과 다르다"})
			}
		}
	}
	return out
}

// checkLinks 는 상대 링크가 실제 파일과 앵커를 가리키는지 본다. 앵커가 빠지면
// 링크는 조용히 문서 맨 위로 떨어진다 — 끊어진 것보다 찾기 어렵다.
func checkLinks(docsDir, rel string, lines []string, anchors map[string]map[string]bool) []DocFinding {
	var out []DocFinding
	dir := filepath.Dir(filepath.Join(docsDir, rel))
	inFence := false
	for i, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		for _, m := range linkRe.FindAllStringSubmatch(line, -1) {
			raw := m[1]
			if strings.Contains(raw, "://") {
				continue
			}
			target, anchor, _ := strings.Cut(raw, "#")
			var full string
			switch {
			case target == "":
				full = filepath.Join(docsDir, rel) // 같은 문서 안
			default:
				full = filepath.Join(dir, target)
				if _, err := os.Stat(full); err != nil {
					out = append(out, DocFinding{rel, i + 1, "끊어진 링크 " + raw})
					continue
				}
			}
			if anchor == "" {
				continue
			}
			set, known := anchors[filepath.Clean(full)]
			if !known {
				continue // md 가 아닌 대상
			}
			if !set[anchor] {
				out = append(out, DocFinding{rel, i + 1, "없는 앵커 " + raw})
			}
		}
	}
	return out
}

// checkCRPaths 는 문서가 언급하는 spec.x.y 경로가 실제 CRD 필드인지 본다.
// 유령 필드가 표에 남는 사고가 실제로 있었다.
func checkCRPaths(rel string, lines []string, valid, maps map[string]bool) []DocFinding {
	// spec 바로 아래의 갈래 이름들. 문서가 이것으로 시작하면 CR 경로로 본다.
	groups := map[string]bool{}
	for path := range valid {
		rest, ok := strings.CutPrefix(path, "spec.")
		if !ok {
			continue
		}
		if name, _, found := strings.Cut(rest, "."); found {
			groups[name] = true
		}
	}

	var out []DocFinding
	for i, line := range lines {
		for _, m := range specPathRe.FindAllStringSubmatch(line, -1) {
			path := strings.TrimRight(m[1], ".")
			if valid[path] || underMap(path, maps) || goFileRe.MatchString(path) {
				continue
			}
			out = append(out, DocFinding{rel, i + 1, "CRD 에 없는 경로 " + path})
		}
		seen := map[string]bool{}
		for _, m := range groupPathRe.FindAllStringSubmatch(line, -1) {
			bare := strings.TrimRight(m[1], ".")
			group, _, _ := strings.Cut(bare, ".")
			if !groups[group] || fileNameRe.MatchString(bare) || seen[bare] {
				continue
			}
			seen[bare] = true
			path := "spec." + bare
			if valid[path] || underMap(path, maps) {
				continue
			}
			out = append(out, DocFinding{rel, i + 1, "CRD 에 없는 경로 " + bare})
		}
	}
	return out
}

// underMap 은 map 필드 아래의 자유형 키만 허용한다. 예를 들어
// spec.pgbouncer.config.pgbouncer 아래의 키는 사용자가 정하므로 검사할 수
// 없다. 구조체 아래로는 허용하지 않는다 — 그러면 옮겨간 필드를 놓친다.
func underMap(path string, maps map[string]bool) bool {
	for p := path; strings.Contains(p, "."); {
		p = p[:strings.LastIndex(p, ".")]
		if maps[p] {
			return true
		}
	}
	return false
}

// crPaths 는 types.go 를 파싱해 spec 아래의 모든 점 표기 경로를 만든다.
func crPaths(typesFile string) (paths, maps map[string]bool, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, typesFile, nil, 0)
	if err != nil {
		return nil, nil, err
	}

	structs := map[string]*ast.StructType{}
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.TYPE {
			continue
		}
		for _, spec := range gd.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			if st, ok := ts.Type.(*ast.StructType); ok {
				structs[ts.Name.Name] = st
			}
		}
	}

	out := map[string]bool{"spec": true}
	mapAt := map[string]bool{}
	var walk func(prefix, typeName string, depth int)
	walk = func(prefix, typeName string, depth int) {
		st, ok := structs[typeName]
		if !ok || depth > 6 {
			return
		}
		for _, f := range st.Fields.List {
			name := jsonName(f.Tag)
			inner := baseTypeName(f.Type)
			if name == "" {
				// 인라인 임베딩: 필드를 부모 경로에 그대로 붙인다.
				if len(f.Names) == 0 || strings.Contains(tagValue(f.Tag), ",inline") {
					walk(prefix, inner, depth+1)
				}
				continue
			}
			path := prefix + "." + name
			out[path] = true
			if _, isMap := f.Type.(*ast.MapType); isMap {
				mapAt[path] = true
			}
			walk(path, inner, depth+1)
		}
	}
	walk("spec", "PgBouncerAuroraSpec", 0)
	return out, mapAt, nil
}

func jsonName(tag *ast.BasicLit) string {
	v := tagValue(tag)
	idx := strings.Index(v, `json:"`)
	if idx < 0 {
		return ""
	}
	rest := v[idx+len(`json:"`):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		return ""
	}
	name := strings.Split(rest[:end], ",")[0]
	if name == "-" {
		return ""
	}
	return name
}

func tagValue(tag *ast.BasicLit) string {
	if tag == nil {
		return ""
	}
	v, err := strconv.Unquote(tag.Value)
	if err != nil {
		return tag.Value
	}
	return v
}

func baseTypeName(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.Ident:
		return t.Name
	case *ast.StarExpr:
		return baseTypeName(t.X)
	case *ast.ArrayType:
		return baseTypeName(t.Elt)
	case *ast.MapType:
		return baseTypeName(t.Value)
	case *ast.SelectorExpr:
		return t.Sel.Name
	}
	return ""
}

func hasLine(lines []string, want string) bool {
	for _, l := range lines {
		if strings.TrimSpace(l) == want {
			return true
		}
	}
	return false
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
