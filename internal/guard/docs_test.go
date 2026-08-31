package guard

import (
	"strings"
	"testing"
)

// TestArchivedDocs는 동결한 archive의 파일 지도와 내부 링크를 지킨다.
// 현재 API와 Go 선언의 정본은 active 문서이므로 archive와 대조하지 않는다.
func TestArchivedDocs(t *testing.T) {
	findings, err := checkFrozenDocs("../../.docs/archive/docs")
	if err != nil {
		t.Fatalf("문서 검사 실패: %v", err)
	}
	if len(findings) == 0 {
		return
	}
	var b strings.Builder
	b.WriteString("문서 규칙 위반:\n")
	for _, f := range findings {
		b.WriteString("  " + f.String() + "\n")
	}
	t.Fatal(b.String())
}

func TestActivePlanning(t *testing.T) {
	findings, err := checkActiveDocs("../..")
	if err != nil {
		t.Fatalf("active 문서 검사 실패: %v", err)
	}
	if len(findings) == 0 {
		return
	}
	var b strings.Builder
	b.WriteString("active 문서 규칙 위반:\n")
	for _, finding := range findings {
		b.WriteString("  " + finding.String() + "\n")
	}
	t.Fatal(b.String())
}

func TestCheckFencesFindsUnclosedBlock(t *testing.T) {
	findings := checkFences("broken.md", []string{"# title", "```go", "func f() {}"})
	if len(findings) != 1 || findings[0].Line != 2 {
		t.Fatalf("findings = %v, want one at line 2", findings)
	}
	if findings := checkFences("ok.md", []string{"```go", "func f() {}", "```"}); len(findings) != 0 {
		t.Fatalf("balanced fence findings = %v", findings)
	}
}

func TestCodeDocumentationLinksExist(t *testing.T) {
	findings, err := checkCodeDocLinks("../..")
	if err != nil {
		t.Fatalf("code 문서 참조 검사 실패: %v", err)
	}
	for _, finding := range findings {
		t.Error(finding.String())
	}
}
