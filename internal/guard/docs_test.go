package guard

import (
	"strings"
	"testing"
)

// TestDocs 는 docs/README.md 의 규칙을 강제한다. 이 테스트가 없던 동안
// 유령 CRD 필드, 제목 위에 삽입된 블록, 상한 초과가 모두 실제로 발생했다.
func TestDocs(t *testing.T) {
	findings, err := CheckDocs("../..")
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
