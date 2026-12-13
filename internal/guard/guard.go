// §5.2 · import 금지 목록을 읽어 규칙으로 만든다

package guard

import (
	"bufio"
	"fmt"
	"os"
	"strings"
)

// Rule 은 금지 목록의 한 항목이다. 한 줄에 항목이 여럿이면 항목마다 하나씩 편다.
type Rule struct {
	Package string // 검사 대상 패키지. 예: control
	Kind    string // import 또는 call
	Item    string // 금지 경로 또는 패키지이름.함수이름
}

func (r Rule) String() string {
	return r.Package + " " + r.Kind + " " + r.Item
}

// ReadRules 는 문서의 ```guard 블록에서 규칙을 읽는다.
// 각 줄은 "패키지 종류 항목..." 이고, 빈 줄은 건너뛴다.
func ReadRules(path string) ([]Rule, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var rules []Rule
	inBlock := false
	scanner := bufio.NewScanner(f)
	line := 0
	for scanner.Scan() {
		line++
		text := strings.TrimSpace(scanner.Text())
		if !inBlock {
			if text == "```guard" {
				inBlock = true
			}
			continue
		}
		if text == "```" {
			inBlock = false
			continue
		}
		if text == "" {
			continue
		}
		fields := strings.Fields(text)
		if len(fields) < 3 {
			return nil, fmt.Errorf("%s:%d: 규칙에 패키지·종류·항목이 필요하다: %q", path, line, text)
		}
		if fields[1] != "import" && fields[1] != "call" {
			return nil, fmt.Errorf("%s:%d: 종류는 import 또는 call 이어야 한다: %q", path, line, fields[1])
		}
		for _, item := range fields[2:] {
			rules = append(rules, Rule{Package: fields[0], Kind: fields[1], Item: item})
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if inBlock {
		return nil, fmt.Errorf("%s: guard 블록을 닫는 ``` 가 없다", path)
	}
	if len(rules) == 0 {
		return nil, fmt.Errorf("%s: guard 블록이 없다", path)
	}
	return rules, nil
}
