// §5.4 · internal/config · Agent 인자
//
// Agent 의 공개 CLI flag 는 --init 하나다. mount·파일 경로를 위한 flag 는 없고, 알 수 없는 flag 는 기동 오류다.
// Pod 가 Agent 에게 주는 나머지 값(namespace, Pod 이름, 역할, ConfigMap 이름, 로그 형식)은 환경 변수이고
// 그 이름은 Manager 와 Agent 가 함께 지키는 Pod 계약이라 internal/contract 가 정한다.
package config

import (
	"flag"
	"fmt"
	"os"
)

// Agent 는 Agent 프로세스의 명령줄 인자다.
type Agent struct {
	// Init 이 true 면 init container 로 실행한다: 자기 Contract key 의 현재 Desired 를 한 번 렌더하고 marker 를 남긴 뒤 종료한다.
	// false 면 sidecar 로 계속 실행한다.
	Init bool
}

// ParseAgent 는 프로그램 이름을 뺀 인자를 읽는다. --init 밖의 flag 나 위치 인자는 error 다.
func ParseAgent(args []string) (Agent, error) {
	var a Agent
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.BoolVar(&a.Init, "init", false, "init container 로 한 번 렌더하고 종료")
	if err := fs.Parse(args); err != nil {
		return Agent{}, err
	}
	if rest := fs.Args(); len(rest) > 0 {
		return Agent{}, fmt.Errorf("flag 가 아닌 인자: %q", rest)
	}
	return a, nil
}
