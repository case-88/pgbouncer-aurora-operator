// §5.4 · Agent 실행 인자. 공개 flag 는 --init 하나다

package config

import (
	"flag"
	"fmt"
)

// Agent 는 Agent 프로세스의 명령줄 인자다. 공개 flag 는 --init 하나뿐이다.
type Agent struct {
	// Init 이 true 면 init container 로 실행한다: 자기 Contract key 의 현재 Desired 를
	// 한 번 렌더하고 marker 를 남긴 뒤 종료한다. false 면 sidecar 로 계속 실행한다.
	Init bool
}

// ParseAgent 는 Agent 의 명령줄이다. --init 밖의 flag 와 위치 인자는 error 다.
func ParseAgent(args []string) (Agent, error) {
	var a Agent
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	fs.BoolVar(&a.Init, "init", false, "init container 로 한 번 렌더하고 종료한다")
	if err := fs.Parse(args); err != nil {
		return Agent{}, err
	}
	if rest := fs.Args(); len(rest) > 0 {
		return Agent{}, fmt.Errorf("flag 가 아닌 인자: %q", rest)
	}
	return a, nil
}
