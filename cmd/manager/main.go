// §5.15 · Manager 기동 배선. 지금은 option 파싱과 종료 코드뿐이다

package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/case-88/pgbouncer-aurora-operator/internal/config"
)

func main() {
	_, err := config.ParseManager(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		// 사용법은 flag 집합이 이미 stderr 에 찍었다. 사용법을 물은 것은 실패가 아니다.
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
