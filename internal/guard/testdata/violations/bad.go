// 이 파일은 빌드에 들어가지 않는다(testdata). 스캐너가 위반을 잡는지 확인하는 재료다.

package violations

import (
	"os"
	"time"
)

func bad() {
	_ = os.Getenv("PGBA_NAMESPACE")
	_ = time.Now()
}
