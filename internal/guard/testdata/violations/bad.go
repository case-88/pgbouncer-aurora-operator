// This file exists to prove the guard actually catches something.
//
// It is deliberately in violation of docs/spec/boundaries.md. It lives under
// testdata/, which the go tool ignores, so it never reaches a build. If a
// refactor ever breaks Scan into a no-op, the fixture test goes red here
// instead of every real check silently passing.
package violations

import (
	"os"
	"time"
)

func decide() string {
	_ = os.Getenv("HOME")
	return time.Now().String()
}
