// §5.13 · internal/runtime · 시계 (D-15, D-21)
package runtime

import "github.com/case-88/pgbouncer-aurora-operator/internal/observation"

// Clock·RealClock 은 observation 의 것이다. observe/pg·observe/rds 와 같은 값을 꽂는다.
type (
	Clock     = observation.Clock
	RealClock = observation.RealClock
)
