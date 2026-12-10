package outbox

import (
	"math/rand/v2"
	"time"
)

// RetryDelay returns the delay following an attempt, counted from one.
func RetryDelay(attempt int) time.Duration {
	base := min(5*time.Second<<min(max(attempt-1, 0), 8), 15*time.Minute)
	return min(base+rand.N(base/5+1), 15*time.Minute)
}
