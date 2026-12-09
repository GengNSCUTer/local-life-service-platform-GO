package paymentsaga

import (
	"math/rand/v2"
	"strings"
	"time"
	"unicode/utf8"
)

const ReviewAge = 24 * time.Hour
const MaxAttempts = 8

// RetryDelay is measured from the last failure. Attempts start at one.
func RetryDelay(attempt int) time.Duration {
	base := min(5*time.Second<<min(max(attempt-1, 0), 8), 15*time.Minute)
	return min(base+rand.N(base/5+1), 15*time.Minute)
}

func ErrorDetail(err error) string {
	message := strings.ToValidUTF8(err.Error(), "?")
	if len(message) <= 512 {
		return message
	}
	message = message[:512]
	for !utf8.ValidString(message) {
		message = message[:len(message)-1]
	}
	return message
}
