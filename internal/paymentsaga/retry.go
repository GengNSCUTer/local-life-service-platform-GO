package paymentsaga

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/outbox"
)

const ReviewAge = 24 * time.Hour
const MaxAttempts = 8

// RetryDelay is measured from the last failure. Attempts start at one.
func RetryDelay(attempt int) time.Duration {
	return outbox.RetryDelay(attempt)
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
