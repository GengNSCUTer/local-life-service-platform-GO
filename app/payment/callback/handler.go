package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
)

const path = "/payment/callback/wechatpay"
const maxBody = 64 << 10

type notificationStore interface {
	ReceiveNotification(context.Context, string, channel.Notification) error
}

func callbackHandler(name string, verifier channel.Verifier, store notificationStore, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			var size *http.MaxBytesError
			code := http.StatusBadRequest
			if errors.As(err, &size) {
				code = http.StatusRequestEntityTooLarge
			}
			failure(w, code)
			return
		}
		notice, err := verifier.Verify(r.Header, raw)
		if err != nil {
			failure(w, http.StatusUnauthorized)
			return
		}
		if err := store.ReceiveNotification(r.Context(), name, notice); err != nil {
			if errors.Is(err, channel.ErrInvalid) {
				failure(w, http.StatusBadRequest)
				return
			}
			logger.Warn("persist payment callback", "channel", name, "error", err)
			failure(w, http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func failure(w http.ResponseWriter, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": "FAIL", "message": "callback rejected"})
}
