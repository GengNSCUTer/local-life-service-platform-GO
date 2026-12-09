package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
)

type verifyFunc func(http.Header, []byte) (channel.Notification, error)

func (f verifyFunc) Verify(h http.Header, raw []byte) (channel.Notification, error) {
	return f(h, raw)
}

type receiveFunc func(context.Context, string, channel.Notification) error

func (f receiveFunc) ReceiveNotification(ctx context.Context, name string, notice channel.Notification) error {
	return f(ctx, name, notice)
}

func TestCallbackAcknowledgesOnlyAfterCommit(t *testing.T) {
	const payload = "{ \"id\": \"one\" }\n"
	for _, tc := range []struct {
		name                      string
		body                      string
		verification, persistence error
		status, writes            int
	}{
		{"committed", payload, nil, nil, http.StatusNoContent, 1},
		{"signature", payload, errors.New("wrong signature"), nil, http.StatusUnauthorized, 0},
		{"amount", payload, nil, channel.ErrInvalid, http.StatusBadRequest, 1},
		{"database", payload, nil, errors.New("transaction rolled back"), http.StatusServiceUnavailable, 1},
		{"oversize", strings.Repeat("x", maxBody+1), nil, nil, http.StatusRequestEntityTooLarge, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := 0
			verify := verifyFunc(func(_ http.Header, raw []byte) (channel.Notification, error) {
				if string(raw) != tc.body {
					t.Fatal("callback body was modified before verification")
				}
				return channel.Notification{ID: "one"}, tc.verification
			})
			store := receiveFunc(func(_ context.Context, name string, notice channel.Notification) error {
				writes++
				if name != "wechatpay" || notice.ID != "one" {
					t.Fatal("verified callback was not passed to the store")
				}
				return tc.persistence
			})
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			response := httptest.NewRecorder()
			callbackHandler("wechatpay", verify, store, logger).ServeHTTP(response, httptest.NewRequest(http.MethodPost, path, strings.NewReader(tc.body)))
			if response.Code != tc.status || writes != tc.writes || response.Code == http.StatusNoContent && response.Body.Len() != 0 {
				t.Fatalf("status %d and writes %d, expected %d and %d", response.Code, writes, tc.status, tc.writes)
			}
		})
	}
}
