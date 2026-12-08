package deployment

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// StartWorkerHealth exposes the same probe paths as Trade and Social workers.
func StartWorkerHealth(ctx context.Context, addr string) (ready func(), stop func() error, err error) {
	if !Kubernetes() {
		return nil, func() error { return nil }, nil
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	var started atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, _ *http.Request) {
		if !started.Load() || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return func() { started.Store(true) }, server.Close, nil
}
