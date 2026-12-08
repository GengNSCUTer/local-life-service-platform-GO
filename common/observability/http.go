package observability

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func (r *Registry) HTTP(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		start := time.Now()
		id := RequestID(req.Context())
		ctx := requestContext(req.Context(), id)
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(req.Header))
		ctx, span := StartSpan(ctx, req.Method+" "+route, trace.SpanKindServer,
			trace.WithAttributes(attribute.String("hmdp.request_id", id), attribute.String("http.route", route)))
		defer span.End()
		w.Header().Set(RequestIDHeader, id)
		writer := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(writer, req.WithContext(ctx))
		span.SetAttributes(attribute.Int("http.response.status_code", writer.code))
		if writer.code >= 500 {
			span.SetStatus(codes.Error, "server request failed")
		}
		r.http.WithLabelValues(httpMethod(req.Method), route, strconv.Itoa(writer.code)).Observe(time.Since(start).Seconds())
	})
}

func httpMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodHead, http.MethodOptions:
		return method
	default:
		return "other"
	}
}

func WithHTTPBudget(timeout time.Duration, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), timeout)
		defer cancel()
		next.ServeHTTP(w, req.WithContext(ctx))
	})
}

type statusWriter struct {
	http.ResponseWriter
	code   int
	header sync.Once
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) WriteHeader(code int) {
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(code)
		return
	}
	w.header.Do(func() { w.code = code; w.ResponseWriter.WriteHeader(code) })
}

func (w *statusWriter) Write(b []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.ResponseWriter.Write(b)
}
