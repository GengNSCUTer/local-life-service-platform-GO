package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
)

func RegisterHealth(server *rest.Server, s *svc.ServiceContext) {
	server.AddRoutes([]rest.Route{
		{Method: http.MethodGet, Path: "/health/live", Handler: func(w http.ResponseWriter, r *http.Request) {
			httpx.OkJsonCtx(r.Context(), w, map[string]any{"success": true, "data": map[string]string{"status": "ok"}})
		}},
		{Method: http.MethodGet, Path: "/health/ready", Handler: func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			statusCode, value := http.StatusOK, "up"
			message := ""
			if err := s.Cache.Ping(ctx).Err(); err != nil {
				statusCode, value, message = http.StatusServiceUnavailable, "down", "dependencies unavailable"
			}
			httpx.WriteJsonCtx(r.Context(), w, statusCode, struct {
				Success  bool           `json:"success"`
				ErrorMsg string         `json:"errorMsg,omitempty"`
				Data     map[string]any `json:"data"`
			}{statusCode == http.StatusOK, message, map[string]any{"checks": map[string]string{"redis": value}}})
		}},
	})
}
