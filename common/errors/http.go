package errors

import (
	"context"
	"errors"
	"net/http"

	"github.com/zeromicro/go-zero/core/breaker"
	"github.com/zeromicro/go-zero/rest/httpx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const UserUnavailable = "user service temporarily unavailable"

func WriteHTTP(ctx context.Context, w http.ResponseWriter, code int, message string) {
	httpx.WriteJsonCtx(ctx, w, code, struct {
		Success  bool   `json:"success"`
		ErrorMsg string `json:"errorMsg"`
	}{ErrorMsg: message})
}

func UserRPC(err error) (int, string) {
	rpcStatus := status.Convert(err)
	switch rpcStatus.Code() {
	case codes.InvalidArgument:
		return http.StatusBadRequest, rpcStatus.Message()
	case codes.Unauthenticated:
		return http.StatusUnauthorized, rpcStatus.Message()
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests, rpcStatus.Message()
	case codes.Aborted:
		return http.StatusConflict, rpcStatus.Message()
	case codes.FailedPrecondition:
		return http.StatusServiceUnavailable, rpcStatus.Message()
	case codes.Unavailable, codes.DeadlineExceeded:
		return http.StatusServiceUnavailable, UserUnavailable
	}
	if errors.Is(err, breaker.ErrServiceUnavailable) {
		return http.StatusServiceUnavailable, UserUnavailable
	}
	return http.StatusInternalServerError, "internal server error"
}
