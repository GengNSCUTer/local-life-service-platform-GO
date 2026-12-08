package handler

import (
	"errors"
	"net/http"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
)

func UploadImageHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		_, err := auth.Resolve(ctx, s.Cache, r.Header.Get("Authorization"))
		switch {
		case errors.Is(err, auth.ErrInvalidSession):
			platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, err.Error())
		case err != nil:
			platformerrors.WriteHTTP(ctx, w, http.StatusServiceUnavailable, platformerrors.UserUnavailable)
		default:
			s.Upload.ServeHTTP(w, r)
		}
	}
}
