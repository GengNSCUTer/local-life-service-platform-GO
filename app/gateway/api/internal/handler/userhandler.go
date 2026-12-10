package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/types"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic/quota"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const userRequestID = observability.RequestIDHeader

type userEndpoint func(http.ResponseWriter, *http.Request, auth.Session) (any, error)

func userHandler(s *svc.ServiceContext, protected bool, run userEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		requestID := observability.RequestID(r.Context())
		w.Header().Set(userRequestID, requestID)
		ctx := r.Context()
		var session auth.Session
		if protected {
			var err error
			session, err = auth.Resolve(ctx, s.Cache, r.Header.Get("Authorization"))
			if errors.Is(err, auth.ErrInvalidSession) {
				platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, auth.ErrInvalidSession.Error())
				return
			}
			if err != nil {
				platformerrors.WriteHTTP(ctx, w, http.StatusServiceUnavailable, platformerrors.UserUnavailable)
				return
			}
		}

		rpcCtx := trustedContext(ctx, s.CallerToken, requestID, session.ID)
		resp, err := run(w, r.WithContext(rpcCtx), session)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			code, message := platformerrors.UserRPC(err)
			platformerrors.WriteHTTP(ctx, w, code, message)
			return
		}
		httpx.OkJsonCtx(ctx, w, resp)
	}
}

func trustedContext(ctx context.Context, token, requestID string, userID uint64) context.Context {
	md := metadata.Pairs(auth.CallerTokenMetadata, token, auth.RequestIDMetadata, requestID)
	if userID != 0 {
		md.Set(auth.UserIDMetadata, strconv.FormatUint(userID, 10))
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func SendCodeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, false, func(w http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		ctx := r.Context()
		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		retry, err := quota.Take(ctx, s.Cache, "auth_code_ip", ip, s.AuthCodeIPLimit)
		if err != nil {
			return nil, status.Error(codes.FailedPrecondition, "request quota temporarily unavailable")
		}
		if retry > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retry))
			return nil, status.Error(codes.ResourceExhausted, "request quota exceeded")
		}
		_, err = s.User.SendCode(ctx, &user.SendCodeRequest{Phone: r.URL.Query().Get("phone")})
		if status.Code(err) == codes.ResourceExhausted {
			w.Header().Set("Retry-After", "30")
		}
		return types.SuccessResponse{Success: true}, err
	})
}

func LoginHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, false, func(w http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		var in types.LoginRequest
		body := http.MaxBytesReader(w, r.Body, 4096)
		if err := json.NewDecoder(body).Decode(&in); err != nil {
			return nil, status.Error(codes.InvalidArgument, "phone and six-digit code are required")
		}
		reply, err := s.User.Login(r.Context(), &user.LoginRequest{Phone: in.Phone, Code: in.Code})
		if err != nil {
			return nil, err
		}
		w.Header().Set("Cache-Control", "no-store")
		return types.LoginResponse{Success: true, Data: reply.GetToken()}, nil
	})
}

func MeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(w http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		w.Header().Set("Cache-Control", "no-store")
		return publicProfileResponse(s.User.GetMyPublicProfile(r.Context(), &user.Empty{}))
	})
}

func UpdatePublicProfileHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(w http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		w.Header().Set("Cache-Control", "no-store")
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		var input types.UpdatePublicProfileRequest
		if err := httpx.Parse(r, &input); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid public profile request")
		}
		return publicProfileResponse(s.User.UpdatePublicProfile(r.Context(), &user.UpdatePublicProfileRequest{NickName: input.NickName, Icon: input.Icon}))
	})
}

func DeletePublicProfileHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(w http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		w.Header().Set("Cache-Control", "no-store")
		return publicProfileResponse(s.User.DeletePublicProfile(r.Context(), &user.Empty{}))
	})
}

func publicProfileResponse(reply *user.PublicProfileState, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	profile := reply.GetProfile()
	return types.PublicProfileResponse{Success: true, Data: &types.PublicProfileState{Id: profile.GetId(), NickName: profile.GetNickName(), Icon: profile.GetIcon(), Version: reply.GetVersion(), Deleted: reply.GetDeleted()}}, nil
}

func GetProfileHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(_ http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		if err != nil || id == 0 {
			return nil, status.Error(codes.InvalidArgument, "invalid user ID")
		}
		reply, err := s.User.GetProfile(r.Context(), &user.GetProfileRequest{Id: id})
		if status.Code(err) == codes.NotFound {
			return types.ProfileResponse{Success: true}, nil
		}
		if err != nil {
			return nil, err
		}
		return types.ProfileResponse{Success: true, Data: &types.Profile{
			Id: reply.GetId(), NickName: reply.GetNickName(), Icon: reply.GetIcon(),
		}}, nil
	})
}

func LogoutHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(_ http.ResponseWriter, r *http.Request, session auth.Session) (any, error) {
		_, err := s.User.Logout(r.Context(), &user.LogoutRequest{Token: session.Token})
		return types.SuccessResponse{Success: true}, err
	})
}

func SignHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(_ http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		_, err := s.User.Sign(r.Context(), &user.Empty{})
		return types.SuccessResponse{Success: true}, err
	})
}

func SignCountHandler(s *svc.ServiceContext) http.HandlerFunc {
	return userHandler(s, true, func(_ http.ResponseWriter, r *http.Request, _ auth.Session) (any, error) {
		reply, err := s.User.SignCount(r.Context(), &user.Empty{})
		return types.SignCountResponse{Success: true, Data: reply.GetCount()}, err
	})
}
