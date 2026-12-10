package logic

import (
	"context"
	"errors"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/profileevent"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type UserLogic struct {
	ctx   context.Context
	users *user.Service
}

func NewSendCodeLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}
func NewLoginLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}
func NewGetProfileLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}
func NewLogoutLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}
func NewSignLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}
func NewSignCountLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}

func (l *UserLogic) SendCode(in *userpb.SendCodeRequest) (*userpb.Empty, error) {
	err := l.users.SendCode(l.ctx, in.GetPhone())
	return &userpb.Empty{}, l.rpcError("issue verification code", err)
}

func (l *UserLogic) Login(in *userpb.LoginRequest) (*userpb.LoginResponse, error) {
	token, err := l.users.Login(l.ctx, in.GetPhone(), in.GetCode())
	if err != nil {
		return nil, l.rpcError("create session", err)
	}
	return &userpb.LoginResponse{Token: token}, nil
}

func (l *UserLogic) GetProfile(in *userpb.GetProfileRequest) (*userpb.Profile, error) {
	if in.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid user ID")
	}
	profile, err := l.users.Profile(l.ctx, in.GetId())
	if err != nil {
		return nil, l.rpcError("look up profile", err)
	}
	return &userpb.Profile{Id: profile.ID, NickName: profile.NickName, Icon: profile.Icon}, nil
}

func (l *UserLogic) Logout(in *userpb.LogoutRequest) (*userpb.Empty, error) {
	if in.GetToken() == "" || len(in.GetToken()) > 256 {
		return nil, status.Error(codes.Unauthenticated, auth.ErrInvalidSession.Error())
	}
	return &userpb.Empty{}, l.rpcError("delete session", l.users.Logout(l.ctx, in.GetToken()))
}

func (l *UserLogic) Sign(_ *userpb.Empty) (*userpb.Empty, error) {
	return &userpb.Empty{}, l.rpcError("sign in", l.users.Sign(l.ctx, userID(l.ctx)))
}

func (l *UserLogic) SignCount(_ *userpb.Empty) (*userpb.SignCountResponse, error) {
	count, err := l.users.SignCount(l.ctx, userID(l.ctx))
	if err != nil {
		return nil, l.rpcError("count consecutive sign-ins", err)
	}
	return &userpb.SignCountResponse{Count: uint32(count)}, nil
}

// The caller interceptor validates presence and shape for protected methods.
func userID(ctx context.Context) uint64 {
	values := metadata.ValueFromIncomingContext(ctx, auth.UserIDMetadata)
	id, _ := strconv.ParseUint(values[0], 10, 64)
	return id
}

func (l *UserLogic) rpcError(operation string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, user.ErrInvalidPhone), errors.Is(err, user.ErrInvalidLogin):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, user.ErrCodeCooldown):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, user.ErrCodeDeliveryDisabled):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, user.ErrInvalidCode):
		return status.Error(codes.Unauthenticated, err.Error())
	case errors.Is(err, gorm.ErrRecordNotFound):
		return status.Error(codes.NotFound, "user not found")
	default:
		logx.WithContext(l.ctx).Errorf("user request failed: operation=%s", operation)
		return status.Error(codes.Unavailable, platformerrors.UserUnavailable)
	}
}

func NewExistsLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}

func (l *UserLogic) Exists(in *userpb.GetProfileRequest) (*userpb.ExistsResponse, error) {
	if in.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid user ID")
	}
	exists, err := l.users.Exists(l.ctx, in.GetId())
	return &userpb.ExistsResponse{Exists: exists}, l.rpcError("verify user", err)
}

func NewBatchGetPublicProfilesLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx, s.Users}
}

func (l *UserLogic) BatchGetPublicProfiles(in *userpb.BatchProfilesRequest) (*userpb.BatchProfilesResponse, error) {
	if len(in.Ids) > 256 {
		return nil, status.Error(codes.InvalidArgument, "at most 256 user IDs are allowed")
	}
	rows, err := l.users.BatchPublicProfiles(l.ctx, in.Ids)
	if err != nil {
		return nil, l.rpcError("batch public profiles", err)
	}
	result := &userpb.BatchProfilesResponse{Profiles: make([]*userpb.Profile, 0, len(rows))}
	for _, row := range rows {
		result.Profiles = append(result.Profiles, &userpb.Profile{Id: row.ID, NickName: row.NickName, Icon: row.Icon})
	}
	return result, nil
}

func NewGetMyPublicProfileLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx: ctx, users: s.Users}
}
func NewUpdatePublicProfileLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx: ctx, users: s.Users}
}
func NewDeletePublicProfileLogic(ctx context.Context, s *svc.ServiceContext) *UserLogic {
	return &UserLogic{ctx: ctx, users: s.Users}
}

func (l *UserLogic) GetMyPublicProfile(_ *userpb.Empty) (*userpb.PublicProfileState, error) {
	return l.publicProfile(l.users.OwnPublicProfile(l.ctx, userID(l.ctx)))
}
func (l *UserLogic) UpdatePublicProfile(in *userpb.UpdatePublicProfileRequest) (*userpb.PublicProfileState, error) {
	return l.publicProfile(l.users.ChangeProfile(l.ctx, userID(l.ctx), in.NickName, in.Icon, false))
}
func (l *UserLogic) DeletePublicProfile(_ *userpb.Empty) (*userpb.PublicProfileState, error) {
	return l.publicProfile(l.users.ChangeProfile(l.ctx, userID(l.ctx), nil, nil, true))
}
func (l *UserLogic) publicProfile(row profileevent.Profile, err error) (*userpb.PublicProfileState, error) {
	switch {
	case errors.Is(err, user.ErrProfileFields):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, user.ErrProfileUpdatesDisabled):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, user.ErrProfileDeleted):
		return nil, status.Error(codes.Aborted, err.Error())
	case err != nil:
		return nil, l.rpcError("write or read public profile", err)
	}
	return &userpb.PublicProfileState{Profile: &userpb.Profile{Id: row.ID, NickName: row.NickName, Icon: row.Icon}, Version: row.Version, Deleted: row.Deleted}, nil
}
