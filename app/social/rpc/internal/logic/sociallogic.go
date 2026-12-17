package logic

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type SocialLogic struct {
	ctx     context.Context
	service *social.Service
}

func NewPublishLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewDetailLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewListLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewHotLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewFeedLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewNotificationsLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewLikeLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewRecentLikesLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewFollowLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewIsFollowingLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewCommonFollowsLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewCreateCommentLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewListCommentsLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func NewDeleteCommentLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) run(required, write, comments bool, operation func(context.Context, uint64) (any, error)) (*pb.Payload, error) {
	var id uint64
	if users := metadata.ValueFromIncomingContext(l.ctx, auth.UserIDMetadata); len(users) == 1 {
		var err error
		id, err = strconv.ParseUint(users[0], 10, 64)
		if err != nil {
			return nil, status.Error(codes.Unauthenticated, auth.ErrInvalidSession.Error())
		}
	}
	if required && id == 0 {
		return nil, status.Error(codes.Unauthenticated, auth.ErrInvalidSession.Error())
	}
	if write {
		release, ok := l.service.AcquireWrite()
		if !ok {
			return nil, failure(codes.Unavailable, http.StatusServiceUnavailable, "social writes temporarily overloaded", 1)
		}
		defer release()
	}
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	defer cancel()
	result, err := operation(ctx, id)
	if err != nil {
		response, retry := social.Classify(err, comments)
		if response.Status >= 500 {
			logx.WithContext(ctx).Errorf("social request: %v", err)
		}
		var code codes.Code
		switch response.Status {
		case http.StatusBadRequest:
			code = codes.InvalidArgument
		case http.StatusNotFound:
			code = codes.NotFound
		case http.StatusGone:
			code = codes.NotFound
		case http.StatusConflict:
			code = codes.Aborted
		case http.StatusForbidden:
			code = codes.PermissionDenied
		default:
			code = codes.Unavailable
		}
		return nil, failure(code, response.Status, response.Message, retry)
	}
	if result == nil {
		return &pb.Payload{}, nil
	}
	data, err := json.Marshal(result)
	if err != nil {
		return nil, status.Error(codes.Internal, "could not encode social response")
	}
	return &pb.Payload{JsonData: data}, nil
}

func failure(code codes.Code, httpCode int, msg string, retry int) error {
	s := status.New(code, msg)
	if details, err := s.WithDetails(&pb.Failure{RetryAfter: uint32(retry), HttpStatus: uint32(httpCode)}); err == nil {
		return details.Err()
	}
	return s.Err()
}

func invalid(message string) error {
	return social.RequestError{Status: http.StatusBadRequest, Message: message}
}

func (l *SocialLogic) Publish(in *pb.BlogInput) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		return l.service.Publish(ctx, viewer, social.BlogInput{ShopID: in.ShopId, Title: in.Title, Content: in.Content, Images: in.Images})
	})
}

func (l *SocialLogic) Detail(in *pb.ID) (*pb.Payload, error) {
	return l.run(false, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.Id == 0 {
			return nil, invalid("invalid ID")
		}
		return l.service.Detail(ctx, viewer, in.Id)
	})
}

func (l *SocialLogic) List(in *pb.BlogList) (*pb.Payload, error) {
	return l.run(in.Mine, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.Page == 0 || in.Page > 10000 {
			return nil, invalid("page must be between 1 and 10000")
		}
		author := in.UserId
		if in.Mine {
			author = viewer
		}
		if author == 0 {
			return nil, invalid("invalid ID")
		}
		return l.service.ListBlogs(ctx, viewer, author, int(in.Page))
	})
}

func (l *SocialLogic) Hot(in *pb.HotRequest) (*pb.Payload, error) {
	return l.run(false, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		return l.service.Hot(ctx, viewer, social.HotOptions{Current: in.Current, Cursor: in.Cursor, Snapshot: in.Snapshot})
	})
}

func (l *SocialLogic) Feed(in *pb.FeedRequest) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) { return l.service.Feed(ctx, viewer, in.Before) })
}

func (l *SocialLogic) Notifications(_ *pb.Empty) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) { return l.service.Notifications(ctx, viewer) })
}

func (l *SocialLogic) Like(in *pb.LikeRequest) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.BlogId == 0 {
			return nil, invalid("invalid ID")
		}
		return nil, l.service.Like(ctx, viewer, in.BlogId, in.Liked)
	})
}

func (l *SocialLogic) RecentLikes(in *pb.ID) (*pb.Payload, error) {
	return l.run(false, false, false, func(ctx context.Context, _ uint64) (any, error) {
		if in.Id == 0 {
			return nil, invalid("invalid ID")
		}
		return l.service.RecentLikes(ctx, in.Id)
	})
}

func (l *SocialLogic) Follow(in *pb.FollowRequest) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.UserId == 0 {
			return nil, invalid("invalid ID")
		}
		return nil, l.service.Follow(ctx, viewer, in.UserId, in.Followed)
	})
}

func (l *SocialLogic) IsFollowing(in *pb.ID) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.Id == 0 {
			return nil, invalid("invalid ID")
		}
		return l.service.IsFollowing(ctx, viewer, in.Id)
	})
}

func (l *SocialLogic) CommonFollows(in *pb.CommonRequest) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.OtherId == 0 {
			return nil, invalid("invalid ID")
		}
		if in.Limit != nil && (in.GetLimit() == 0 || in.GetLimit() > 100) {
			return nil, invalid("limit must be between 1 and 100")
		}
		return l.service.Common(ctx, viewer, in.OtherId, in.AfterId, int(in.GetLimit()))
	})
}

func (l *SocialLogic) CreateComment(in *pb.CommentInput) (*pb.Payload, error) {
	return l.run(true, true, true, func(ctx context.Context, viewer uint64) (any, error) {
		if in.BlogId == 0 {
			return nil, invalid("invalid ID")
		}
		id, err := l.service.CreateComment(ctx, viewer, in.BlogId, in.ParentId, in.Content, in.IdempotencyKey)
		return struct {
			ID uint64 `json:"id"`
		}{id}, err
	})
}

func (l *SocialLogic) ListComments(in *pb.CommentPage) (*pb.Payload, error) {
	return l.run(false, false, true, func(ctx context.Context, _ uint64) (any, error) {
		if in.BlogId == 0 {
			return nil, invalid("invalid ID")
		}
		return l.service.Comments(ctx, in.BlogId, in.AfterId, in.ParentId)
	})
}

func (l *SocialLogic) DeleteComment(in *pb.CommentID) (*pb.Payload, error) {
	return l.run(true, true, true, func(ctx context.Context, viewer uint64) (any, error) {
		if in.BlogId == 0 || in.CommentId == 0 {
			return nil, invalid("invalid ID")
		}
		return nil, l.service.DeleteComment(ctx, viewer, in.BlogId, in.CommentId)
	})
}

func NewMessagesLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) Messages(in *pb.MessagesRequest) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		return l.service.Messages(ctx, viewer, in.GetCursor())
	})
}

func NewUnreadMessagesLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) UnreadMessages(_ *pb.Empty) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		return l.service.UnreadMessages(ctx, viewer)
	})
}

func NewMarkMessageReadLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) MarkMessageRead(in *pb.ID) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.GetId() == 0 {
			return nil, invalid("invalid ID")
		}
		return true, l.service.MarkMessageRead(ctx, viewer, in.GetId())
	})
}

func NewSetSpecialFollowLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) SetSpecialFollow(in *pb.SpecialFollowRequest) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.GetAuthorId() == 0 {
			return nil, invalid("invalid ID")
		}
		return true, l.service.SetSpecialFollow(ctx, viewer, in.GetAuthorId(), in.GetEnabled())
	})
}

func NewFeedUpdatesLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) FeedUpdates(_ *pb.Empty) (*pb.Payload, error) {
	return l.run(true, false, false, func(ctx context.Context, viewer uint64) (any, error) {
		return l.service.FeedUpdates(ctx, viewer)
	})
}

func NewMarkFeedSeenLogic(ctx context.Context, s *svc.ServiceContext) *SocialLogic {
	return &SocialLogic{ctx: ctx, service: s.Social}
}

func (l *SocialLogic) MarkFeedSeen(in *pb.ID) (*pb.Payload, error) {
	return l.run(true, true, false, func(ctx context.Context, viewer uint64) (any, error) {
		if in.GetId() == 0 {
			return nil, invalid("invalid ID")
		}
		return true, l.service.MarkFeedSeen(ctx, viewer, in.GetId())
	})
}
