package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type socialAccess int

const (
	socialPublic socialAccess = iota
	socialOptional
	socialMember
)

type socialEndpoint func(http.ResponseWriter, *http.Request) (*pb.Payload, error)

func withSocial(s *svc.ServiceContext, access socialAccess, success int, run socialEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		requestID := observability.RequestID(r.Context())
		w.Header().Set(userRequestID, requestID)
		var viewer uint64
		if access == socialMember || (access == socialOptional && r.Header.Get("Authorization") != "") {
			session, err := auth.Resolve(ctx, s.Cache, r.Header.Get("Authorization"))
			if err != nil {
				if errors.Is(err, auth.ErrInvalidSession) {
					platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, err.Error())
					return
				}
				platformerrors.WriteHTTP(ctx, w, http.StatusServiceUnavailable, platformerrors.UserUnavailable)
				return
			}
			viewer = session.ID
		}
		response, err := run(w, r.WithContext(trustedContext(ctx, s.CallerToken, requestID, viewer)))
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			code, message, retry := socialError(err)
			if retry > 0 {
				w.Header().Set("Retry-After", strconv.Itoa(retry))
			}
			platformerrors.WriteHTTP(ctx, w, code, message)
			return
		}
		httpx.WriteJsonCtx(ctx, w, success, struct {
			Success bool            `json:"success"`
			Data    json.RawMessage `json:"data,omitempty"`
		}{true, response.GetJsonData()})
	}
}

func socialError(err error) (int, string, int) {
	var local social.RequestError
	if errors.As(err, &local) {
		return local.Status, local.Message, 0
	}
	remote := status.Convert(err)
	for _, item := range remote.Details() {
		if detail, ok := item.(*pb.Failure); ok && detail.HttpStatus >= 400 && detail.HttpStatus <= 599 {
			return int(detail.HttpStatus), remote.Message(), int(detail.RetryAfter)
		}
	}
	if remote.Code() == codes.Unauthenticated {
		return http.StatusUnauthorized, auth.ErrInvalidSession.Error(), 0
	}
	return http.StatusServiceUnavailable, "social service temporarily unavailable", 0
}

func invalidSocial(message string) error {
	return social.RequestError{Status: http.StatusBadRequest, Message: message}
}

func positiveSocialID(raw string) (uint64, error) {
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return 0, invalidSocial("invalid ID")
	}
	return id, nil
}

func PublishBlogHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(w http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		var in social.BlogInput
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10)).Decode(&in); err != nil {
			return nil, invalidSocial("shopId, title and content are required")
		}
		return s.Social.Publish(r.Context(), &pb.BlogInput{ShopId: in.ShopID, Title: in.Title, Content: in.Content, Images: in.Images})
	})
}

func BlogDetailHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialOptional, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		return s.Social.Detail(r.Context(), &pb.ID{Id: id})
	})
}

func BlogHotHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialOptional, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		q := r.URL.Query()
		params := &pb.HotRequest{Snapshot: q.Get("snapshot") == "true"}
		if q.Has("current") {
			value := q.Get("current")
			params.Current = &value
		}
		if q.Has("cursor") {
			value := q.Get("cursor")
			params.Cursor = &value
		}
		return s.Social.Hot(r.Context(), params)
	})
}

func BlogsByUserHandler(s *svc.ServiceContext) http.HandlerFunc { return blogList(s, false) }
func MyBlogsHandler(s *svc.ServiceContext) http.HandlerFunc     { return blogList(s, true) }

func blogList(s *svc.ServiceContext, mine bool) http.HandlerFunc {
	access := socialOptional
	if mine {
		access = socialMember
	}
	return withSocial(s, access, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		q := r.URL.Query()
		params := &pb.BlogList{Page: 1, Mine: mine}
		if q.Has("current") {
			page, err := strconv.ParseUint(q.Get("current"), 10, 32)
			if err != nil || page == 0 || page > 10000 {
				return nil, invalidSocial("page must be between 1 and 10000")
			}
			params.Page = uint32(page)
		}
		if !mine {
			id, err := positiveSocialID(q.Get("id"))
			if err != nil {
				return nil, err
			}
			params.UserId = id
		}
		return s.Social.List(r.Context(), params)
	})
}

func FeedHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		q := r.URL.Query()
		cursor := q.Get("cursor")
		if cursor == "" {
			cursor = q.Get("lastId")
			if cursor == "0" {
				cursor = ""
			}
		}
		params := &pb.FeedRequest{}
		if cursor != "" {
			id, err := positiveSocialID(cursor)
			if err != nil {
				return nil, err
			}
			params.Before = id
		}
		return s.Social.Feed(r.Context(), params)
	})
}

func NotificationsHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		return s.Social.Notifications(r.Context(), &pb.Empty{})
	})
}

func BlogLikesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialPublic, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		return s.Social.RecentLikes(r.Context(), &pb.ID{Id: id})
	})
}

func LikeBlogHandler(s *svc.ServiceContext) http.HandlerFunc   { return blogLike(s, true) }
func UnlikeBlogHandler(s *svc.ServiceContext) http.HandlerFunc { return blogLike(s, false) }

func blogLike(s *svc.ServiceContext, update bool) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		state := r.URL.Query().Get("liked")
		if update && state != "true" && state != "false" {
			return nil, invalidSocial("liked must be true or false")
		}
		return s.Social.Like(r.Context(), &pb.LikeRequest{BlogId: id, Liked: update && state == "true"})
	})
}

func FollowUserHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		p := pathvar.Vars(r)
		id, err := positiveSocialID(p["id"])
		if err != nil {
			return nil, err
		}
		if p["state"] != "true" && p["state"] != "false" {
			return nil, invalidSocial("follow state must be true or false")
		}
		return s.Social.Follow(r.Context(), &pb.FollowRequest{UserId: id, Followed: p["state"] == "true"})
	})
}

func IsFollowingHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		return s.Social.IsFollowing(r.Context(), &pb.ID{Id: id})
	})
}

func CommonFollowsHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		q := r.URL.Query()
		params := &pb.CommonRequest{OtherId: id}
		if q.Get("limit") != "" || q.Get("afterId") != "" {
			limit := uint64(50)
			if q.Has("limit") {
				limit, err = strconv.ParseUint(q.Get("limit"), 10, 32)
				if err != nil || limit == 0 || limit > 100 {
					return nil, invalidSocial("limit must be between 1 and 100")
				}
			}
			value := uint32(limit)
			params.Limit = &value
			if q.Has("afterId") {
				params.AfterId, err = strconv.ParseUint(q.Get("afterId"), 10, 64)
				if err != nil {
					return nil, invalidSocial("invalid afterId")
				}
			}
		}
		return s.Social.CommonFollows(r.Context(), params)
	})
}

func CreateCommentHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusCreated, func(w http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		var body struct {
			Parent  *uint64 `json:"parentId"`
			Content string  `json:"content"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body); err != nil {
			return nil, invalidSocial("invalid comment")
		}
		return s.Social.CreateComment(r.Context(), &pb.CommentInput{BlogId: id, ParentId: body.Parent, Content: body.Content, IdempotencyKey: r.Header.Get("Idempotency-Key")})
	})
}

func ListCommentsHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialPublic, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		q := r.URL.Query()
		params := &pb.CommentPage{BlogId: id}
		if q.Has("afterId") {
			params.AfterId, err = strconv.ParseUint(q.Get("afterId"), 10, 64)
			if err != nil {
				return nil, invalidSocial("invalid afterId")
			}
		}
		if q.Get("parentId") != "" {
			params.ParentId, err = positiveSocialID(q.Get("parentId"))
			if err != nil {
				return nil, err
			}
		}
		return s.Social.ListComments(r.Context(), params)
	})
}

func DeleteCommentHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		p := pathvar.Vars(r)
		blog, err := positiveSocialID(p["id"])
		if err != nil {
			return nil, err
		}
		comment, err := positiveSocialID(p["commentId"])
		if err != nil {
			return nil, err
		}
		return s.Social.DeleteComment(r.Context(), &pb.CommentID{BlogId: blog, CommentId: comment})
	})
}
