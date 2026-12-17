package handler

import (
	"net/http"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/zeromicro/go-zero/rest/pathvar"
)

func MessagesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		cursor, err := social.MessageCursor(r.URL.RawQuery)
		if err != nil {
			return nil, err
		}
		return s.Social.Messages(r.Context(), &pb.MessagesRequest{Cursor: cursor})
	})
}

func UnreadMessagesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		return s.Social.UnreadMessages(r.Context(), &pb.Empty{})
	})
}

func MarkMessageReadHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		return s.Social.MarkMessageRead(r.Context(), &pb.ID{Id: id})
	})
}

func SetSpecialFollowHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		p := pathvar.Vars(r)
		id, err := positiveSocialID(p["id"])
		if err != nil {
			return nil, err
		}
		if p["enabled"] != "true" && p["enabled"] != "false" {
			return nil, invalidSocial("enabled must be true or false")
		}
		return s.Social.SetSpecialFollow(r.Context(), &pb.SpecialFollowRequest{AuthorId: id, Enabled: p["enabled"] == "true"})
	})
}

func FeedUpdatesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		return s.Social.FeedUpdates(r.Context(), &pb.Empty{})
	})
}

func MarkFeedSeenHandler(s *svc.ServiceContext) http.HandlerFunc {
	return withSocial(s, socialMember, http.StatusOK, func(_ http.ResponseWriter, r *http.Request) (*pb.Payload, error) {
		id, err := positiveSocialID(pathvar.Vars(r)["id"])
		if err != nil {
			return nil, err
		}
		return s.Social.MarkFeedSeen(r.Context(), &pb.ID{Id: id})
	})
}
