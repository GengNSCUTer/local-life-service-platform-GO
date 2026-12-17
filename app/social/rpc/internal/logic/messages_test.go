package logic

import (
	"testing"

	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestMessageRPCValidation(t *testing.T) {
	l := &SocialLogic{service: &social.Service{}}
	for _, ids := range [][]string{nil, {"0"}, {"42", "43"}, {"18446744073709551616"}} {
		l.ctx = metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		for _, call := range []func() (*pb.Payload, error){
			func() (*pb.Payload, error) { return l.Messages(&pb.MessagesRequest{}) },
			func() (*pb.Payload, error) { return l.UnreadMessages(&pb.Empty{}) },
			func() (*pb.Payload, error) { return l.FeedUpdates(&pb.Empty{}) },
			func() (*pb.Payload, error) { return l.MarkFeedSeen(&pb.ID{Id: 1}) },
			func() (*pb.Payload, error) { return l.MarkMessageRead(&pb.ID{Id: 1}) },
			func() (*pb.Payload, error) { return l.SetSpecialFollow(&pb.SpecialFollowRequest{AuthorId: 1}) },
			func() (*pb.Payload, error) { return l.Notifications(&pb.Empty{}) },
		} {
			if _, err := call(); status.Code(err) != codes.Unauthenticated {
				t.Fatalf("viewer %v: %v", ids, err)
			}
		}
	}
	l.ctx = metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	check := func(_ *pb.Payload, err error) {
		t.Helper()
		st := status.Convert(err)
		if st.Code() != codes.InvalidArgument || len(st.Details()) != 1 || st.Details()[0].(*pb.Failure).HttpStatus != 400 {
			t.Fatalf("expected HTTP 400 failure, got %v", err)
		}
	}
	check(l.Messages(&pb.MessagesRequest{Cursor: "bad"}))
	check(l.MarkMessageRead(&pb.ID{}))
	check(l.MarkFeedSeen(&pb.ID{}))
	check(l.SetSpecialFollow(&pb.SpecialFollowRequest{}))
	check(l.SetSpecialFollow(&pb.SpecialFollowRequest{AuthorId: 42, Enabled: true}))
}
