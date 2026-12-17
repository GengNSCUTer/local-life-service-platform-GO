package handler

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/router"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type messageSession struct{}

func (messageSession) DialHook(next redis.DialHook) redis.DialHook { return next }
func (messageSession) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (messageSession) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		cmd.(*redis.Cmd).SetVal([]any{"42", "reader", ""})
		return nil
	}
}

func TestMessageRoutes(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(messageSession{})
	var called string
	var input proto.Message
	var data string
	conn, err := grpc.NewClient("passthrough:///social", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(ctx)
		if ids := md.Get(auth.UserIDMetadata); len(ids) != 1 || ids[0] != "42" {
			t.Fatalf("unexpected viewer %v", ids)
		}
		called, input = method, req.(proto.Message)
		if data == "" {
			failure, err := status.New(codes.NotFound, "message not found").WithDetails(&pb.Failure{HttpStatus: 404})
			if err != nil {
				t.Fatal(err)
			}
			return failure.Err()
		}
		reply.(*pb.Payload).JsonData = []byte(data)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var cfg rest.RestConf
	cfg.Name = "message-routes"
	cfg.Log.Mode = "console"
	cfg.Log.Encoding = "plain"
	server, err := rest.NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Stop()
	RegisterHandlers(server, &svc.ServiceContext{Cache: cache, Social: pb.NewSocialClient(conn)})
	routes := router.NewRouter()
	for _, route := range server.Routes() {
		if err := routes.Handle(route.Method, route.Path, route.Handler); err != nil {
			t.Fatal(route.Path, err)
		}
	}
	request := func(method, path string, login bool, want int) string {
		t.Helper()
		called, input = "", nil
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set(auth.UserIDMetadata, "17")
		if login {
			req.Header.Set("Authorization", "Bearer test")
		}
		w := httptest.NewRecorder()
		routes.ServeHTTP(w, req)
		var body struct {
			Success  bool
			Data     json.RawMessage
			ErrorMsg string
		}
		if w.Code != want || json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Success != (want == 200) || (want != 200 && body.ErrorMsg == "") {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		if (want == 400 || want == 401) && called != "" {
			t.Fatal("unexpected RPC", called)
		}
		return string(body.Data)
	}
	for _, tc := range []struct {
		method, path, rpc string
		in                proto.Message
		out               string
	}{
		{"GET", "/messages?cursor=abc_1&viewer=7", pb.Social_Messages_FullMethodName, &pb.MessagesRequest{Cursor: "abc_1"}, `{"list":[],"nextCursor":""}`},
		{"GET", "/messages/unread", pb.Social_UnreadMessages_FullMethodName, &pb.Empty{}, "0"},
		{"PUT", "/messages/18446744073709551615/read", pb.Social_MarkMessageRead_FullMethodName, &pb.ID{Id: ^uint64(0)}, "true"},
		{"PUT", "/follow/special/7/true", pb.Social_SetSpecialFollow_FullMethodName, &pb.SpecialFollowRequest{AuthorId: 7, Enabled: true}, "true"},
		{"PUT", "/follow/special/7/false", pb.Social_SetSpecialFollow_FullMethodName, &pb.SpecialFollowRequest{AuthorId: 7}, "true"},
		{"PUT", "/follow/7/true", pb.Social_Follow_FullMethodName, &pb.FollowRequest{UserId: 7, Followed: true}, "true"},
		{"GET", "/blog/of/follow/updates", pb.Social_FeedUpdates_FullMethodName, &pb.Empty{}, `{"latestId":9007199254740993,"hasUpdates":true}`},
		{"PUT", "/blog/of/follow/seen/8", pb.Social_MarkFeedSeen_FullMethodName, &pb.ID{Id: 8}, "true"},
		{"GET", "/blog/notifications", pb.Social_Notifications_FullMethodName, &pb.Empty{}, "[]"},
	} {
		data = tc.out
		request(tc.method, tc.path, false, 401)
		if got := request(tc.method, tc.path, true, 200); got != tc.out || called != tc.rpc || !proto.Equal(tc.in, input) {
			t.Errorf("%s: %s %v => %s", tc.path, called, input, got)
		}
	}
	for _, path := range []string{"/messages/0/read", "/messages/18446744073709551616/read", "/blog/of/follow/seen/-1", "/follow/special/1/1", "/follow/special/0/true"} {
		request("PUT", path, true, 400)
	}
	request("GET", "/messages?cursor=x&cursor=y", true, 400)
	data = ""
	request("PUT", "/messages/88/read", true, 404)
}
