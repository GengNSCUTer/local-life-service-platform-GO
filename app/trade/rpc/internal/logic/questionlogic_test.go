package logic

import (
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestShopQuestionRPCGuards(t *testing.T) {
	const question = "最近三天净收款趋势如何？"
	valid := &pb.ShopQuestionRequest{ShopId: 7, Question: question}
	services := &svc.ServiceContext{AnalysisEnabled: true}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "43"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		want := codes.Unauthenticated
		if len(ids) == 1 && ids[0] == "42" {
			want = codes.Unavailable
		}
		if out, err := NewInterpretShopQuestionLogic(ctx, services).InterpretShopQuestion(valid); out != nil || status.Code(err) != want || strings.Contains(err.Error(), question) {
			t.Fatal("question switch or identity bypassed")
		}
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	logic := NewInterpretShopQuestionLogic(ctx, services)
	prev := &pb.ShopQuestionIntent{Metric: "net_cents", Operation: "trend", Period: "last3"}
	valid.ProtoReflect().SetUnknown([]byte{0x78, 1})
	prev.ProtoReflect().SetUnknown([]byte{0x78, 1})
	for _, bad := range []*pb.ShopQuestionRequest{nil, valid, {Question: question}, {ShopId: 7, Question: "给我手机号和订单明细"}, {ShopId: 7, Question: question, Previous: prev}, {ShopId: 7, Question: question, Previous: &pb.ShopQuestionIntent{}}} {
		if _, err := logic.InterpretShopQuestion(bad); status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), question) || strings.Contains(err.Error(), "手机") {
			t.Fatal("bad RPC input accepted")
		}
	}
}
