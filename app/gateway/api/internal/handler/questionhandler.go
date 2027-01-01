package handler

import (
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func InterpretShopQuestionHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		shop, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		invalid := status.Error(codes.InvalidArgument, "invalid merchant question")
		if err != nil || shop == 0 || r.URL.RawQuery != "" || r.URL.ForceQuery {
			return tradeResult{}, invalid
		}
		q, err := merchantinsight.DecodeQuestion(http.MaxBytesReader(w, r.Body, 2048))
		if err != nil {
			return tradeResult{}, invalid
		}
		in := &pb.ShopQuestionRequest{ShopId: shop, Question: q.Question}
		if q.Previous != nil {
			in.Previous = codec.EncodeIntent(*q.Previous)
		}
		out, err := s.Trade.InterpretShopQuestion(r.Context(), in)
		if err != nil {
			// Never echo RPC details, including errors from a mismatched server.
			switch status.Code(err) {
			case codes.InvalidArgument:
				return tradeResult{}, invalid
			case codes.PermissionDenied:
				return tradeResult{}, status.Error(codes.PermissionDenied, "shop owner required")
			case codes.Unauthenticated:
				return tradeResult{}, status.Error(codes.Unauthenticated, "valid session required")
			case codes.ResourceExhausted:
				return tradeResult{}, status.Error(codes.ResourceExhausted, "question limit reached")
			default:
				return tradeResult{}, status.Error(codes.Unavailable, "question interpretation unavailable")
			}
		}
		intent, ok := codec.DecodeIntent(out)
		if !ok {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid question response")
		}
		return tradeResult{data: intent}, nil
	})
}
