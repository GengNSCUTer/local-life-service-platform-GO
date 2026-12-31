package handler

import (
	"encoding/json/v2"
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func CreateReviewHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id := pathvar.Vars(r)["id"]
		keys := r.Header.Values("Idempotency-Key")
		var body struct {
			Stars   int     `json:"stars"`
			Comment *string `json:"comment"`
		}
		// An omitted comment is empty. Reject explicit null, duplicate keys and unknown fields.
		body.Comment = new(string)
		if !seckill.ValidOrderID(id) || len(keys) != 1 || r.URL.RawQuery != "" ||
			json.UnmarshalRead(http.MaxBytesReader(w, r.Body, 4096), &body, json.RejectUnknownMembers(true)) != nil ||
			body.Comment == nil || !seckill.ValidReview(body.Stars, *body.Comment, keys[0]) {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid review request")
		}
		out, err := s.Trade.CreateReview(r.Context(), &tradepb.CreateReviewRequest{
			OrderId: id, Stars: int32(body.Stars), Comment: *body.Comment, RequestId: keys[0],
		})
		if err != nil {
			return tradeResult{}, err
		}
		if out.GetOrderId() != id || !out.CreatedAt.IsValid() || int(out.Stars) != body.Stars || out.Comment != *body.Comment {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid review response")
		}
		return tradeResult{data: seckill.Review{OrderID: out.OrderId, Stars: int(out.Stars), Comment: out.Comment, CreatedAt: out.CreatedAt.AsTime()}}, nil
	})
}

func RecordExposureHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		keys := r.Header.Values("Idempotency-Key")
		if err != nil || id == 0 || r.ContentLength != 0 || r.URL.RawQuery != "" || len(keys) != 1 || !seckill.ValidStaffRequestID(keys[0]) {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid exposure request")
		}
		out, err := s.Trade.RecordExposure(r.Context(), &tradepb.RecordExposureRequest{VoucherId: id, RequestId: keys[0]})
		if err != nil {
			return tradeResult{}, err
		}
		if out.GetVoucherId() != id || !out.OccurredAt.IsValid() {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid exposure response")
		}
		return tradeResult{data: seckill.Exposure{VoucherID: out.VoucherId, OccurredAt: out.OccurredAt.AsTime()}}, nil
	})
}

func GetShopDashboardHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		in, err := merchantDailyRequest(r)
		if err != nil {
			return tradeResult{}, err
		}
		out, err := s.Trade.GetShopDashboard(r.Context(), in)
		if status.Code(err) == codes.OutOfRange {
			return tradeResult{code: http.StatusUnprocessableEntity, message: "单店数据超出试点范围，请线下核账。"}, nil
		}
		if err != nil {
			return tradeResult{}, err
		}
		dashboard, err := codec.DecodeShopDashboard(out)
		if err != nil || dashboard.ShopID != in.ShopId || dashboard.Date != in.Date {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid dashboard response")
		}
		return tradeResult{data: dashboard}, nil
	})
}
