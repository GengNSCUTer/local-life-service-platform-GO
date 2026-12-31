package handler

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/types"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func ClaimOfferHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		var body types.ClaimOfferRequest
		if err != nil || id == 0 || r.URL.RawQuery != "" ||
			json.UnmarshalRead(http.MaxBytesReader(w, r.Body, 4096), &body, json.RejectUnknownMembers(true)) != nil ||
			body.VoucherId == 0 || body.RuleVersion == 0 {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid offer request")
		}
		out, err := s.Trade.ClaimOffer(r.Context(), &tradepb.ClaimOfferRequest{
			ExperimentId: id, VoucherId: body.VoucherId, RuleVersion: body.RuleVersion,
		})
		if err != nil {
			return tradeResult{}, err
		}
		if out.GetExperimentId() != id || out.VoucherId != body.VoucherId || out.RuleVersion != body.RuleVersion ||
			!growth.ValidOffer(out.OfferId, out.RuleVersion) || !out.ExpiresAt.IsValid() ||
			out.DiscountCents != growth.DiscountCents || out.OriginalCents <= out.DiscountCents ||
			out.PayableCents != out.OriginalCents-out.DiscountCents {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid offer response")
		}
		return tradeResult{data: growth.Offer{
			OfferID: out.OfferId, ExperimentID: id, VoucherID: out.VoucherId, RuleVersion: out.RuleVersion,
			OriginalCents: out.OriginalCents, DiscountCents: out.DiscountCents, PayableCents: out.PayableCents,
			ExpiresAt: out.ExpiresAt.AsTime(),
		}}, nil
	})
}

func submitSeckill(s *svc.ServiceContext, w http.ResponseWriter, r *http.Request) (*tradepb.Submission, error) {
	rawID := pathvar.Vars(r)["id"]
	if r.URL.RawQuery != "" {
		return nil, status.Error(codes.InvalidArgument, "unexpected purchase query")
	}
	var raw []byte
	if r.Body != http.NoBody {
		var err error
		raw, err = io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid purchase request")
		}
	}
	// Only zero bytes select the original price. A malformed offer, even an
	// empty JSON object, must never be retried as a full-price purchase.
	if len(raw) == 0 && r.ContentLength <= 0 {
		return s.Trade.Submit(r.Context(), &tradepb.SubmitRequest{VoucherId: rawID})
	}
	id, err := strconv.ParseUint(rawID, 10, 64)
	var body types.SubmitSeckillRequest
	if err != nil || id == 0 || json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)) != nil ||
		!growth.ValidOffer(body.OfferId, body.RuleVersion) {
		return nil, status.Error(codes.InvalidArgument, "invalid offer request")
	}
	return s.Trade.SubmitWithOffer(r.Context(), &tradepb.SubmitWithOfferRequest{
		VoucherId: id, OfferId: body.OfferId, RuleVersion: body.RuleVersion,
	})
}

func GetExperimentReportHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		vars := pathvar.Vars(r)
		shop, shopErr := strconv.ParseUint(vars["id"], 10, 64)
		experiment, experimentErr := strconv.ParseUint(vars["experimentId"], 10, 64)
		if shopErr != nil || shop == 0 || experimentErr != nil || experiment == 0 ||
			r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.URL.RawQuery != "" {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid experiment report request")
		}
		out, err := s.Trade.GetExperimentReport(r.Context(), &tradepb.ExperimentReportRequest{
			ShopId: shop, ExperimentId: experiment,
		})
		if status.Code(err) == codes.OutOfRange {
			return tradeResult{code: http.StatusUnprocessableEntity, message: "单店实验数据超出试点范围，请线下核账。"}, nil
		}
		if err != nil {
			return tradeResult{}, err
		}
		report, err := codec.DecodeExperimentReport(out)
		if err != nil || report.ShopID != shop || report.ExperimentID != experiment {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid experiment report response")
		}
		return tradeResult{data: report}, nil
	})
}
