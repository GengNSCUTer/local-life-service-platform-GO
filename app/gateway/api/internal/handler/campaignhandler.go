package handler

import (
	"encoding/json/v2"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/types"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type campaignEndpoint func(http.ResponseWriter, *http.Request, uint64, uint64) (any, error)

func campaignHandler(s *svc.ServiceContext, run campaignEndpoint) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		vars := pathvar.Vars(r)
		shop, shopErr := strconv.ParseUint(vars["id"], 10, 64)
		experiment, experimentErr := strconv.ParseUint(vars["experimentId"], 10, 64)
		if shopErr != nil || shop == 0 || experimentErr != nil || experiment == 0 || r.URL.RawQuery != "" {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid campaign request")
		}
		data, err := run(w, r, shop, experiment)
		if err == nil {
			return tradeResult{data: data}, nil
		}
		// Never relay a backend message, proof or failure payload.
		code := status.Code(err)
		switch code {
		case codes.OutOfRange:
			return tradeResult{code: http.StatusUnprocessableEntity, message: "活动数据超出试点范围。"}, nil
		case codes.FailedPrecondition:
			return tradeResult{}, status.Error(code, "campaign approval expired")
		case codes.Aborted:
			return tradeResult{}, status.Error(code, "campaign conflict or sales paused")
		case codes.InvalidArgument:
			return tradeResult{}, status.Error(code, "invalid campaign request")
		case codes.PermissionDenied:
			return tradeResult{}, status.Error(code, "campaign unavailable for this owner")
		default:
			return tradeResult{}, status.Error(code, "campaign unavailable")
		}
	})
}

func campaignBody(w http.ResponseWriter, r *http.Request, body any) bool {
	return json.UnmarshalRead(http.MaxBytesReader(w, r.Body, 4096), body, json.RejectUnknownMembers(true)) == nil
}

// Reject offsets and precision beyond milliseconds before time.Parse can
// normalize an offset or truncate a longer fractional component.
var campaignUTC = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,3})?Z$`)

func campaignForm(in types.CampaignFormInput, shop, experiment uint64) (growth.CampaignForm, error) {
	if !campaignUTC.MatchString(in.StartsAt) || !campaignUTC.MatchString(in.ClaimUntil) || !campaignUTC.MatchString(in.ObserveUntil) {
		return growth.CampaignForm{}, growth.ErrInvalidExperiment
	}
	start, startErr := time.Parse(time.RFC3339, in.StartsAt)
	claim, claimErr := time.Parse(time.RFC3339, in.ClaimUntil)
	end, endErr := time.Parse(time.RFC3339, in.ObserveUntil)
	if startErr != nil || claimErr != nil || endErr != nil {
		return growth.CampaignForm{}, growth.ErrInvalidExperiment
	}
	f := growth.CampaignForm{
		ShopID: in.ShopId, ExperimentID: in.ExperimentId, VoucherID: in.VoucherId, RuleVersion: in.RuleVersion, Segment: growth.Segment(in.Segment),
		StartsAt: start, ClaimUntil: claim, ObserveUntil: end, BudgetCents: in.BudgetCents, DiscountCents: in.DiscountCents, QuotaCount: in.QuotaCount,
	}
	if !codec.ValidCampaignForm(f, shop, experiment) {
		return growth.CampaignForm{}, growth.ErrInvalidExperiment
	}
	return f, nil
}

func GetCampaignRulesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return campaignHandler(s, func(_ http.ResponseWriter, r *http.Request, shop, experiment uint64) (any, error) {
		if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
			return nil, status.Error(codes.InvalidArgument, "unexpected campaign body")
		}
		out, err := s.Trade.GetCampaignRules(r.Context(), &pb.CampaignRulesRequest{ShopId: shop, ExperimentId: experiment})
		if err != nil {
			return nil, err
		}
		return codec.DecodeCampaignRules(out, shop, experiment)
	})
}

func DraftCampaignHandler(s *svc.ServiceContext) http.HandlerFunc {
	return campaignHandler(s, func(w http.ResponseWriter, r *http.Request, shop, experiment uint64) (any, error) {
		var in types.DraftCampaignRequest
		if !campaignBody(w, r, &in) || !codec.ValidCampaignDate(in.Date) {
			return nil, status.Error(codes.InvalidArgument, "invalid campaign date")
		}
		out, err := s.Trade.DraftCampaign(r.Context(), &pb.DraftCampaignRequest{ShopId: shop, ExperimentId: experiment, Date: in.Date})
		if err != nil {
			return nil, err
		}
		return codec.DecodeCampaignDraft(out, shop, experiment, in.Date)
	})
}

func PreviewCampaignHandler(s *svc.ServiceContext) http.HandlerFunc {
	return campaignHandler(s, func(w http.ResponseWriter, r *http.Request, shop, experiment uint64) (any, error) {
		var in types.PreviewCampaignRequest
		if !campaignBody(w, r, &in) || !seckill.ValidStaffRequestID(in.RequestId) {
			return nil, status.Error(codes.InvalidArgument, "invalid campaign preview")
		}
		form, err := campaignForm(in.Form, shop, experiment)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid campaign form")
		}
		out, err := s.Trade.PreviewCampaign(r.Context(), &pb.PreviewCampaignRequest{
			ShopId: shop, ExperimentId: experiment, RequestId: in.RequestId, Form: codec.EncodeCampaignForm(form),
		})
		if err != nil {
			return nil, err
		}
		return codec.DecodeCampaignPreview(out, in.RequestId, form)
	})
}

func PublishCampaignHandler(s *svc.ServiceContext) http.HandlerFunc {
	return campaignHandler(s, func(w http.ResponseWriter, r *http.Request, shop, experiment uint64) (any, error) {
		var in types.PublishCampaignRequest
		if !campaignBody(w, r, &in) || !seckill.ValidStaffRequestID(in.RequestId) || !in.Confirmed || !codec.ValidCampaignProof(in.ApprovalId, in.Digest) {
			return nil, status.Error(codes.InvalidArgument, "invalid campaign confirmation")
		}
		form, err := campaignForm(in.Form, shop, experiment)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid campaign form")
		}
		out, err := s.Trade.PublishCampaign(r.Context(), &pb.PublishCampaignRequest{
			ShopId: shop, ExperimentId: experiment, RequestId: in.RequestId, Form: codec.EncodeCampaignForm(form),
			ApprovalId: in.ApprovalId, Digest: in.Digest, Confirmed: in.Confirmed,
		})
		if err != nil {
			return nil, err
		}
		return codec.DecodeCampaignReceipt(out, in.RequestId, form)
	})
}
