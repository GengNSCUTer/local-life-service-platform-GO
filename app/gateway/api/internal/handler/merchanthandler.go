package handler

import (
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func GrantMerchantStaffHandler(s *svc.ServiceContext) http.HandlerFunc {
	return staffHandler(s, true)
}

func RevokeMerchantStaffHandler(s *svc.ServiceContext) http.HandlerFunc {
	return staffHandler(s, false)
}

func staffHandler(s *svc.ServiceContext, active bool) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		vars := pathvar.Vars(r)
		shop, shopErr := strconv.ParseUint(vars["id"], 10, 64)
		user, userErr := strconv.ParseUint(vars["uid"], 10, 64)
		keys := r.Header.Values("Idempotency-Key")
		if shopErr != nil || shop == 0 || userErr != nil || user == 0 || r.ContentLength != 0 || r.URL.RawQuery != "" ||
			len(keys) != 1 || !seckill.ValidStaffRequestID(keys[0]) {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid merchant staff request")
		}
		change := s.Trade.RevokeMerchantStaff
		if active {
			change = s.Trade.GrantMerchantStaff
		}
		out, err := change(r.Context(), &tradepb.MerchantStaffRequest{ShopId: shop, UserId: user, RequestId: keys[0]})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: seckill.StaffAuthorization{
			ShopID: out.ShopId, UserID: out.UserId, RequestID: out.RequestId,
			Active: out.Active, Version: out.Version, Result: out.Result,
		}}, nil
	})
}

func merchantDailyRequest(r *http.Request) (*tradepb.MerchantDailyRequest, error) {
	shop, shopErr := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
	query, queryErr := url.ParseQuery(r.URL.RawQuery)
	date, dateErr := time.Parse(time.DateOnly, query.Get("date"))
	if shopErr != nil || shop == 0 || r.ContentLength != 0 || queryErr != nil || len(query) != 1 ||
		len(query["date"]) != 1 || dateErr != nil || date.Year() < 1000 {
		return nil, status.Error(codes.InvalidArgument, "invalid daily report request")
	}
	return &tradepb.MerchantDailyRequest{ShopId: shop, Date: query.Get("date")}, nil
}

func GetMerchantDailyReportHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		in, err := merchantDailyRequest(r)
		if err != nil {
			return tradeResult{}, err
		}
		out, err := s.Trade.GetMerchantDailyReport(r.Context(), in)
		if status.Code(err) == codes.OutOfRange {
			return tradeResult{
				code:    http.StatusUnprocessableEntity,
				message: "单店历史支付尝试超过 2000 次、分录超过 6000 条或金额超出试点范围，请线下核账。",
			}, nil
		}
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: codec.DecodeDailyReport(out)}, nil
	})
}
