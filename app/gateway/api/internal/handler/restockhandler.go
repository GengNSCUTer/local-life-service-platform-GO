package handler

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/trade"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func SubscribeRestockHandler(s *svc.ServiceContext) http.HandlerFunc {
	return restockSubscriptionHandler(s, trade.Trade.SubscribeRestock)
}

func UnsubscribeRestockHandler(s *svc.ServiceContext) http.HandlerFunc {
	return restockSubscriptionHandler(s, trade.Trade.UnsubscribeRestock)
}

func GetRestockSubscriptionHandler(s *svc.ServiceContext) http.HandlerFunc {
	return restockSubscriptionHandler(s, trade.Trade.GetRestockSubscription)
}

func restockID(r *http.Request) (uint64, error) {
	id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
	if err != nil || id == 0 || r.ContentLength != 0 || r.URL.RawQuery != "" {
		return 0, status.Error(codes.InvalidArgument, "invalid restock request")
	}
	return id, nil
}

type restockSubscriptionRPC func(trade.Trade, context.Context, *tradepb.VoucherID, ...grpc.CallOption) (*tradepb.RestockSubscription, error)

func restockSubscriptionHandler(s *svc.ServiceContext, call restockSubscriptionRPC) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := restockID(r)
		if err != nil {
			return tradeResult{}, err
		}
		row, err := call(s.Trade, r.Context(), &tradepb.VoucherID{Id: id})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: seckill.RestockSubscription{
			VoucherID: row.VoucherId, Active: row.Active, Version: row.Version,
		}}, nil
	})
}

func ListRestockAlertsHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		if r.ContentLength != 0 {
			return tradeResult{}, status.Error(codes.InvalidArgument, "unexpected request body")
		}
		var before uint64
		if r.URL.RawQuery != "" {
			q, err := url.ParseQuery(r.URL.RawQuery)
			if err != nil || len(q) != 1 || len(q["beforeId"]) != 1 {
				return tradeResult{}, status.Error(codes.InvalidArgument, "expected only beforeId")
			}
			before, err = strconv.ParseUint(q.Get("beforeId"), 10, 64)
			if err != nil {
				return tradeResult{}, status.Error(codes.InvalidArgument, "invalid beforeId")
			}
		}
		out, err := s.Trade.ListRestockAlerts(r.Context(), &tradepb.RestockAlertListRequest{BeforeId: before})
		if err != nil {
			return tradeResult{}, err
		}
		page := seckill.RestockAlertPage{
			Alerts: make([]seckill.RestockAlert, 0, len(out.Alerts)), NextBeforeID: out.NextBeforeId,
		}
		for _, alert := range out.Alerts {
			page.Alerts = append(page.Alerts, codec.DecodeRestockAlert(alert))
		}
		return tradeResult{data: page}, nil
	})
}

func ClickRestockAlertHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := restockID(r)
		if err != nil {
			return tradeResult{}, err
		}
		out, err := s.Trade.ClickRestockAlert(r.Context(), &tradepb.RestockAlertID{Id: id})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: codec.DecodeRestockAlert(out)}, nil
	})
}
