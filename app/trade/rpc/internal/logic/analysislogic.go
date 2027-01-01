package logic

import (
	"context"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewAnalyzeShopLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func NewGetShopAnalysisHistoryLogic(ctx context.Context, svc *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, svc}
}

func (l *TradeLogic) analysisActor(in *tradepb.MerchantDailyRequest) (uint64, error) {
	actor := l.userID()
	if actor == 0 {
		return 0, status.Error(codes.Unauthenticated, "valid session required")
	}
	date, err := time.Parse(time.DateOnly, in.GetDate())
	if in.GetShopId() == 0 || err != nil || date.Year() < 1000 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid analysis request")
	}
	if !l.services.AnalysisEnabled {
		return 0, status.Error(codes.Unavailable, "shop analysis unavailable")
	}
	return actor, nil
}

func (l *TradeLogic) AnalyzeShop(in *tradepb.MerchantDailyRequest) (*tradepb.ShopAnalysis, error) {
	actor, err := l.analysisActor(in)
	if err != nil {
		return nil, err
	}
	row, err := l.services.Orders.AnalyzeShop(l.ctx, actor, in.ShopId, in.Date, l.services.AnalysisReviewer)
	if err != nil {
		return nil, dailyReportError(err)
	}
	if !row.Valid() {
		return nil, status.Error(codes.Unavailable, "invalid shop analysis")
	}
	return codec.EncodeShopAnalysis(row), nil
}

func (l *TradeLogic) GetShopAnalysisHistory(in *tradepb.MerchantDailyRequest) (*tradepb.ShopAnalysisHistory, error) {
	actor, err := l.analysisActor(in)
	if err != nil {
		return nil, err
	}
	if _, err := seckill.AnalysisDates(in.Date); err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid analysis history date")
	}
	row, err := l.services.Orders.GetShopAnalysisHistory(l.ctx, actor, in.ShopId, in.Date)
	if err != nil {
		return nil, dailyReportError(err)
	}
	if !row.Valid() {
		return nil, status.Error(codes.Unavailable, "invalid analysis history")
	}
	return codec.EncodeShopAnalysisHistory(row), nil
}
