package handler

import (
	"encoding/json/v2"
	"net/http"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantdesk"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type analysisFact struct {
	Key   string `json:"key"`
	Label string `json:"label"`
	Value int64  `json:"value"`
}

type analysisResponse struct {
	ShopID      uint64                       `json:"shopId"`
	Date        string                       `json:"date"`
	Cutoff      time.Time                    `json:"cutoff"`
	Simulated   bool                         `json:"simulated"`
	Source      string                       `json:"source"`
	Fallback    string                       `json:"fallback"`
	Summary     string                       `json:"summary"`
	Facts       []analysisFact               `json:"facts"`
	Suggestions []merchantinsight.Suggestion `json:"suggestions"`
}

func AnalyzeShopHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		shop, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		var body struct {
			Date string `json:"date"`
		}
		if err != nil || shop == 0 || r.URL.RawQuery != "" || r.URL.ForceQuery ||
			json.UnmarshalRead(http.MaxBytesReader(w, r.Body, 256), &body, json.RejectUnknownMembers(true)) != nil {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid shop analysis request")
		}
		date, err := time.Parse(time.DateOnly, body.Date)
		if err != nil || date.Year() < 1000 {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid analysis date")
		}
		out, err := s.Trade.AnalyzeShop(r.Context(), &tradepb.MerchantDailyRequest{ShopId: shop, Date: body.Date})
		if status.Code(err) == codes.OutOfRange {
			return tradeResult{code: http.StatusUnprocessableEntity, message: "单店数据超出试点范围，请线下核账。"}, nil
		}
		if err != nil {
			return tradeResult{}, err
		}
		d, err := codec.DecodeShopAnalysis(out)
		if err != nil || d.ShopID != shop || d.Date != body.Date {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid analysis response")
		}
		data := analysisResponse{ShopID: d.ShopID, Date: d.Date, Cutoff: d.Cutoff, Simulated: d.Simulated,
			Source: d.Report.Source, Fallback: d.Report.Fallback, Summary: merchantinsight.Summary(d.Report),
			Facts: labeledFacts(d.Report.Facts), Suggestions: d.Report.Suggestions}
		return tradeResult{data: data}, nil
	})
}

func labeledFacts(facts []merchantinsight.Fact) []analysisFact {
	out := make([]analysisFact, 0, len(facts))
	for _, f := range facts {
		out = append(out, analysisFact{Key: f.Key, Label: merchantinsight.Label(f.Key), Value: f.Value})
	}
	return out
}

func MerchantAssistantHandler(_ *svc.ServiceContext) http.HandlerFunc {
	return merchantdesk.Handler()
}

type analysisHistoryDay struct {
	Date     string         `json:"date"`
	Fallback string         `json:"fallback"`
	Facts    []analysisFact `json:"facts"`
}

type analysisHistoryResponse struct {
	ShopID    uint64               `json:"shopId"`
	Date      string               `json:"date"`
	Cutoff    time.Time            `json:"cutoff"`
	Simulated bool                 `json:"simulated"`
	Days      []analysisHistoryDay `json:"days"`
}

func GetShopAnalysisHistoryHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		in, err := merchantDailyRequest(r)
		if err != nil {
			return tradeResult{}, err
		}
		if _, err := seckill.AnalysisDates(in.Date); err != nil {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid history date")
		}
		out, err := s.Trade.GetShopAnalysisHistory(r.Context(), in)
		if status.Code(err) == codes.OutOfRange {
			return tradeResult{code: http.StatusUnprocessableEntity, message: "单店数据超出试点范围，请线下核账。"}, nil
		}
		if err != nil {
			return tradeResult{}, err
		}
		h, err := codec.DecodeShopAnalysisHistory(out)
		if err != nil || h.ShopID != in.ShopId || h.Date != in.Date {
			return tradeResult{}, status.Error(codes.Unavailable, "invalid analysis history")
		}
		data := analysisHistoryResponse{ShopID: h.ShopID, Date: h.Date, Cutoff: h.Cutoff, Simulated: h.Simulated}
		for _, d := range h.Days {
			data.Days = append(data.Days, analysisHistoryDay{Date: d.Date, Fallback: d.Fallback, Facts: labeledFacts(d.Facts)})
		}
		return tradeResult{data: data}, nil
	})
}
