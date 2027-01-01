package codec

import (
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func EncodeShopAnalysis(d seckill.ShopAnalysis) *tradepb.ShopAnalysis {
	out := &tradepb.ShopAnalysis{ShopId: d.ShopID, Date: d.Date, Cutoff: timestamppb.New(d.Cutoff), Simulated: d.Simulated, Source: d.Report.Source, Fallback: d.Report.Fallback}
	for _, f := range d.Report.Facts {
		out.Facts = append(out.Facts, &tradepb.AnalysisFact{Key: f.Key, Value: &f.Value})
	}
	for _, s := range d.Report.Suggestions {
		out.Suggestions = append(out.Suggestions, &tradepb.AnalysisSuggestion{Key: s.Key, Question: s.Question})
	}
	return out
}

var errAnalysis = errors.New("invalid shop analysis")

func DecodeShopAnalysis(in *tradepb.ShopAnalysis) (seckill.ShopAnalysis, error) {
	if !in.GetCutoff().IsValid() || len(in.Facts) > 8 || len(in.Suggestions) > 3 ||
		len(in.ProtoReflect().GetUnknown()) != 0 || len(in.Cutoff.ProtoReflect().GetUnknown()) != 0 {
		return seckill.ShopAnalysis{}, errAnalysis
	}
	r := merchantinsight.Report{Source: in.Source, Fallback: in.Fallback, Suggestions: []merchantinsight.Suggestion{}}
	for _, f := range in.Facts {
		if f == nil || f.Value == nil || len(f.ProtoReflect().GetUnknown()) != 0 {
			return seckill.ShopAnalysis{}, errAnalysis
		}
		r.Facts = append(r.Facts, merchantinsight.Fact{Key: f.Key, Value: *f.Value})
	}
	for _, s := range in.Suggestions {
		if s == nil || len(s.ProtoReflect().GetUnknown()) != 0 {
			return seckill.ShopAnalysis{}, errAnalysis
		}
		r.Suggestions = append(r.Suggestions, merchantinsight.Suggestion{Key: s.Key, Question: s.Question})
	}
	a := seckill.ShopAnalysis{ShopID: in.ShopId, Date: in.Date, Cutoff: in.Cutoff.AsTime(), Simulated: in.Simulated, Report: r}
	if !a.Valid() {
		return seckill.ShopAnalysis{}, errAnalysis
	}
	return a, nil
}

func EncodeShopAnalysisHistory(h seckill.ShopAnalysisHistory) *tradepb.ShopAnalysisHistory {
	out := &tradepb.ShopAnalysisHistory{ShopId: h.ShopID, Date: h.Date, Cutoff: timestamppb.New(h.Cutoff), Simulated: h.Simulated}
	for _, d := range h.Days {
		day := &tradepb.ShopAnalysisDay{Date: d.Date, Fallback: d.Fallback}
		for _, f := range d.Facts {
			day.Facts = append(day.Facts, &tradepb.AnalysisFact{Key: f.Key, Value: &f.Value})
		}
		out.Days = append(out.Days, day)
	}
	return out
}

func DecodeShopAnalysisHistory(in *tradepb.ShopAnalysisHistory) (seckill.ShopAnalysisHistory, error) {
	if !in.GetCutoff().IsValid() || len(in.ProtoReflect().GetUnknown()) != 0 || len(in.Cutoff.ProtoReflect().GetUnknown()) != 0 || len(in.Days) != 8 {
		return seckill.ShopAnalysisHistory{}, errAnalysis
	}
	h := seckill.ShopAnalysisHistory{ShopID: in.ShopId, Date: in.Date, Cutoff: in.Cutoff.AsTime(), Simulated: in.Simulated}
	for _, d := range in.Days {
		if d == nil || len(d.ProtoReflect().GetUnknown()) != 0 || len(d.Facts) > 8 {
			return seckill.ShopAnalysisHistory{}, errAnalysis
		}
		day := seckill.ShopAnalysisDay{Date: d.Date, Fallback: d.Fallback}
		for _, f := range d.Facts {
			if f == nil || f.Value == nil || len(f.ProtoReflect().GetUnknown()) != 0 {
				return seckill.ShopAnalysisHistory{}, errAnalysis
			}
			day.Facts = append(day.Facts, merchantinsight.Fact{Key: f.Key, Value: *f.Value})
		}
		h.Days = append(h.Days, day)
	}
	if !h.Valid() {
		return seckill.ShopAnalysisHistory{}, errAnalysis
	}
	return h, nil
}
