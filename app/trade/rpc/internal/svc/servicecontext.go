package svc

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

type ServiceContext struct {
	*app.TradeAPI
	Shop                shop.Shop
	CallerToken         string
	AdminID             uint64
	UserLimit           int
	AnalysisEnabled     bool
	AnalysisReviewer    merchantinsight.Reviewer
	QuestionInterpreter merchantinsight.Interpreter
}
