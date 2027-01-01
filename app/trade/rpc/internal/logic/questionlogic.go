package logic

import (
	"context"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NewInterpretShopQuestionLogic(ctx context.Context, s *svc.ServiceContext) *TradeLogic {
	return &TradeLogic{ctx, s}
}

func (l *TradeLogic) InterpretShopQuestion(in *pb.ShopQuestionRequest) (*pb.ShopQuestionIntent, error) {
	actor := l.userID()
	if actor == 0 {
		return nil, status.Error(codes.Unauthenticated, "valid session required")
	}
	invalid := status.Error(codes.InvalidArgument, "invalid merchant question")
	if in.GetShopId() == 0 || len(in.ProtoReflect().GetUnknown()) != 0 {
		return nil, invalid
	}
	q := merchantinsight.Question{Question: in.Question}
	if in.Previous != nil {
		prev, ok := codec.DecodeIntent(in.Previous)
		if !ok {
			return nil, invalid
		}
		q.Previous = &prev
	}
	if !merchantinsight.ValidQuestion(q) {
		return nil, invalid
	}
	if !l.services.AnalysisEnabled || l.services.QuestionInterpreter == nil {
		return nil, status.Error(codes.Unavailable, "question interpretation disabled")
	}
	intent, err := l.services.Orders.InterpretShopQuestion(l.ctx, actor, in.ShopId, q, l.services.QuestionInterpreter)
	if errors.Is(err, merchantinsight.ErrRateLimited) {
		return nil, status.Error(codes.ResourceExhausted, "question limit reached")
	}
	if err != nil {
		return nil, redemptionError(err)
	}
	return codec.EncodeIntent(intent), nil
}
