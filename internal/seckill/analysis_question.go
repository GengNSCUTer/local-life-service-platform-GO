package seckill

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic/quota"
)

var ErrQuestionUnavailable = errors.New("question interpretation unavailable")

// Only the owner and quota checks see the actor and shop. Never fetch a
// dashboard, hold a transaction, or propagate RPC metadata to the interpreter.
func (s *Service) InterpretShopQuestion(ctx context.Context, actorID, shopID uint64, q merchantinsight.Question, interpreter merchantinsight.Interpreter) (merchantinsight.Intent, error) {
	var empty merchantinsight.Intent
	if !s.growthEnabled || interpreter == nil {
		return empty, ErrQuestionUnavailable
	}
	if actorID == 0 {
		return empty, ErrRedemptionForbidden
	}
	if shopID == 0 || !merchantinsight.ValidQuestion(q) {
		return empty, ErrRedemptionInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	db := s.db.WithContext(ctx)
	version, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return empty, err
	}
	retry, err := quota.Take(ctx, s.redis, "merchant_question_owner", strconv.FormatUint(actorID, 10), 6)
	if err != nil {
		return empty, ErrQuestionUnavailable
	}
	if retry > 0 {
		return empty, merchantinsight.ErrRateLimited
	}
	deadline, _ := ctx.Deadline()
	call, stop := context.WithDeadline(context.Background(), deadline.Add(-time.Second))
	defer stop()
	detach := context.AfterFunc(ctx, stop)
	defer detach()
	if ctx.Err() != nil || call.Err() != nil {
		return empty, ErrQuestionUnavailable
	}
	result, callErr := interpretQuestion(call, interpreter, q)
	expired := call.Err() != nil
	current, err := dailyOwner(db, actorID, shopID)
	if err != nil {
		return empty, err
	}
	if current != version {
		return empty, ErrRedemptionForbidden
	}
	if errors.Is(callErr, merchantinsight.ErrRateLimited) {
		return empty, merchantinsight.ErrRateLimited
	}
	if expired || callErr != nil || !merchantinsight.ValidIntent(result) {
		return empty, ErrQuestionUnavailable
	}
	return result, nil
}

// go-zero's recovery interceptor logs the panic value. A provider may include
// input or credentials there, so convert provider panics before unwinding.
func interpretQuestion(ctx context.Context, interpreter merchantinsight.Interpreter, q merchantinsight.Question) (intent merchantinsight.Intent, err error) {
	defer func() {
		if recover() != nil {
			intent, err = merchantinsight.Intent{}, ErrQuestionUnavailable
		}
	}()
	return interpreter.Interpret(ctx, q)
}
