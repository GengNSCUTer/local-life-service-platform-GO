package logic

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/traffic"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const sampleOffer = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"

func TestExperimentRPCIdentityAndDisable(t *testing.T) {
	// With the experiment off neither method may read the new tables, nor
	// may the offer path fall through to a full-price Redis reservation.
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: new(seckill.Service)}}
	for _, ids := range [][]string{nil, {"0"}, {"42", "42"}, {"42", "43"}, {"18446744073709551616"}, {"42"}} {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{auth.UserIDMetadata: ids})
		_, claimErr := NewClaimOfferLogic(ctx, services).ClaimOffer(&pb.ClaimOfferRequest{ExperimentId: 1, VoucherId: 8, RuleVersion: 2})
		row, buyErr := NewSubmitWithOfferLogic(ctx, services).SubmitWithOffer(&pb.SubmitWithOfferRequest{VoucherId: 8, OfferId: sampleOffer, RuleVersion: 2})
		if len(ids) == 1 && ids[0] == "42" {
			if status.Code(claimErr) != codes.Unavailable || buyErr != nil || row.GetOutcome() != "experiment_disabled" || row.OrderId != "" {
				t.Fatal("experiment was not disabled")
			}
		} else if status.Code(claimErr) != codes.Unauthenticated || status.Code(buyErr) != codes.Unauthenticated {
			t.Fatal("missing or ambiguous identity reached Trade")
		}
	}
}

func TestExperimentRPCRejectsInvalidInputs(t *testing.T) {
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	l := NewClaimOfferLogic(ctx, &svc.ServiceContext{TradeAPI: &app.TradeAPI{}})
	extra := []byte{0x78, 0x01}
	claim := &pb.ClaimOfferRequest{ExperimentId: 1, VoucherId: 8, RuleVersion: 2}
	claim.ProtoReflect().SetUnknown(extra)
	buy := &pb.SubmitWithOfferRequest{VoucherId: 8, OfferId: sampleOffer, RuleVersion: 2}
	buy.ProtoReflect().SetUnknown(extra)
	full := &pb.SubmitRequest{VoucherId: "8"}
	full.ProtoReflect().SetUnknown(extra)
	for _, in := range []*pb.ClaimOfferRequest{nil, claim, {VoucherId: 8, RuleVersion: 2}, {ExperimentId: 1, RuleVersion: 2}, {ExperimentId: 1, VoucherId: 8}} {
		if _, err := l.ClaimOffer(in); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid claim reached service")
		}
	}
	for _, in := range []*pb.SubmitWithOfferRequest{nil, buy, {VoucherId: 8}, {OfferId: sampleOffer, RuleVersion: 2}, {VoucherId: 8, RuleVersion: 2}, {VoucherId: 8, OfferId: sampleOffer}, {VoucherId: 8, OfferId: "fake", RuleVersion: 2}} {
		if _, err := l.SubmitWithOffer(in); status.Code(err) != codes.InvalidArgument {
			t.Fatal("invalid offer reached service")
		}
	}
	if _, err := l.Submit(full); status.Code(err) != codes.InvalidArgument {
		t.Fatal("original-price Submit ignored unknown fields")
	}
}

func TestExperimentRPCClaimErrors(t *testing.T) {
	for err, want := range map[error]codes.Code{
		growth.ErrIneligible: codes.InvalidArgument, growth.ErrQuotaExhausted: codes.Aborted,
		seckill.ErrRedemptionDisabled: codes.Aborted, seckill.ErrExperimentDisabled: codes.Unavailable,
		errors.New("SQL failed"): codes.Unavailable,
	} {
		got := claimError(fmt.Errorf("SELECT %s: %w", sampleOffer, err))
		if status.Code(got) != want || strings.Contains(got.Error(), sampleOffer) || strings.Contains(got.Error(), "SQL") {
			t.Fatalf("wrong or sensitive error response for %v", want)
		}
	}
}

type exhaustedQuota struct {
	key string
	t   *testing.T
}

func (h *exhaustedQuota) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *exhaustedQuota) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *exhaustedQuota) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		key := cmd.Args()[3].(string)
		if !strings.HasPrefix(key, "traffic:limit:seckill_user:") || (h.key != "" && key != h.key) {
			h.t.Fatal("unexpected seckill quota key")
		}
		h.key = key
		cmd.(*redis.Cmd).SetVal(int64(5))
		return nil
	}
}

func TestExperimentSharesUserQuota(t *testing.T) {
	cache := redis.NewClient(&redis.Options{})
	defer cache.Close()
	cache.AddHook(&exhaustedQuota{t: t})
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.UserIDMetadata, "42"))
	l := NewClaimOfferLogic(ctx, &svc.ServiceContext{TradeAPI: &app.TradeAPI{Limits: traffic.NewLimiter(cache, prometheus.NewRegistry())}, UserLimit: 1})
	_, full := l.Submit(&pb.SubmitRequest{VoucherId: "8"})
	_, claim := l.ClaimOffer(&pb.ClaimOfferRequest{ExperimentId: 1, VoucherId: 8, RuleVersion: 2})
	_, buy := l.SubmitWithOffer(&pb.SubmitWithOfferRequest{VoucherId: 8, OfferId: sampleOffer, RuleVersion: 2})
	for _, err := range []error{full, claim, buy} {
		s := status.Convert(err)
		if s.Code() != codes.ResourceExhausted || len(s.Details()) != 1 || s.Details()[0].(*pb.Failure).RetryAfter != 5 {
			t.Fatal("missing shared quota rejection or retry delay")
		}
	}
}
