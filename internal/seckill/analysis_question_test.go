package seckill

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
	"github.com/redis/go-redis/v9"
)

type testInterpreter func(context.Context, merchantinsight.Question) (merchantinsight.Intent, error)

func (f testInterpreter) Interpret(ctx context.Context, q merchantinsight.Question) (merchantinsight.Intent, error) {
	return f(ctx, q)
}

type questionQuota struct {
	t       *testing.T
	key     string
	calls   int
	offline bool
}

func (q *questionQuota) DialHook(next redis.DialHook) redis.DialHook { return next }
func (q *questionQuota) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (q *questionQuota) ProcessHook(_ redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		if q.offline {
			return errors.New("offline")
		}
		args := cmd.Args()
		key := args[3].(string)
		if !strings.HasPrefix(key, "traffic:limit:merchant_question_owner:") || q.key != "" && key != q.key || args[4] != 6 || args[5] != 60 {
			q.t.Fatal("unexpected question quota")
		}
		q.key = key
		q.calls++
		var retry int64
		if q.calls > 6 {
			retry = 50
		}
		cmd.(*redis.Cmd).SetVal(retry)
		return nil
	}
}

func TestInterpretShopQuestionTrade(t *testing.T) {
	f := newGrowthFixture(t, 0)
	pool, err := f.db.DB()
	f.must(err)
	pool.SetMaxOpenConns(1)
	f.redis = redis.NewClient(&redis.Options{})
	defer f.redis.Close()
	quota := &questionQuota{t: t}
	f.redis.AddHook(quota)
	type contextKey struct{}
	ctx := context.WithValue(t.Context(), contextKey{}, "private")
	q := merchantinsight.Question{Question: "最近三天净收款趋势如何？"}
	want := merchantinsight.Intent{Metric: "net_cents", Operation: "trend", Period: "last3"}
	calls := 0
	model := testInterpreter(func(call context.Context, in merchantinsight.Question) (merchantinsight.Intent, error) {
		calls++
		deadline, ok := call.Deadline()
		if !ok || time.Until(deadline) > 5*time.Second || call.Value(contextKey{}) != nil || in != q {
			t.Fatal("unexpected model context or payload")
		}
		switch calls {
		case 2:
			// Ownership changes while interpreting. The single connection must be free.
			f.must(f.db.WithContext(call).Exec("UPDATE merchant_shops SET version=version+2 WHERE shop_id=?", f.shop).Error)
		case 3:
			return want, errors.New("secret")
		case 4:
			return merchantinsight.Intent{Metric: "private"}, nil
		case 5:
			return want, merchantinsight.ErrRateLimited
		}
		return want, nil
	})
	check := func(actor, shop uint64, wantErr error) {
		t.Helper()
		out, err := f.InterpretShopQuestion(ctx, actor, shop, q, model)
		if !errors.Is(err, wantErr) || wantErr == nil && out != want || wantErr != nil && out != (merchantinsight.Intent{}) {
			t.Fatalf("wrong question result: %v", err)
		}
	}
	check(f.staff, f.shop, ErrRedemptionForbidden)
	check(f.owner, f.shop+10, ErrRedemptionForbidden)
	if quota.calls != 0 || calls != 0 {
		t.Fatal("non-owner consumed quota")
	}
	quota.offline = true
	check(f.owner, f.shop, ErrQuestionUnavailable)
	quota.offline = false
	check(f.owner, f.shop, nil)
	check(f.owner, f.shop, ErrRedemptionForbidden)
	check(f.owner, f.shop, ErrQuestionUnavailable)
	check(f.owner, f.shop, ErrQuestionUnavailable)
	check(f.owner, f.shop, merchantinsight.ErrRateLimited)
	check(f.owner, f.shop, nil)
	check(f.owner, f.shop+1, merchantinsight.ErrRateLimited)
	if calls != 6 || quota.calls != 7 {
		t.Fatal("failed to enforce per-owner question quota")
	}
}

func TestInterpretQuestionProviderPanic(t *testing.T) {
	model := testInterpreter(func(context.Context, merchantinsight.Question) (merchantinsight.Intent, error) { panic("private") })
	out, err := interpretQuestion(t.Context(), model, merchantinsight.Question{Question: "净收款趋势"})
	if err != ErrQuestionUnavailable || out != (merchantinsight.Intent{}) {
		t.Fatal("provider panic escaped")
	}
}
