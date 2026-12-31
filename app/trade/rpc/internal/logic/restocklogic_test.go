package logic

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestRestockIdentityAndDisabledService(t *testing.T) {
	services := &svc.ServiceContext{TradeAPI: &app.TradeAPI{Orders: &seckill.Service{}}}
	for _, tc := range []struct {
		ids  []string
		id   uint64
		want codes.Code
	}{
		{nil, 8, codes.Unauthenticated},
		{[]string{"42", "7"}, 8, codes.Unauthenticated},
		{[]string{"0"}, 8, codes.Unauthenticated},
		{[]string{"bad"}, 8, codes.Unauthenticated},
		{[]string{"42"}, 0, codes.InvalidArgument},
		{[]string{"42"}, 8, codes.Unavailable},
	} {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{auth.UserIDMetadata: tc.ids})
		l := &TradeLogic{ctx, services}
		in := &tradepb.VoucherID{Id: tc.id}
		_, sub := l.SubscribeRestock(in)
		_, unsub := l.UnsubscribeRestock(in)
		_, get := l.GetRestockSubscription(in)
		_, click := l.ClickRestockAlert(&tradepb.RestockAlertID{Id: tc.id})
		for name, err := range map[string]error{"subscribe": sub, "unsubscribe": unsub, "get": get, "click": click} {
			if status.Code(err) != tc.want {
				t.Fatalf("%s for %+v: %v", name, tc, err)
			}
		}
		wantList := tc.want
		if tc.id == 0 {
			wantList = codes.Unavailable // zero is valid for the first page
		}
		_, err := l.ListRestockAlerts(&tradepb.RestockAlertListRequest{BeforeId: tc.id})
		if status.Code(err) != wantList {
			t.Fatalf("list for %+v: %v", tc, err)
		}
	}
}

func TestRestockError(t *testing.T) {
	for err, want := range map[error]codes.Code{
		seckill.ErrRestockDisabled: codes.Unavailable,
		seckill.ErrRestockInvalid:  codes.InvalidArgument,
		seckill.ErrRestockNotFound: codes.NotFound,
		seckill.ErrRestockConflict: codes.Aborted,
		seckill.ErrRestockExpired:  codes.FailedPrecondition,
		errors.New("internal"):     codes.Unavailable,
	} {
		got := restockError(fmt.Errorf("private: %w", err))
		if status.Code(got) != want || strings.Contains(got.Error(), "private") {
			t.Errorf("%v: got %v, want %v without backend details", err, got, want)
		}
	}
}
