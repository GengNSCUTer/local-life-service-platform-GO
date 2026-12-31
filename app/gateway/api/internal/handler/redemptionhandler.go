package handler

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func IssueVoucherCodeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		w.Header().Set("Cache-Control", "no-store")
		out, err := s.Trade.IssueVoucherCode(r.Context(), &tradepb.OrderID{Id: pathvar.Vars(r)["id"]})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: seckill.VoucherCode{Code: out.Code, ExpiresAt: out.ExpiresAt.AsTime()}}, nil
	})
}

type merchantVoucher struct {
	ShopID uint64 `json:"shopId"`
	Code   string `json:"code"`
}

func readMerchantVoucher(w http.ResponseWriter, r *http.Request) (merchantVoucher, error) {
	var in merchantVoucher
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&in) != nil || decoder.Decode(new(any)) != io.EOF || in.ShopID == 0 || in.Code == "" {
		return merchantVoucher{}, status.Error(codes.InvalidArgument, "invalid merchant voucher")
	}
	return in, nil
}

func VerifyVoucherHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		in, err := readMerchantVoucher(w, r)
		if err != nil {
			return tradeResult{}, err
		}
		out, err := s.Trade.VerifyVoucher(r.Context(), &tradepb.VerifyVoucherRequest{ShopId: in.ShopID, Code: in.Code})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: seckill.VoucherVerification{
			ShopID: out.ShopId, VoucherID: out.VoucherId,
			ValidFrom: out.ValidFrom.AsTime(), ValidUntil: out.ValidUntil.AsTime(),
		}}, nil
	})
}

func RedeemVoucherHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		keys := r.Header.Values("Idempotency-Key")
		if len(keys) != 1 || keys[0] == "" {
			return tradeResult{}, status.Error(codes.InvalidArgument, "one idempotency key required")
		}
		in, err := readMerchantVoucher(w, r)
		if err != nil {
			return tradeResult{}, err
		}
		return receiptResult(s.Trade.RedeemVoucher(r.Context(), &tradepb.RedeemVoucherRequest{
			ShopId: in.ShopID, Code: in.Code, RequestId: keys[0],
		}))
	})
}

func GetRedemptionReceiptHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		return receiptResult(s.Trade.GetRedemptionReceipt(r.Context(), &tradepb.RedemptionReceiptRequest{
			RequestId: pathvar.Vars(r)["requestId"],
		}))
	})
}

func receiptResult(out *tradepb.RedemptionReceipt, err error) (tradeResult, error) {
	if err != nil {
		return tradeResult{}, err
	}
	return tradeResult{data: seckill.RedemptionReceipt{
		ID: out.Id, ShopID: out.ShopId, VoucherID: out.VoucherId,
		RequestID: out.RequestId, RedeemedAt: out.RedeemedAt.AsTime(),
	}}, nil
}
