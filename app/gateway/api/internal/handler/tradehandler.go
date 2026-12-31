package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/voucher"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type tradeResult struct {
	code       int
	message    string
	data       any
	retryAfter int
}

type tradeEndpoint func(http.ResponseWriter, *http.Request) (tradeResult, error)

type tradeAccess uint8

const (
	tradePublic tradeAccess = iota
	tradeMember
	tradeAdmin
)

func privateTradeHandler(s *svc.ServiceContext, run tradeEndpoint) http.HandlerFunc {
	next := tradeHandler(s, tradeMember, run)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next(w, r)
	}
}

func tradeHandler(s *svc.ServiceContext, access tradeAccess, run tradeEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		requestID := observability.RequestID(r.Context())
		w.Header().Set(userRequestID, requestID)
		var identity uint64
		if access != tradePublic {
			headers := r.Header.Values("Authorization")
			if len(headers) != 1 || strings.Contains(headers[0], ",") {
				platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, auth.ErrInvalidSession.Error())
				return
			}
			session, err := auth.Resolve(ctx, s.Cache, headers[0])
			switch {
			case errors.Is(err, auth.ErrInvalidSession):
				platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, auth.ErrInvalidSession.Error())
				return
			case err != nil:
				platformerrors.WriteHTTP(ctx, w, http.StatusServiceUnavailable, platformerrors.UserUnavailable)
				return
			case access == tradeAdmin && session.ID != s.VoucherAdminID:
				platformerrors.WriteHTTP(ctx, w, http.StatusForbidden, "voucher administrator required")
				return
			}
			identity = session.ID
		}
		result, err := run(w, r.WithContext(trustedContext(ctx, s.CallerToken, requestID, identity)))
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			result = tradeRPCError(err)
		}
		if result.code == 0 {
			result.code = http.StatusOK
		}
		if result.retryAfter > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(result.retryAfter))
		}
		httpx.WriteJsonCtx(ctx, w, result.code, struct {
			Success bool   `json:"success"`
			Error   string `json:"errorMsg,omitempty"`
			Data    any    `json:"data,omitempty"`
		}{result.code < 400, result.message, result.data})
	}
}

func tradeRPCError(err error) tradeResult {
	s := status.Convert(err)
	result := tradeResult{code: http.StatusServiceUnavailable, message: "trade service temporarily unavailable"}
	switch s.Code() {
	case codes.InvalidArgument:
		result.code, result.message = http.StatusBadRequest, s.Message()
	case codes.Unauthenticated:
		result.code, result.message = http.StatusUnauthorized, s.Message()
	case codes.PermissionDenied:
		result.code, result.message = http.StatusForbidden, s.Message()
	case codes.NotFound:
		result.code, result.message = http.StatusNotFound, s.Message()
	case codes.Aborted:
		result.code, result.message = http.StatusConflict, s.Message()
	case codes.FailedPrecondition:
		result.code, result.message = http.StatusGone, s.Message()
	case codes.ResourceExhausted:
		result.code, result.message = http.StatusTooManyRequests, s.Message()
	}
	for _, value := range s.Details() {
		if detail, ok := value.(*tradepb.Failure); ok {
			result.message, result.retryAfter = detail.PublicMessage, int(detail.RetryAfter)
			if detail.VoucherId != 0 {
				result.data = detail.VoucherId
			}
		}
	}
	return result
}

func ListVouchersHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradePublic, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["shopId"], 10, 64)
		if err != nil || id == 0 {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid shop ID")
		}
		response, err := s.Trade.ListVouchers(r.Context(), &tradepb.VoucherListRequest{ShopId: id})
		if err != nil {
			return tradeResult{}, err
		}
		rows := make([]voucher.Listing, 0, len(response.Items))
		for _, row := range response.Items {
			rows = append(rows, codec.DecodeVoucher(row))
		}
		return tradeResult{data: rows}, nil
	})
}

func CreateVoucherHandler(s *svc.ServiceContext) http.HandlerFunc { return createVoucher(s, false) }
func CreateSeckillVoucherHandler(s *svc.ServiceContext) http.HandlerFunc {
	return createVoucher(s, true)
}

func createVoucher(s *svc.ServiceContext, flash bool) http.HandlerFunc {
	return tradeHandler(s, tradeAdmin, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		var in voucher.WriteRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&in); err != nil {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid voucher fields")
		}
		create := s.Trade.CreateVoucher
		if in.Redemption != nil {
			// Never retry on CreateVoucher. Older servers ignore unknown fields.
			create = s.Trade.CreateRedemptionVoucher
		}
		response, err := create(r.Context(), codec.EncodeCreate(in, flash, r.Header.Get("Idempotency-Key")))
		return tradeResult{data: response.GetId()}, err
	})
}

func InitializeVoucherHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeAdmin, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		if err != nil || id == 0 {
			return tradeResult{}, status.Error(codes.InvalidArgument, "invalid voucher ID")
		}
		response, err := s.Trade.InitializeVoucher(r.Context(), &tradepb.VoucherID{Id: id})
		return tradeResult{data: response.GetId()}, err
	})
}

func SubmitSeckillHandler(s *svc.ServiceContext) http.HandlerFunc {
	return privateTradeHandler(s, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		response, err := submitSeckill(s, w, r)
		if err != nil {
			return tradeResult{}, err
		}
		code, message := (seckill.Submission{Outcome: response.Outcome}).HTTPStatus()
		result := tradeResult{code: code, message: message, retryAfter: int(response.RetryAfter)}
		if response.OrderId != "" {
			result.data = struct {
				ID string `json:"orderId"`
			}{response.OrderId}
		}
		return result, nil
	})
}

func GetOrderHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		row, err := s.Trade.GetOrder(r.Context(), &tradepb.OrderID{Id: pathvar.Vars(r)["id"]})
		if err != nil {
			return tradeResult{}, err
		}
		return tradeResult{data: codec.DecodeOrder(row)}, nil
	})
}

func ListOrdersHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		page := 1
		if q := r.URL.Query(); q.Has("current") {
			value, err := strconv.Atoi(q.Get("current"))
			if err != nil || value < 1 || value > 10000 {
				return tradeResult{}, status.Error(codes.InvalidArgument, "page must be between 1 and 10000")
			}
			page = value
		}
		response, err := s.Trade.ListOrders(r.Context(), &tradepb.OrderListRequest{Page: uint32(page)})
		if err != nil {
			return tradeResult{}, err
		}
		rows := make([]seckill.Order, 0, len(response.Items))
		for _, row := range response.Items {
			rows = append(rows, codec.DecodeOrder(row))
		}
		return tradeResult{data: rows}, nil
	})
}

func CancelOrderHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		response, err := s.Trade.CancelOrder(r.Context(), &tradepb.OrderID{Id: pathvar.Vars(r)["id"]})
		if err != nil {
			return tradeResult{}, err
		}
		result := tradeResult{data: seckill.CancellationResult{Order: codec.DecodeOrder(response.Order), CompensationPending: response.CompensationPending}}
		if response.CompensationPending {
			result.code = http.StatusAccepted
		}
		return result, nil
	})
}

func StartPaymentHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradeMember, func(_ http.ResponseWriter, r *http.Request) (tradeResult, error) {
		row, err := s.Trade.StartPayment(r.Context(), &tradepb.StartPaymentRequest{
			Id: pathvar.Vars(r)["id"], IdempotencyKey: r.Header.Get("Idempotency-Key"),
		})
		if err != nil {
			return tradeResult{}, err
		}
		code := http.StatusAccepted
		if row.Status == "paid" {
			code = http.StatusOK
		}
		return tradeResult{code: code, data: seckill.Payment{PaymentID: row.PaymentId, Amount: row.Amount, Status: row.Status, CheckoutURL: row.CheckoutUrl}}, nil
	})
}
