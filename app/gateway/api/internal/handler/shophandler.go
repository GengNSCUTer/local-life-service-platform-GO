package handler

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	platformerrors "github.com/GengNSCUTer/local-life-service-platform-GO/common/errors"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	domain "github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"github.com/zeromicro/go-zero/core/breaker"
	"github.com/zeromicro/go-zero/rest/httpx"
	"github.com/zeromicro/go-zero/rest/pathvar"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type shopResponse struct {
	Success bool `json:"success"`
	Data    any  `json:"data,omitempty"`
}

type shopEndpoint func(http.ResponseWriter, *http.Request, uint64) (any, error)

func shopHandler(s *svc.ServiceContext, admin bool, run shopEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := observability.RequestID(r.Context())
		w.Header().Set(userRequestID, id)
		ctx := r.Context()
		var userID uint64
		if admin {
			session, err := auth.Resolve(ctx, s.Cache, r.Header.Get("Authorization"))
			switch {
			case errors.Is(err, auth.ErrInvalidSession):
				platformerrors.WriteHTTP(ctx, w, http.StatusUnauthorized, err.Error())
				return
			case err != nil:
				platformerrors.WriteHTTP(ctx, w, http.StatusServiceUnavailable, platformerrors.UserUnavailable)
				return
			case session.ID != s.ShopAdminID:
				platformerrors.WriteHTTP(ctx, w, http.StatusForbidden, "shop administrator required")
				return
			}
			userID = session.ID
		}
		r = r.WithContext(trustedContext(ctx, s.CallerToken, id, userID))
		data, err := run(w, r, userID)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			rpcStatus := status.Convert(err)
			httpStatus, message := http.StatusServiceUnavailable, "shop service temporarily unavailable"
			switch rpcStatus.Code() {
			case codes.InvalidArgument:
				httpStatus, message = http.StatusBadRequest, rpcStatus.Message()
			case codes.NotFound:
				httpStatus, message = http.StatusNotFound, rpcStatus.Message()
			case codes.PermissionDenied:
				httpStatus, message = http.StatusForbidden, rpcStatus.Message()
			case codes.FailedPrecondition:
				message = rpcStatus.Message()
			case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted:
			default:
				if !errors.Is(err, breaker.ErrServiceUnavailable) {
					httpStatus, message = http.StatusInternalServerError, "internal server error"
				}
			}
			platformerrors.WriteHTTP(ctx, w, httpStatus, message)
			return
		}
		httpx.OkJsonCtx(ctx, w, shopResponse{Success: true, Data: data})
	}
}

func ShopDetailHandler(s *svc.ServiceContext) http.HandlerFunc {
	return shopHandler(s, false, func(w http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		id, err := strconv.ParseUint(pathvar.Vars(r)["id"], 10, 64)
		if err != nil || id == 0 {
			return nil, badShopRequest("invalid shop ID")
		}
		userID, identityErr := auth.Visitor(r.Context(), s.Cache, r.Header.Get("Authorization"))
		var visitor string
		var setCookie bool
		if identityErr == nil && userID == 0 {
			if cookie, err := r.Cookie(domain.VisitorCookie); err == nil {
				visitor = cookie.Value
			}
			if !domain.ValidVisitor(visitor) {
				visitor = observability.RequestID(r.Context())
				setCookie = true
			}
		}
		ctx := trustedContext(r.Context(), s.CallerToken, w.Header().Get(userRequestID), userID)
		reply, err := s.Shop.Detail(ctx, &shop.DetailRequest{Id: id, Visitor: visitor})
		if err != nil {
			return nil, err
		}
		if setCookie {
			http.SetCookie(w, &http.Cookie{Name: domain.VisitorCookie, Value: visitor, Path: "/shop", MaxAge: 30 * 86400, HttpOnly: true, Secure: r.TLS != nil, SameSite: http.SameSiteLaxMode})
		}
		return codec.DecodeRecord(reply), nil
	})
}

func ShopTypesHandler(s *svc.ServiceContext) http.HandlerFunc {
	return shopHandler(s, false, func(_ http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		reply, err := s.Shop.Types(r.Context(), &shop.Empty{})
		if err != nil {
			return nil, err
		}
		items := make([]domain.Type, 0, len(reply.Items))
		for _, row := range reply.Items {
			items = append(items, domain.Type{ID: row.Id, Name: row.Name, Icon: row.Icon, Sort: row.Sort})
		}
		return items, nil
	})
}

func ShopByTypeHandler(s *svc.ServiceContext) http.HandlerFunc {
	return shopHandler(s, false, func(_ http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		q := r.URL.Query()
		id, err := strconv.ParseUint(q.Get("typeId"), 10, 64)
		if err != nil || id == 0 {
			return nil, badShopRequest("invalid shop type ID")
		}
		if q.Has("x") || q.Has("y") {
			if q.Has("afterId") {
				return nil, badShopRequest("nearby shops use current")
			}
			x, xErr := strconv.ParseFloat(q.Get("x"), 64)
			y, yErr := strconv.ParseFloat(q.Get("y"), 64)
			page, pageErr := shopPage(r, 1000)
			if xErr != nil || yErr != nil || !domain.ValidGeo(x, y) || pageErr != nil {
				return nil, badShopRequest("valid x, y and page (1–1000) are required")
			}
			reply, err := s.Shop.Nearby(r.Context(), &shop.NearbyRequest{TypeId: id, X: x, Y: y, Page: uint32(page)})
			if err != nil {
				return nil, err
			}
			items := make([]domain.NearbyShop, 0, len(reply.Items))
			for _, row := range reply.Items {
				items = append(items, domain.NearbyShop{Record: codec.DecodeRecord(row.Shop), Distance: row.Distance})
			}
			return items, nil
		}
		return listShops(s, r, id, "", 5)
	})
}

func ShopByNameHandler(s *svc.ServiceContext) http.HandlerFunc {
	return shopHandler(s, false, func(_ http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		name := strings.TrimSpace(r.URL.Query().Get("name"))
		if utf8.RuneCountInString(name) > 128 {
			return nil, badShopRequest("shop name is too long")
		}
		return listShops(s, r, 0, name, 10)
	})
}

func listShops(s *svc.ServiceContext, r *http.Request, typeID uint64, name string, size int) (any, error) {
	q := r.URL.Query()
	query := &shop.ListRequest{TypeId: typeID, Name: name, Limit: uint32(size)}
	cursor := q.Has("afterId")
	if cursor {
		afterID, err := strconv.ParseUint(q.Get("afterId"), 10, 64)
		if q.Has("current") || err != nil {
			return nil, badShopRequest("use a valid afterId or current")
		}
		query.AfterId, query.Limit = afterID, query.Limit+1
	} else {
		page, err := shopPage(r, 10000)
		if err != nil {
			return nil, err
		}
		query.Offset = uint32((page - 1) * size)
	}
	reply, err := s.Shop.List(r.Context(), query)
	if err != nil {
		return nil, err
	}
	items := make([]domain.Record, 0, len(reply.Items))
	for _, row := range reply.Items {
		items = append(items, codec.DecodeRecord(row))
	}
	if !cursor {
		return items, nil
	}
	var next string
	if len(items) > size {
		items = items[:size]
		next = strconv.FormatUint(items[size-1].ID, 10)
	}
	return struct {
		List []domain.Record `json:"list"`
		Next string          `json:"nextAfterId,omitempty"`
	}{items, next}, nil
}

func shopPage(r *http.Request, maxPage int) (int, error) {
	q := r.URL.Query()
	if !q.Has("current") {
		return 1, nil
	}
	page, err := strconv.Atoi(q.Get("current"))
	if err != nil || page < 1 || page > maxPage {
		return 0, badShopRequest("page must be between 1 and 10000")
	}
	return page, nil
}

func CreateShopHandler(s *svc.ServiceContext) http.HandlerFunc { return writeShop(s, true) }
func UpdateShopHandler(s *svc.ServiceContext) http.HandlerFunc { return writeShop(s, false) }

func writeShop(s *svc.ServiceContext, create bool) http.HandlerFunc {
	return shopHandler(s, true, func(w http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		var in domain.WriteRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16*1024)).Decode(&in); err != nil {
			return nil, badShopRequest("invalid shop fields")
		}
		if create {
			reply, err := s.Shop.Create(r.Context(), codec.EncodePatch(in))
			return reply.GetId(), err
		}
		_, err := s.Shop.Update(r.Context(), codec.EncodePatch(in))
		return nil, err
	})
}

func ShopDailyUVHandler(s *svc.ServiceContext) http.HandlerFunc {
	return shopHandler(s, true, func(_ http.ResponseWriter, r *http.Request, _ uint64) (any, error) {
		q := r.URL.Query()
		date := q.Get("date")
		if _, err := domain.ParseUVDate(date); err != nil {
			return nil, badShopRequest("date must use YYYY-MM-DD")
		}
		var shopID uint64
		if q.Has("shopId") {
			id, err := strconv.ParseUint(q.Get("shopId"), 10, 64)
			if err != nil || id == 0 {
				return nil, badShopRequest("invalid shop ID")
			}
			shopID = id
		}
		reply, err := s.Shop.DailyUV(r.Context(), &shop.UVRequest{Date: date, ShopId: shopID})
		if err != nil {
			return nil, err
		}
		return struct {
			Date        string `json:"date"`
			Approximate bool   `json:"approximate"`
			ShopID      uint64 `json:"shopId,omitempty"`
			UV          int64  `json:"uv"`
		}{date, true, shopID, reply.Count}, nil
	})
}

func badShopRequest(message string) error { return status.Error(codes.InvalidArgument, message) }
