package handler

import (
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/app"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/seckill"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func NearbyVouchersHandler(s *svc.ServiceContext) http.HandlerFunc {
	return tradeHandler(s, tradePublic, func(w http.ResponseWriter, r *http.Request) (tradeResult, error) {
		w.Header().Set("Cache-Control", "no-store")
		q, ok := nearbyParams(r)
		if !ok {
			return tradeResult{code: http.StatusBadRequest, message: "invalid nearby voucher query"}, nil
		}
		page, err := app.NearbyVouchers(r.Context(), s.Shop, s.Trade, q)
		switch status.Code(err) {
		case codes.OK:
			return tradeResult{data: page}, nil
		case codes.Aborted:
			return tradeResult{code: http.StatusConflict, message: shop.ErrGeoChanged.Error()}, nil
		case codes.InvalidArgument:
			return tradeResult{code: http.StatusBadRequest, message: "invalid nearby query or expired cursor, restart the search"}, nil
		case codes.ResourceExhausted:
			return tradeResult{code: http.StatusServiceUnavailable, message: "nearby service RPC capacity exceeded"}, nil
		default:
			return tradeResult{code: http.StatusServiceUnavailable, message: "nearby voucher service temporarily unavailable"}, nil
		}
	})
}

// time.Parse also accepts comma fractions, single-digit hours and some
// out-of-range offsets. Restrict the wire form before parsing dates.
var nearbyTime = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,3})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)
var nearbyCoordinate = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)
var nearbyCursor = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

func nearbyParams(r *http.Request) (app.NearbyQuery, bool) {
	var q app.NearbyQuery
	args, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || r.ContentLength != 0 {
		return q, false
	}
	for key, values := range args {
		if len(values) != 1 || values[0] == "" {
			return q, false
		}
		value := values[0]
		switch key {
		case "typeId":
			q.TypeID, err = strconv.ParseUint(value, 10, 64)
		case "x", "y":
			if !nearbyCoordinate.MatchString(value) {
				return q, false
			}
			var coord float64
			coord, err = strconv.ParseFloat(value, 64)
			if key == "x" {
				q.X = coord
			} else {
				q.Y = coord
			}
		case "minPrice", "maxPrice":
			var price uint64
			price, err = strconv.ParseUint(value, 10, 64)
			if key == "minPrice" {
				q.MinPrice = &price
			} else {
				q.MaxPrice = &price
			}
		case "useFrom", "useUntil":
			if !nearbyTime.MatchString(value) {
				return q, false
			}
			var instant time.Time
			instant, err = time.Parse(time.RFC3339, value)
			if key == "useFrom" {
				q.UseFrom = instant.UTC()
			} else {
				q.UseUntil = instant.UTC()
			}
		case "cursor":
			if !nearbyCursor.MatchString(value) {
				return q, false
			}
			q.Cursor = value
		default:
			return q, false
		}
		if err != nil {
			return q, false
		}
	}
	return q, q.TypeID > 0 && args.Has("x") && args.Has("y") && shop.ValidGeo(q.X, q.Y) &&
		(q.MinPrice == nil || q.MaxPrice == nil || *q.MinPrice <= *q.MaxPrice) &&
		seckill.ValidNearbyWindow(q.UseFrom, q.UseUntil, time.Now())
}
