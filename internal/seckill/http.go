package seckill

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/httpx"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

var orderIDPattern = regexp.MustCompile(`^(V[23]-(0[1-9]|1[0-6])-)?[A-Z2-9][A-Z2-7]{25}$`)

type Layout struct {
	Sharded           bool
	SubShardsEnabled  bool
	RedisRebalance    bool
	StockBuckets      int
	StockBucketSpread bool
	Cluster           *redis.ClusterClient
}

type Service struct {
	paymentEnabled         bool
	redemptionSchema       bool
	redemptionEnabled      bool
	redemptionSalesEnabled bool
	restockEnabled         bool
	growthEnabled          bool
	experimentEnabled      bool
	campaignEnabled        bool
	assistantEnabled       bool
	journalReader          journalrpc.Reader
	paymentTimeout         time.Duration
	paymentChannel         string
	db                     *gorm.DB
	redis                  *redis.Client
	shardRedis             *redis.ClusterClient
	layout                 Layout
	queueShards            atomic.Pointer[[]redisShard]
	inventoryLayouts       [1024]atomic.Pointer[Activity]
	redemptionKinds        [1024]atomic.Pointer[redemptionKind]
	logger                 *slog.Logger
	pendingTimeout         time.Duration
	admission              Admission
	hotBuckets             hotBatchBuckets
	feedback               *admissionFeedback
	metrics                *metrics
}

func New(db *gorm.DB, cache *redis.Client, logger *slog.Logger, pendingTimeout time.Duration, admission Admission, layout Layout) *Service {
	if pendingTimeout < time.Second {
		pendingTimeout = 15 * time.Minute
	}
	s := &Service{db: db, redis: cache, shardRedis: layout.Cluster, layout: layout, logger: logger, pendingTimeout: pendingTimeout, admission: admission}
	if admission.AdaptiveEnabled && s.hotAdmission(activityShard(admission.HotVoucher), admission.HotVoucher) {
		s.feedback = newAdmissionFeedback(admission, pendingTimeout)
	}
	return s
}

func (s *Service) Register(router *gin.Engine, requireLogin, submitLimit gin.HandlerFunc) {
	orders := router.Group("/voucher-order", requireLogin)
	orders.POST("/seckill/:id", submitLimit, s.submit)
	orders.GET("/:id", s.status)
	orders.GET("", s.listOrders)
	orders.POST("/:id/cancel", s.cancel)
}

func (s *Service) submit(c *gin.Context) {
	// This legacy Gin endpoint accepts only the voucher path parameter.
	if c.Request.ContentLength != 0 || len(c.Request.TransferEncoding) > 0 || c.Request.URL.RawQuery != "" {
		httpx.Respond(c, http.StatusBadRequest, "unexpected purchase parameters", nil)
		return
	}
	voucherID, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || voucherID == 0 {
		httpx.Respond(c, http.StatusBadRequest, "invalid voucher ID", nil)
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	userID, _ := user.CurrentID(ctx)
	result := s.Submit(ctx, voucherID, userID)
	if result.RetryAfter > 0 {
		c.Header("Retry-After", strconv.Itoa(result.RetryAfter))
	}
	var data any
	if result.OrderID != "" {
		data = gin.H{"orderId": result.OrderID}
	}
	code, message := result.HTTPStatus()
	httpx.Respond(c, code, message, data)
}

// Submission is the result of one attempt to reserve stock in Redis.
type Submission struct {
	Outcome    string
	OrderID    string
	RetryAfter int
}

func (r Submission) HTTPStatus() (int, string) {
	switch r.Outcome {
	case "offer_invalid":
		return http.StatusBadRequest, "invalid offer"
	case "offer_conflict":
		return http.StatusConflict, "offer conflicts with an existing order"
	case "experiment_disabled":
		return http.StatusServiceUnavailable, "growth experiments disabled"
	case "accepted":
		return http.StatusAccepted, ""
	case "duplicate":
		return http.StatusConflict, "already submitted"
	case "missing":
		return http.StatusNotFound, "activity unavailable"
	case "reservation_unknown":
		return http.StatusServiceUnavailable, "reservation outcome unknown, retry the same voucher"
	case "redemption_sales_closed":
		return http.StatusConflict, "redemption sales are closed"
	case "closed":
		return http.StatusConflict, "activity is outside its sale window"
	case "sold_out":
		return http.StatusConflict, "sold out"
	case "overloaded", "pending_overloaded", "pending_age_overloaded", "stock_rebalancing", "stock_fenced":
		return http.StatusServiceUnavailable, "seckill temporarily overloaded"
	default:
		return http.StatusServiceUnavailable, "seckill temporarily unavailable"
	}
}

func (s *Service) Submit(ctx context.Context, voucherID, userID uint64) Submission {
	if s.redemptionSchema {
		kind, err := s.redemptionKind(ctx, voucherID)
		if err != nil {
			return Submission{Outcome: "error"}
		}
		if kind.ID == 0 {
			return Submission{Outcome: "missing"}
		}
		if kind.Pilot {
			return s.submitRedemption(ctx, voucherID, userID, offerRef{})
		}
	}
	return s.submitReservation(ctx, voucherID, userID, nil)
}

func (s *Service) submitReservation(ctx context.Context, voucherID, userID uint64, pilot *pilotAuthorization) Submission {
	started := time.Now()
	result, err := s.reserveActivity(ctx, voucherID, userID, pilot)
	var response Submission
	if err == nil && len(result) != 2 {
		err = errors.New("unexpected Lua response length")
	}
	if err == nil {
		response.Outcome = result[0]
		switch result[0] {
		case "accepted":
			trace.SpanFromContext(ctx).AddEvent("http.accepted", trace.WithAttributes(attribute.String("order.id", result[1])))
			response.OrderID = result[1]
		case "duplicate":
			response.OrderID = result[1]
		case "authorization_expired":
			response.Outcome, response.RetryAfter = "reservation_unknown", 1
		case "missing", "closed", "sold_out":
		case "overloaded", "pending_overloaded", "pending_age_overloaded", "stock_rebalancing", "stock_fenced":
			response.RetryAfter = 1
		default:
			err = fmt.Errorf("unknown Lua result %q", result[0])
		}
	}
	if err != nil {
		response.Outcome = "error"
		if s.shardRedis != nil && isReservationRoutingError(err) {
			response.RetryAfter = 1
		}
		if pilot != nil && pilot.attempted {
			response.Outcome, response.RetryAfter = "reservation_unknown", 1
		}
		if s.logger != nil {
			s.logger.Warn("seckill request failed", "operation", "reserve stock", "error", err)
		}
	}
	s.observe(started, "redis_reserve", response.Outcome)
	return response
}

func (s *Service) reserve(ctx context.Context, voucherID, userID uint64) ([]string, error) {
	return s.reserveActivity(ctx, voucherID, userID, nil)
}

func (s *Service) reserveActivity(ctx context.Context, voucherID, userID uint64, pilot *pilotAuthorization) (_ []string, reserveErr error) {
	ctx, span := observability.StartSpan(ctx, "redis.reserve", trace.SpanKindClient)
	defer func() {
		if reserveErr != nil {
			span.SetStatus(codes.Error, "Redis reservation failed")
		}
		span.End()
	}()
	// The pilot transaction already read the persisted route. Never acquire
	// a second SQL connection while holding the eligibility locks.
	if pilot != nil {
		a := pilot.activity
		if a.RedisSubShards > 0 {
			return s.reserveSubShard(ctx, a, userID, pilot)
		}
		return s.reserveWithLayout(ctx, a.RedisShard, voucherID, userID, false, pilot)
	}
	if activity, ok := s.cachedLayout(voucherID); ok && activity.RedisSubShards > 0 {
		return s.reserveSubShard(ctx, activity, userID, nil)
	}
	shards := [2]redisShard{0, activityShard(voucherID)}
	if s.layout.Sharded {
		shards[0], shards[1] = shards[1], shards[0]
	}
	for _, shard := range shards {
		result, err := s.reserveOnShard(ctx, shard, voucherID, userID)
		if err != nil || len(result) != 2 || result[0] != "missing" {
			return result, err
		}
	}
	if s.db == nil {
		return []string{"missing", ""}, nil
	}
	activity, err := s.orderInventoryLayout(ctx, voucherID)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && activity.RedisSubShards == 0) {
		return []string{"missing", ""}, nil
	}
	if err != nil {
		return nil, err
	}
	return s.reserveSubShard(ctx, activity, userID, nil)
}

func (s *Service) reserveSubShard(ctx context.Context, activity Activity, userID uint64, pilot *pilotAuthorization) ([]string, error) {
	if s.shardRedis == nil {
		return nil, errRedisSubShardUnavailable
	}
	if !activity.RedisReady {
		return []string{"missing", ""}, nil
	}
	result, err := s.reserveWithLayout(ctx, activity.routeFor(userID), activity.ID, userID, activity.RedisRebalance, pilot)
	if err == nil && len(result) == 2 && result[0] == "missing" {
		return nil, errors.New("prepared Redis sub-shard is missing")
	}
	return result, err
}

func (s *Service) reserveOnShard(ctx context.Context, shard redisShard, voucherID, userID uint64) ([]string, error) {
	return s.reserveWithLayout(ctx, shard, voucherID, userID, false, nil)
}

func (s *Service) reserveWithLayout(ctx context.Context, shard redisShard, voucherID, userID uint64, rebalance bool, pilot *pilotAuthorization) ([]string, error) {
	event := orderEvent{Version: 1, ID: shard.newOrderID(), VoucherID: voucherID, UserID: userID, CreatedAt: time.Now().UTC(), TraceHeaders: observability.TraceHeaders(ctx)}
	if pilot != nil && s.experimentEnabled {
		event.ID = markExperimentID(event.ID, pilot.offer.id != "")
		if pilot.offer.id != "" {
			event.Version, event.OfferID, event.RuleVersion = 2, pilot.offer.id, pilot.offer.version
		}
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	key := shard.activity(voucherID)
	keys := []string{key, key + ":buyers", orderKey(event.ID), shard.outbox(), shard.timeouts(), reservationBackupKey(event.ID)}
	args := []any{strconv.FormatUint(userID, 10), event.ID, payload, s.pendingTimeout.Milliseconds(), s.admission.OutboxLimit, s.admission.PendingLimit, s.admission.MaxPendingAge.Milliseconds()}
	script := reserveStock
	if pilot != nil {
		script = reservePilotStock
		args = append(args, pilot.expires.UnixMilli())
	} else if !rebalance && s.hotAdmission(shard, voucherID) {
		script = reserveHotStock
		args = append(args, s.admission.HotOutbox, s.admission.HotPending, s.admission.HotAge.Milliseconds())
		if f := s.feedback; f != nil {
			script = reserveAdaptiveStock
			keys = append(keys, f.budget)
			args = append(args, f.version)
		}
	}
	if rebalance {
		args = append(args, "rebalance")
	}
	client := s.redisFor(shard)
	run := func() ([]string, error) {
		if pilot != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if !time.Now().Before(pilot.expires) {
				return nil, context.DeadlineExceeded
			}
			pilot.attempted = true
		}
		return script.Run(ctx, client, keys, args...).StringSlice()
	}
	result, err := run()
	// Retry only cluster replies that reject the script before Lua executes.
	for delay := 100 * time.Millisecond; shard != 0 && s.shardRedis != nil && isReservationRoutingError(err) && delay <= 400*time.Millisecond; delay *= 2 {
		if !wait(ctx, delay+mathrand.N(delay/2)) {
			return nil, ctx.Err()
		}
		result, err = run()
	}
	if err == nil && (script == reserveHotStock || script == reserveAdaptiveStock) {
		if len(result) == 3 {
			s.observeBudget(result[2])
			result = result[:2]
		}
		if len(result) == 2 && result[1] == "hot" {
			s.observeHotRejection(result[0])
			result[1] = ""
		}
	}
	return result, err
}

func isReservationRoutingError(err error) bool {
	if redis.IsTryAgainError(err) {
		return true
	}
	_, ask := redis.IsAskError(err)
	_, moved := redis.IsMovedError(err)
	return ask || moved
}

func (s *Service) status(c *gin.Context) {
	id := c.Param("id")
	if !ValidOrderID(id) {
		httpx.Respond(c, http.StatusBadRequest, "invalid order ID", nil)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	userID, _ := user.CurrentID(ctx)

	order, err := s.FindOrder(ctx, id, userID)
	switch {
	case errors.Is(err, ErrOrderNotFound):
		httpx.Respond(c, http.StatusNotFound, "order not found", nil)
	case err != nil:
		s.unavailable(c, "look up order", err)
	default:
		httpx.Respond(c, http.StatusOK, "", order)
	}
}

func (s *Service) listOrders(c *gin.Context) {
	page, err := strconv.Atoi(c.DefaultQuery("current", "1"))
	if err != nil || page < 1 || page > 10000 {
		httpx.Respond(c, http.StatusBadRequest, "page must be between 1 and 10000", nil)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	userID, _ := user.CurrentID(ctx)
	orders, err := s.ListOrders(ctx, userID, page)
	if err != nil {
		s.unavailable(c, "list orders", err)
		return
	}
	httpx.Respond(c, http.StatusOK, "", orders)
}

func (s *Service) ListOrders(ctx context.Context, userID uint64, page int) ([]Order, error) {
	const pageSize = 10
	var rows []buyerOrderRow
	err := s.buyerOrderQuery(ctx).Where("o.user_id = ?", userID).
		Order("o.created_at DESC, o.id DESC").Offset((page - 1) * pageSize).Limit(pageSize).Find(&rows).Error
	orders := make([]Order, len(rows))
	now := time.Now()
	for i := range rows {
		orders[i] = rows[i].orderAt(now)
		if experimentMarker(orders[i].ID) != 0 {
			if _, err := storedChoice(s.db.WithContext(ctx), orders[i]); err != nil {
				return nil, err
			}
		}
	}
	return orders, err
}

func (s *Service) cancel(c *gin.Context) {
	id := c.Param("id")
	if !ValidOrderID(id) {
		httpx.Respond(c, http.StatusBadRequest, "invalid order ID", nil)
		return
	}

	ctx, stop := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer stop()
	userID, _ := user.CurrentID(ctx)
	result, err := s.CancelOrder(ctx, id, userID)
	switch {
	case errors.Is(err, ErrOrderNotFound):
		httpx.Respond(c, http.StatusNotFound, "order not found", nil)
	case errors.Is(err, ErrOrderState):
		httpx.Respond(c, http.StatusConflict, "order cannot be cancelled in its current state", nil)
	case err != nil:
		s.unavailable(c, "cancel order", err)
	case result.CompensationPending:
		httpx.Respond(c, http.StatusAccepted, "", result)
	default:
		httpx.Respond(c, http.StatusOK, "", result)
	}
}

func (s *Service) CancelOrder(ctx context.Context, id string, userID uint64) (CancellationResult, error) {
	existing, err := s.findBuyerOrder(ctx, id, userID)
	if err != nil {
		return CancellationResult{}, err
	}
	event := existing.event()
	order, err := s.cancelOrder(ctx, event, reasonUserCancelled)
	if err != nil {
		return CancellationResult{}, err
	}
	syncCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	_, err = s.syncResolution(syncCtx, event)
	if err != nil {
		s.logger.Warn("cancelled order is waiting for Redis compensation", "order_id", id, "error", err)
	}
	return CancellationResult{Order: order, CompensationPending: err != nil}, nil
}

func ValidOrderID(id string) bool { return orderIDPattern.MatchString(id) }

func (s *Service) FindOrder(ctx context.Context, id string, userID uint64) (Order, error) {
	return s.resolveBuyerOrder(ctx, id, userID, s.loadBuyerOrder)
}

// Internal payment and cancellation checks do not need the display projection.
func (s *Service) findBuyerOrder(ctx context.Context, id string, userID uint64) (Order, error) {
	return s.resolveBuyerOrder(ctx, id, userID, func(ctx context.Context, id string) (Order, error) {
		return loadOrder(ctx, s.db, id)
	})
}

func (s *Service) resolveBuyerOrder(ctx context.Context, id string, userID uint64, lookup func(context.Context, string) (Order, error)) (Order, error) {
	order, err := lookup(ctx, id)
	if errors.Is(err, ErrOrderNotFound) {
		event, _, reservationErr := s.reservation(ctx, id)
		switch {
		case reservationErr == nil:
			order, err = event.order(statusPending), nil
		case errors.Is(reservationErr, errUnreadableReservation):
			// Confirmation or cancellation may have committed and removed the Redis payload.
			order, err = lookup(ctx, id)
		default:
			return Order{}, reservationErr
		}
	}
	if err == nil && order.UserID != userID {
		return Order{}, ErrOrderNotFound
	}
	if err == nil && order.Status != statusPending && experimentMarker(id) != 0 {
		if _, err := storedChoice(s.db.WithContext(ctx), order); err != nil {
			return Order{}, err
		}
	}
	return order, err
}

func (s *Service) unavailable(c *gin.Context, operation string, err error) {
	s.logger.Warn("seckill request failed", "operation", operation, "error", err)
	httpx.Respond(c, http.StatusServiceUnavailable, "seckill temporarily unavailable", nil)
}
