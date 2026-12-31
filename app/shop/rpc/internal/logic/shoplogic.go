package logic

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/codec"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/shop"
	"github.com/gin-gonic/gin/binding"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gorm.io/gorm"
)

type ShopLogic struct {
	ctx     context.Context
	service *svc.ServiceContext
}

func NewDetailLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewTypesLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewListLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewNearbyLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewNearbyCandidatesLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewCreateLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewUpdateLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewDailyUVLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}
func NewExistsLogic(ctx context.Context, svc *svc.ServiceContext) *ShopLogic {
	return &ShopLogic{ctx: ctx, service: svc}
}

func (l *ShopLogic) Detail(in *shoppb.DetailRequest) (*shoppb.Record, error) {
	if in.Id == 0 {
		return nil, invalid("invalid shop ID")
	}
	item, err := l.service.Shops.Detail(l.ctx, in.Id)
	if err != nil {
		return nil, l.rpcError(err)
	}
	if id := l.userID(); id != 0 {
		l.service.Shops.RecordVisit(l.ctx, in.Id, "u:"+strconv.FormatUint(id, 10))
	} else if shop.ValidVisitor(in.Visitor) {
		l.service.Shops.RecordVisit(l.ctx, in.Id, "a:"+in.Visitor)
	}
	return codec.EncodeRecord(item), nil
}

func (l *ShopLogic) Types(_ *shoppb.Empty) (*shoppb.TypesResponse, error) {
	items, err := l.service.Shops.Types(l.ctx)
	if err != nil {
		return nil, l.rpcError(err)
	}
	out := &shoppb.TypesResponse{}
	for _, item := range items {
		out.Items = append(out.Items, &shoppb.ShopType{Id: item.ID, Name: item.Name, Icon: item.Icon, Sort: item.Sort})
	}
	return out, nil
}

func (l *ShopLogic) List(in *shoppb.ListRequest) (*shoppb.RecordsResponse, error) {
	if in.Limit == 0 || in.Limit > 11 || in.Offset >= 100000 || utf8.RuneCountInString(in.Name) > 128 {
		return nil, invalid("invalid shop list parameters")
	}
	items, err := l.service.Shops.List(l.ctx, in.TypeId, in.Name, int(in.Offset), int(in.Limit), in.AfterId)
	if err != nil {
		return nil, l.rpcError(err)
	}
	out := &shoppb.RecordsResponse{}
	for _, item := range items {
		out.Items = append(out.Items, codec.EncodeRecord(item))
	}
	return out, nil
}

func (l *ShopLogic) Nearby(in *shoppb.NearbyRequest) (*shoppb.NearbyResponse, error) {
	if in.TypeId == 0 || in.Page == 0 || in.Page > 1000 || !shop.ValidGeo(in.X, in.Y) {
		return nil, invalid("valid x, y and page (1–1000) are required")
	}
	items, err := l.service.Shops.Nearby(l.ctx, in.TypeId, in.X, in.Y, int(in.Page))
	if err != nil {
		return nil, l.rpcError(err)
	}
	out := &shoppb.NearbyResponse{}
	for _, item := range items {
		out.Items = append(out.Items, &shoppb.NearbyItem{Shop: codec.EncodeRecord(item.Record), Distance: item.Distance})
	}
	return out, nil
}

func (l *ShopLogic) NearbyCandidates(in *shoppb.NearbyCandidatesRequest) (*shoppb.NearbyCandidatesResponse, error) {
	page, err := l.service.Shops.NearbyCandidates(l.ctx, shop.CandidateQuery{
		TypeID: in.TypeId, X: in.X, Y: in.Y, MinPrice: in.MinPrice, MaxPrice: in.MaxPrice,
		UseFrom: in.UseFrom, UseUntil: in.UseUntil,
	}, in.Cursor)
	if err != nil {
		return nil, l.rpcError(err)
	}
	out := &shoppb.NearbyCandidatesResponse{NextCursor: page.NextCursor}
	for _, item := range page.Items {
		out.Items = append(out.Items, &shoppb.NearbyCandidate{
			Shop: codec.EncodeRecord(item.Record), Distance: item.Distance, Cursor: item.Cursor,
		})
	}
	return out, nil
}

func (l *ShopLogic) Create(in *shoppb.WriteRequest) (*shoppb.ShopID, error) {
	if err := l.admin(); err != nil {
		return nil, err
	}
	patch, err := validatedPatch(in)
	if err != nil {
		return nil, err
	}
	if patch.Name == nil || patch.TypeID == nil || patch.Address == nil || patch.X == nil || patch.Y == nil {
		return nil, invalid("name, typeId, address, x and y are required")
	}
	id, err := l.service.Shops.Create(l.ctx, patch)
	if err != nil {
		return nil, l.rpcError(err)
	}
	return &shoppb.ShopID{Id: id}, nil
}

func (l *ShopLogic) Update(in *shoppb.WriteRequest) (*shoppb.Empty, error) {
	if err := l.admin(); err != nil {
		return nil, err
	}
	patch, err := validatedPatch(in)
	if err != nil {
		return nil, err
	}
	if in.Id == 0 || patch == (shop.Patch{}) {
		return nil, invalid("shop ID and at least one editable field are required")
	}
	return &shoppb.Empty{}, l.rpcError(l.service.Shops.Update(l.ctx, in.Id, patch))
}

func (l *ShopLogic) DailyUV(in *shoppb.UVRequest) (*shoppb.UVResponse, error) {
	if err := l.admin(); err != nil {
		return nil, err
	}
	day, err := shop.ParseUVDate(in.Date)
	if err != nil {
		return nil, invalid("date must use YYYY-MM-DD")
	}
	count, err := l.service.Shops.DailyUV(l.ctx, day, in.ShopId)
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, "UV temporarily unavailable")
	}
	return &shoppb.UVResponse{Count: count}, nil
}

func (l *ShopLogic) Exists(in *shoppb.ShopID) (*shoppb.ExistsResponse, error) {
	if in.Id == 0 {
		return nil, invalid("invalid shop ID")
	}
	exists, err := l.service.Shops.Exists(l.ctx, in.Id)
	if err != nil {
		return nil, l.rpcError(err)
	}
	return &shoppb.ExistsResponse{Exists: exists}, nil
}

func (l *ShopLogic) admin() error {
	id := l.userID()
	if id == 0 || id != l.service.AdminID {
		return status.Error(codes.PermissionDenied, "shop administrator required")
	}
	return nil
}

func (l *ShopLogic) userID() uint64 {
	ids := metadata.ValueFromIncomingContext(l.ctx, auth.UserIDMetadata)
	if len(ids) != 1 {
		return 0
	}
	id, _ := strconv.ParseUint(ids[0], 10, 64)
	return id
}

func validatedPatch(in *shoppb.WriteRequest) (shop.Patch, error) {
	patch := codec.DecodePatch(in)
	if err := binding.Validator.ValidateStruct(patch); err != nil {
		return patch, invalid("invalid shop fields")
	}
	for _, field := range []**string{&patch.Name, &patch.Address} {
		if *field == nil {
			continue
		}
		normalized := strings.TrimSpace(**field)
		if normalized == "" {
			return patch, invalid("name and address must not be blank")
		}
		*field = &normalized
	}
	return patch, nil
}

func invalid(message string) error { return status.Error(codes.InvalidArgument, message) }

func (l *ShopLogic) rpcError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, gorm.ErrRecordNotFound):
		return status.Error(codes.NotFound, "shop not found")
	case errors.Is(err, shop.ErrGeoChanged):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, shop.ErrUnknownType), errors.Is(err, shop.ErrCandidateQuery), errors.Is(err, shop.ErrCandidateCursor):
		return invalid(err.Error())
	default:
		logx.WithContext(l.ctx).Errorf("Shop operation: %v", err)
		return status.Error(codes.Unavailable, "shop service temporarily unavailable")
	}
}
