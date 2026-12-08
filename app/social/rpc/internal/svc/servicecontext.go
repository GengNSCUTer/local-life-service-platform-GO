package svc

import (
	"context"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"google.golang.org/grpc/metadata"
)

type ServiceContext struct{ Social *social.Service }

type Accounts struct {
	User  user.User
	Shop  shop.Shop
	Token string
}

func (a Accounts) Context(ctx context.Context) context.Context {
	md := metadata.Pairs(auth.CallerTokenMetadata, a.Token)
	if ids := metadata.ValueFromIncomingContext(ctx, auth.RequestIDMetadata); len(ids) == 1 {
		md.Set(auth.RequestIDMetadata, ids[0])
	}
	return metadata.NewOutgoingContext(ctx, md)
}

func (a Accounts) Exists(ctx context.Context, id uint64) (bool, error) {
	result, err := a.User.Exists(a.Context(ctx), &user.GetProfileRequest{Id: id})
	return result.GetExists(), err
}

func (a Accounts) Batch(ctx context.Context, ids []uint64) (map[uint64]auth.Profile, error) {
	result, err := a.User.BatchGetPublicProfiles(a.Context(ctx), &user.BatchProfilesRequest{Ids: ids})
	if err != nil {
		return nil, err
	}
	rows := make(map[uint64]auth.Profile, len(result.Profiles))
	for _, row := range result.Profiles {
		rows[row.Id] = auth.Profile{ID: row.Id, NickName: row.NickName, Icon: row.Icon}
	}
	return rows, nil
}

func (a Accounts) ShopExists(ctx context.Context, id uint64) (bool, error) {
	result, err := a.Shop.Exists(a.Context(ctx), &shop.ShopID{Id: id})
	return result.GetExists(), err
}
