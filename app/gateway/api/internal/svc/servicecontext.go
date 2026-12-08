package svc

import (
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/trade"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/zrpc"
)

type ServiceContext struct {
	User            user.User
	Shop            shop.Shop
	Trade           trade.Trade
	VoucherAdminID  uint64
	ShopAdminID     uint64
	Cache           *redis.Client
	CallerToken     string
	AuthCodeIPLimit int
}

func NewServiceContext(c config.Config) (*ServiceContext, func() error, error) {
	zrpc.DontLogClientContentForMethod(userpb.User_SendCode_FullMethodName)
	zrpc.DontLogClientContentForMethod(userpb.User_Login_FullMethodName)
	zrpc.DontLogClientContentForMethod(userpb.User_Logout_FullMethodName)
	client, err := zrpc.NewClient(c.UserRPC)
	if err != nil {
		return nil, nil, err
	}
	svc := &ServiceContext{
		User: user.NewUser(client), Cache: c.Redis.NewClient(), CallerToken: c.CallerToken, AuthCodeIPLimit: c.AuthCodeIPLimit,
		ShopAdminID: c.ShopAdminID, VoucherAdminID: c.VoucherAdminID,
	}
	closeClients := []func() error{client.Conn().Close, svc.Cache.Close}
	closeAll := func() error {
		var result error
		for _, close := range closeClients {
			result = errors.Join(result, close())
		}
		return result
	}
	if c.ShopRPC != nil {
		zrpc.DontLogClientContentForMethod(shoppb.Shop_Detail_FullMethodName)
		shops, err := zrpc.NewClient(*c.ShopRPC)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Shop = shop.NewShop(shops)
		closeClients = append(closeClients, shops.Conn().Close)
	}
	if c.TradeRPC != nil {
		zrpc.DontLogClientContentForMethod(tradepb.Trade_CreateVoucher_FullMethodName)
		trades, err := zrpc.NewClient(*c.TradeRPC)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Trade = trade.NewTrade(trades)
		closeClients = append(closeClients, trades.Conn().Close)
	}
	return svc, closeAll, nil
}
