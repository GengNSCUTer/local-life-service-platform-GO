package svc

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/gateway/api/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shop"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/shop/rpc/shoppb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/social/rpc/socialpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/trade"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/user"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/user/rpc/userpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	platform "github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/media"
	"github.com/redis/go-redis/v9"
	"github.com/zeromicro/go-zero/zrpc"
)

type ServiceContext struct {
	User            user.User
	Shop            shop.Shop
	Social          social.Social
	Upload          http.Handler
	Trade           trade.Trade
	VoucherAdminID  uint64
	ShopAdminID     uint64
	Cache           *redis.Client
	CallerToken     string
	AuthCodeIPLimit int
}

func NewServiceContext(c config.Config, registry *observability.Registry) (*ServiceContext, func() error, error) {
	zrpc.DontLogClientContentForMethod(userpb.User_SendCode_FullMethodName)
	zrpc.DontLogClientContentForMethod(userpb.User_Login_FullMethodName)
	zrpc.DontLogClientContentForMethod(userpb.User_Logout_FullMethodName)
	client, err := registry.NewRPCClient(c.UserRPC)
	if err != nil {
		return nil, nil, err
	}
	svc := &ServiceContext{
		User: user.NewUser(client), Cache: c.Redis.NewClient(), CallerToken: c.CallerToken, AuthCodeIPLimit: c.AuthCodeIPLimit,
		ShopAdminID: c.ShopAdminID, VoucherAdminID: c.VoucherAdminID,
	}
	registry.Redis("session", svc.Cache)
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
		zrpc.DontLogClientContentForMethod(shoppb.Shop_NearbyCandidates_FullMethodName)
		shops, err := registry.NewRPCClient(*c.ShopRPC)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Shop = shop.NewShop(shops)
		closeClients = append(closeClients, shops.Conn().Close)
	}
	if c.TradeRPC != nil {
		zrpc.DontLogClientContentForMethod(tradepb.Trade_BatchAvailableVouchers_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_CreateVoucher_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_CreateRedemptionVoucher_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_IssueVoucherCode_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_VerifyVoucher_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_RedeemVoucher_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetRedemptionReceipt_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GrantMerchantStaff_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_RevokeMerchantStaff_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetMerchantDailyReport_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_ClaimOffer_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_SubmitWithOffer_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_CreateReview_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_RecordExposure_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetShopDashboard_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_AnalyzeShop_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetShopAnalysisHistory_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_InterpretShopQuestion_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetExperimentReport_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetCampaignRules_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_DraftCampaign_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_PreviewCampaign_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_PublishCampaign_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_SubscribeRestock_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_UnsubscribeRestock_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_GetRestockSubscription_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_ListRestockAlerts_FullMethodName)
		zrpc.DontLogClientContentForMethod(tradepb.Trade_ClickRestockAlert_FullMethodName)
		trades, err := registry.NewRPCClient(*c.TradeRPC)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Trade = trade.NewTrade(trades)
		closeClients = append(closeClients, trades.Conn().Close)
	}
	if c.SocialRPC != nil {
		zrpc.DontLogClientContentForMethod(socialpb.Social_Publish_FullMethodName)
		zrpc.DontLogClientContentForMethod(socialpb.Social_CreateComment_FullMethodName)
		client, err := registry.NewRPCClient(*c.SocialRPC)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Social = social.NewSocial(client)
		closeClients = append(closeClients, client.Conn().Close)
	}
	if c.MediaLocal {
		mediaConfig := platform.Load()
		store, err := media.New(mediaConfig.MediaEndpoint, mediaConfig.MediaAccessKey, mediaConfig.MediaSecretKey, mediaConfig.MediaBucket, mediaConfig.MediaPublicURL)
		if err != nil {
			return nil, nil, errors.Join(err, closeAll())
		}
		svc.Upload = store.UploadHandler(slog.Default(), mediaConfig.MediaUploadLimit)
	}
	return svc, closeAll, nil
}
