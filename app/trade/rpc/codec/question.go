package codec

import (
	pb "github.com/GengNSCUTer/local-life-service-platform-GO/app/trade/rpc/tradepb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

func EncodeIntent(i merchantinsight.Intent) *pb.ShopQuestionIntent {
	return &pb.ShopQuestionIntent{Metric: i.Metric, Operation: i.Operation, Period: i.Period}
}
func DecodeIntent(i *pb.ShopQuestionIntent) (merchantinsight.Intent, bool) {
	if i == nil || len(i.ProtoReflect().GetUnknown()) != 0 {
		return merchantinsight.Intent{}, false
	}
	out := merchantinsight.Intent{Metric: i.Metric, Operation: i.Operation, Period: i.Period}
	return out, merchantinsight.ValidIntent(out)
}
