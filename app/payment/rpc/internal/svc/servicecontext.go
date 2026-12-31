package svc

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
)

type ServiceContext struct {
	Payments *payment.Service
	Journals journalrpc.Reader
}
