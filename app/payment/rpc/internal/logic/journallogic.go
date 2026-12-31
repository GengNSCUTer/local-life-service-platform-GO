package logic

import (
	"context"
	"errors"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/internal/svc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/zeromicro/go-zero/core/logx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type JournalLogic struct {
	ctx    context.Context
	reader journalrpc.Reader
}

func NewBatchGetJournalsLogic(ctx context.Context, s *svc.ServiceContext) *JournalLogic {
	return &JournalLogic{ctx: ctx, reader: s.Journals}
}

func (l *JournalLogic) BatchGetJournals(in *paymentpb.BatchGetJournalsRequest) (*paymentpb.BatchGetJournalsResponse, error) {
	if l.reader == nil {
		return nil, status.Error(codes.PermissionDenied, "journal listener required")
	}
	rows, err := l.reader.BatchGetJournals(l.ctx, in.GetPaymentIds())
	if errors.Is(err, journalrpc.ErrInvalidBatch) {
		return nil, status.Error(codes.InvalidArgument, journalrpc.ErrInvalidBatch.Error())
	}
	if err != nil {
		reason := "storage_error"
		switch {
		case errors.Is(err, context.Canceled):
			reason = "canceled"
		case errors.Is(err, context.DeadlineExceeded):
			reason = "deadline_exceeded"
		}
		logx.WithContext(l.ctx).Errorf("read Payment journals: %s", reason)
		return nil, status.Error(codes.Unavailable, "Payment journals unavailable")
	}
	resp := &paymentpb.BatchGetJournalsResponse{Journals: make([]*paymentpb.Journal, 0, len(rows))}
	for _, j := range rows {
		resp.Journals = append(resp.Journals, &paymentpb.Journal{
			Id: j.ID, PaymentId: j.PaymentID, Channel: j.Channel, MerchantId: j.MerchantID,
			Currency: j.Currency, Source: j.Source, Action: j.Action, ActionId: j.ActionID,
			ReversalOf: j.ReversalOf, DebitAmount: j.DebitAmount, AmountValid: j.AmountValid,
			OccurredAtUnknown: j.OccurredAtUnknown,
			OccurredAtUnixMs:  j.OccurredAt.UnixMilli(), RecordedAtUnixMs: j.RecordedAt.UnixMilli(),
		})
	}
	return resp, nil
}
