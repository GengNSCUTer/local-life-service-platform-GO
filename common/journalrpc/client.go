package journalrpc

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type Client struct {
	conn *grpc.ClientConn
}

// NewClientFromEnv returns nil, nil when Trade has no journal target.
func NewClientFromEnv() (*Client, error) {
	target := os.Getenv("HMDP_JOURNAL_RPC_TARGET")
	if target == "" {
		return nil, nil
	}
	if host, port, err := net.SplitHostPort(target); err != nil || host == "" || port == "" {
		return nil, errors.New("HMDP_JOURNAL_RPC_TARGET must be host:port")
	}
	cfg, err := ClientTLSFromEnv()
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient("passthrough:///"+target, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) BatchGetJournals(ctx context.Context, ids []string) ([]Journal, error) {
	if err := ValidateBatch(ids); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := paymentpb.NewPaymentClient(c.conn).BatchGetJournals(ctx, &paymentpb.BatchGetJournalsRequest{PaymentIds: ids})
	if err != nil {
		return nil, err
	}
	return decode(ids, resp.Journals)
}

func decode(ids []string, rows []*paymentpb.Journal) ([]Journal, error) {
	out := make([]Journal, 0, len(rows))
	seen := make(map[uint64]bool, len(rows))
	for _, j := range rows {
		if j.GetId() == 0 || seen[j.Id] || !slices.Contains(ids, j.PaymentId) {
			return nil, errors.New("unexpected Payment journal identity")
		}
		seen[j.Id] = true
		out = append(out, Journal{
			ID: j.Id, PaymentID: j.PaymentId, Channel: j.Channel, MerchantID: j.MerchantId,
			Currency: j.Currency, Source: j.Source, Action: j.Action, ActionID: j.ActionId,
			ReversalOf: j.ReversalOf, DebitAmount: j.DebitAmount, AmountValid: j.AmountValid && j.DebitAmount > 0,
			OccurredAtUnknown: j.OccurredAtUnknown,
			OccurredAt:        time.UnixMilli(j.OccurredAtUnixMs).UTC(), RecordedAt: time.UnixMilli(j.RecordedAtUnixMs).UTC(),
		})
	}
	return out, nil
}
