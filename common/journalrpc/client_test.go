package journalrpc

import (
	"crypto/rand"
	"errors"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
)

func TestJournalBatchValidation(t *testing.T) {
	ids := make([]string, MaxBatch+1)
	for i := range ids {
		ids[i] = rand.Text()
	}
	for _, batch := range [][]string{nil, {}, {"bad"}, {ids[0], ids[0]}, ids} {
		if err := ValidateBatch(batch); !errors.Is(err, ErrInvalidBatch) {
			t.Errorf("invalid batch len %d: %v", len(batch), err)
		}
	}
	for _, n := range []int{1, 100} {
		if err := ValidateBatch(ids[:n]); err != nil {
			t.Errorf("valid batch len %d: %v", n, err)
		}
	}
}

func TestJournalDecodeByID(t *testing.T) {
	ids := []string{rand.Text(), rand.Text(), rand.Text()}
	j := &paymentpb.Journal{Id: 8, PaymentId: ids[1], ReversalOf: 7, Source: "reversal",
		OccurredAtUnixMs: 1234, RecordedAtUnixMs: 3456, DebitAmount: 321, AmountValid: true}
	got, err := decode(ids, []*paymentpb.Journal{
		j, {Id: 7, PaymentId: ids[1], OccurredAtUnknown: true}, {Id: 4, PaymentId: ids[0]},
	})
	if err != nil || len(got) != 3 || got[0].PaymentID != ids[1] || got[0].ReversalOf != 7 ||
		got[0].RecordedAt != time.UnixMilli(3456).UTC() || got[0].OccurredAt != time.UnixMilli(1234).UTC() ||
		got[0].DebitAmount != 321 || !got[0].AmountValid || got[1].AmountValid || !got[1].OccurredAtUnknown || got[2].PaymentID != ids[0] {
		t.Fatalf("decoded %+v, %v", got, err)
	}
	for _, rows := range [][]*paymentpb.Journal{
		{nil}, {j, j}, {j, {PaymentId: ids[0]}}, {j, {Id: 4, PaymentId: rand.Text()}},
	} {
		if got, err := decode(ids, rows); got != nil || err == nil {
			t.Fatalf("unexpected or duplicate identity accepted: %+v, %v", got, err)
		}
	}
}

func TestJournalClientDisabledOrMisconfigured(t *testing.T) {
	t.Setenv("HMDP_JOURNAL_RPC_TARGET", "")
	if client, err := NewClientFromEnv(); client != nil || err != nil {
		t.Fatalf("default client = %v, %v", client, err)
	}
	t.Setenv("HMDP_JOURNAL_RPC_TARGET", "127.0.0.1:18088")
	t.Setenv("HMDP_KUBERNETES_PLAINTEXT", "true")
	t.Setenv("HMDP_JOURNAL_RPC_TLS_DIR", "")
	if client, err := NewClientFromEnv(); client != nil || err == nil {
		t.Fatal("enabled journal client accepted plaintext")
	}
}
