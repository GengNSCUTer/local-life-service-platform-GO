package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/app/payment/rpc/paymentpb"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/journalrpc"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestJournalSimulationBoundary(t *testing.T) {
	token := strings.Repeat("t", 32)
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs(auth.CallerTokenMetadata, token))
	authz := simulationAuth(token)
	calls := 0
	next := func(context.Context, any) (any, error) { calls++; return nil, nil }
	for _, tc := range []struct {
		ctx    context.Context
		method string
		want   codes.Code
	}{
		{ctx, paymentpb.Payment_BatchGetJournals_FullMethodName, codes.PermissionDenied},
		{t.Context(), paymentpb.Payment_Capture_FullMethodName, codes.PermissionDenied},
		{ctx, paymentpb.Payment_Capture_FullMethodName, codes.OK},
	} {
		_, err := authz(tc.ctx, nil, &grpc.UnaryServerInfo{FullMethod: tc.method}, next)
		if status.Code(err) != tc.want {
			t.Fatalf("%s: got %v", tc.method, err)
		}
	}
	info := &grpc.UnaryServerInfo{FullMethod: paymentpb.Payment_BatchGetJournals_FullMethodName}
	if _, err := journalAuth(ctx, nil, info, next); status.Code(err) != codes.Unauthenticated || calls != 1 {
		t.Fatalf("unverified caller access: calls=%d, err=%v", calls, err)
	}
	t.Setenv("HMDP_JOURNAL_RPC_LISTEN", "")
	stop, err := startJournalServer(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	t.Setenv("HMDP_JOURNAL_RPC_LISTEN", "127.0.0.1:18088")
	t.Setenv("HMDP_JOURNAL_RPC_TLS_DIR", "")
	t.Setenv("HMDP_KUBERNETES_PLAINTEXT", "true")
	if _, err := startJournalServer(nil, nil); err == nil {
		t.Fatal("plaintext listener enabled")
	}
}

type journalFixture struct{}

func (journalFixture) BatchGetJournals(ctx context.Context, ids []string) ([]journalrpc.Journal, error) {
	if err := journalrpc.ValidateBatch(ids); err != nil {
		// Use the real domain check, without a database.
		return payment.New(nil).BatchGetJournals(ctx, ids)
	}
	return []journalrpc.Journal{{
		ID: 42, PaymentID: ids[len(ids)-1], Channel: "simulated", MerchantID: "m", Currency: "CNY",
		Source: "reversal", Action: "reverse", ActionID: "39", ReversalOf: 39,
		OccurredAt: time.UnixMilli(1234), RecordedAt: time.UnixMilli(5678), AmountValid: true, DebitAmount: 500,
	}, {
		ID: 39, PaymentID: ids[len(ids)-1], Channel: "simulated", MerchantID: "m", Currency: "CNY",
		Source: "operational", Action: "capture", ActionID: "legacy",
		OccurredAtUnknown: true, OccurredAt: time.UnixMilli(1000), RecordedAt: time.UnixMilli(1000), AmountValid: true, DebitAmount: 500,
	}}, nil
}

// Issue short-lived certificates under one private test CA. All calls below
// use gRPC over in-memory connections with a real TLS handshake.
func journalIssuer(t *testing.T) func(x509.ExtKeyUsage, ...string) string {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "journal-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	must(err)
	serial := int64(1)
	return func(usage x509.ExtKeyUsage, dns ...string) string {
		t.Helper()
		serial++
		pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
		must(err)
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "trade.local"},
			NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, DNSNames: dns,
			ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature}
		cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, key)
		must(err)
		priv, err := x509.MarshalPKCS8PrivateKey(leafKey)
		must(err)
		dir := t.TempDir()
		write := func(name, typ string, der []byte) {
			must(os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0600))
		}
		write("ca.crt", "CERTIFICATE", root)
		write("tls.crt", "CERTIFICATE", cert)
		write("tls.key", "PRIVATE KEY", priv)
		return dir
	}
}

func TestJournalMTLS(t *testing.T) {
	issue := journalIssuer(t)
	t.Setenv("HMDP_JOURNAL_RPC_SERVER_NAME", "payment-journal.local")
	t.Setenv("HMDP_JOURNAL_RPC_TRADE_NAME", "trade.local")
	t.Setenv("HMDP_JOURNAL_RPC_TLS_DIR", issue(x509.ExtKeyUsageServerAuth, "payment-journal.local"))
	cfg, err := journalrpc.ServerTLSFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(64 << 10)
	server := newJournalServer(cfg, journalFixture{}, observability.NewRegistry())
	go func() { _ = server.Serve(lis) }()
	defer server.Stop()
	t.Setenv("HMDP_JOURNAL_RPC_TLS_DIR", issue(x509.ExtKeyUsageClientAuth, "trade.local"))
	client, err := journalrpc.ClientTLSFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	dial := func(t *testing.T, creds credentials.TransportCredentials) paymentpb.PaymentClient {
		t.Helper()
		conn, err := grpc.NewClient("passthrough:///journal", grpc.WithTransportCredentials(creds),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return paymentpb.NewPaymentClient(conn)
	}
	trade := dial(t, credentials.NewTLS(client))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ids := []string{rand.Text(), rand.Text()}
	req := &paymentpb.BatchGetJournalsRequest{PaymentIds: ids}
	resp, err := trade.BatchGetJournals(ctx, req)
	if err != nil || len(resp.Journals) != 2 || !resp.Journals[1].OccurredAtUnknown {
		t.Fatalf("read journals: %v, %v", resp, err)
	}
	row := resp.Journals[0]
	if row.Id != 42 || row.PaymentId != ids[1] || row.Channel != "simulated" || row.MerchantId != "m" ||
		row.Currency != "CNY" || row.Source != "reversal" || row.Action != "reverse" || row.ActionId != "39" ||
		row.ReversalOf != 39 || row.OccurredAtUnknown || row.OccurredAtUnixMs != 1234 || row.RecordedAtUnixMs != 5678 || !row.AmountValid || row.DebitAmount != 500 {
		t.Fatalf("response %+v", row)
	}
	for _, bad := range [][]string{nil, {"bad"}, {ids[0], ids[0]}, make([]string, 101)} {
		if _, err := trade.BatchGetJournals(ctx, &paymentpb.BatchGetJournalsRequest{PaymentIds: bad}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid request: %v", err)
		}
	}
	ctx = metadata.AppendToOutgoingContext(ctx, auth.CallerTokenMetadata, strings.Repeat("t", 32))
	_, get := trade.GetPayment(ctx, &paymentpb.PaymentID{})
	_, capture := trade.Capture(ctx, &paymentpb.CaptureRequest{})
	_, fail := trade.FailPayment(ctx, &paymentpb.FailPaymentRequest{})
	_, refund := trade.RequestRefund(ctx, &paymentpb.RefundRequest{})
	_, apply := trade.ApplyRefundResult(ctx, &paymentpb.RefundResultRequest{})
	for _, err := range []error{get, capture, fail, refund, apply} {
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("unexpected simulation access: %v", err)
		}
	}
	reject := func(t *testing.T, creds credentials.TransportCredentials) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if _, err := dial(t, creds).BatchGetJournals(ctx, req); status.Code(err) != codes.Unavailable {
			t.Fatalf("expected handshake failure, got %v", err)
		}
	}
	for name, dir := range map[string]string{
		"unlisted":  issue(x509.ExtKeyUsageClientAuth, "other.local"),
		"wildcard":  issue(x509.ExtKeyUsageClientAuth, "*.local"),
		"shared":    issue(x509.ExtKeyUsageClientAuth, "trade.local", "other.local"),
		"wrong_eku": issue(x509.ExtKeyUsageServerAuth, "trade.local"),
		"untrusted": journalIssuer(t)(x509.ExtKeyUsageClientAuth, "trade.local"),
	} {
		t.Run(name, func(t *testing.T) {
			c := client.Clone()
			cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
			if err != nil {
				t.Fatal(err)
			}
			c.Certificates = []tls.Certificate{cert}
			reject(t, credentials.NewTLS(c))
		})
	}
	t.Run("no_certificate", func(t *testing.T) {
		c := client.Clone()
		c.Certificates = nil
		reject(t, credentials.NewTLS(c))
	})
	t.Run("wrong_server_name", func(t *testing.T) {
		c := client.Clone()
		c.ServerName = "other.local"
		reject(t, credentials.NewTLS(c))
	})
	t.Run("TLS12", func(t *testing.T) {
		c := client.Clone()
		c.MinVersion, c.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
		reject(t, credentials.NewTLS(c))
	})
	t.Run("plaintext", func(t *testing.T) { reject(t, insecure.NewCredentials()) })
}
