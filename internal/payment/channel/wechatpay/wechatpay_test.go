package wechatpay

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
)

func signingHeaders(t *testing.T, key *rsa.PrivateKey, serial string, now time.Time, body []byte) http.Header {
	t.Helper()
	nonce, timestamp := "fixture-nonce", fmt.Sprint(now.Unix())
	digest := sha256.Sum256(fmt.Appendf(nil, "%s\n%s\n%s\n", timestamp, nonce, body))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	h := make(http.Header)
	h.Set("Wechatpay-Serial", serial)
	h.Set("Wechatpay-Nonce", nonce)
	h.Set("Wechatpay-Timestamp", timestamp)
	h.Set("Wechatpay-Signature", base64.StdEncoding.EncodeToString(signature))
	return h
}

func TestWechatPaySignaturesAndNativeAPI(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	dir := t.TempDir()
	oldKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	const oldSerial, newSerial = "AA", "PUB_KEY_ID_12345"
	cert := &x509.Certificate{SerialNumber: big.NewInt(170), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &oldKey.PublicKey, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	public, err := x509.MarshalPKIXPublicKey(&newKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	for serial, block := range map[string]pem.Block{oldSerial: {Type: "CERTIFICATE", Bytes: der}, newSerial: {Type: "PUBLIC KEY", Bytes: public}} {
		if err := os.WriteFile(filepath.Join(dir, serial+".pem"), pem.EncodeToMemory(&block), 0600); err != nil {
			t.Fatal(err)
		}
	}
	block, err := aes.NewCipher([]byte(strings.Repeat("A", 32)))
	if err != nil {
		t.Fatal(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	verify := &Verifier{appID: "wxfixture", merchant: "12345", directory: dir, preferred: newSerial, aead: gcm, now: func() time.Time { return now }}
	orderJSON := `{"appid":"wxfixture","mchid":"12345","out_trade_no":"TEST","transaction_id":"CAPTURE","trade_state":"SUCCESS","amount":{"total":1350,"currency":"CNY"}}`
	refundJSON := `{"mchid":"12345","out_trade_no":"TEST","transaction_id":"CAPTURE","out_refund_no":"REF","refund_id":"WXREF","refund_status":"SUCCESS","amount":{"total":1350,"refund":300}}`
	noticeBody := func(event, plain string) []byte {
		t.Helper()
		nonce, aad := "123456789abc", "fixture"
		ciphertext := gcm.Seal(nil, []byte(nonce), []byte(plain), []byte(aad))
		body, err := json.Marshal(map[string]any{"id": "notice-1", "event_type": event, "resource_type": "encrypt-resource", "resource": map[string]string{"algorithm": "AEAD_AES_256_GCM", "nonce": nonce, "associated_data": aad, "ciphertext": base64.StdEncoding.EncodeToString(ciphertext)}})
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	body := noticeBody("TRANSACTION.SUCCESS", orderJSON)
	for serial, key := range map[string]*rsa.PrivateKey{oldSerial: oldKey, newSerial: newKey} {
		headers := signingHeaders(t, key, serial, now, body)
		notice, err := verify.Verify(headers, body)
		if err != nil || notice.Payment.Amount != 1350 || notice.Payment.Reference != "CAPTURE" {
			t.Fatalf("valid notification %s: %+v %v", serial, notice, err)
		}
		if _, err := verify.Verify(headers, append(append([]byte(nil), body...), ' ')); err == nil {
			t.Fatal("modified raw body passed validation")
		}
	}
	if _, err := verify.Verify(signingHeaders(t, newKey, newSerial, now.Add(-301*time.Second), body), body); err == nil {
		t.Fatal("expired timestamp accepted")
	}
	if _, err := verify.Verify(signingHeaders(t, newKey, oldSerial, now, body), body); err == nil {
		t.Fatal("wrong signing key accepted")
	}
	if _, err := verify.Verify(signingHeaders(t, newKey, "PUB_KEY_ID_0", now, body), body); err == nil {
		t.Fatal("unknown signing key accepted")
	}
	wrong := noticeBody("TRANSACTION.SUCCESS", strings.Replace(orderJSON, "12345", "99999", 1))
	if _, err := verify.Verify(signingHeaders(t, newKey, newSerial, now, wrong), wrong); !errors.Is(err, channel.ErrInvalid) {
		t.Fatalf("wrong merchant: %v", err)
	}
	body = noticeBody("REFUND.SUCCESS", refundJSON)
	notice, err := verify.Verify(signingHeaders(t, newKey, newSerial, now, body), body)
	if err != nil || notice.Refund == nil || notice.Refund.Amount != 300 || notice.Refund.TransactionReference != "CAPTURE" {
		t.Fatalf("refund callback: %+v %v", notice, err)
	}
	if err := os.Remove(filepath.Join(dir, oldSerial+".pem")); err != nil {
		t.Fatal(err)
	}
	if _, err := verify.Verify(signingHeaders(t, oldKey, oldSerial, now, body), body); err == nil {
		t.Fatal("retired certificate was accepted")
	}

	const bill = "header\nfixture data\n"
	billDigest := sha1.Sum([]byte(bill))
	var badDigest atomic.Bool
	field := regexp.MustCompile(`([a-z_]+)="([^"]+)"`)
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		auth := map[string]string{}
		for _, match := range field.FindAllStringSubmatch(r.Header.Get("Authorization"), -1) {
			auth[match[1]] = match[2]
		}
		digest := sha256.Sum256(fmt.Appendf(nil, "%s\n%s\n%s\n%s\n%s\n", r.Method, r.URL.RequestURI(), auth["timestamp"], auth["nonce_str"], raw))
		signature, err := base64.StdEncoding.DecodeString(auth["signature"])
		if err != nil || auth["mchid"] != "12345" || auth["serial_no"] != "AA" || rsa.VerifyPKCS1v15(&oldKey.PublicKey, crypto.SHA256, digest[:], signature) != nil {
			t.Error("invalid merchant request signature")
			w.WriteHeader(401)
			return
		}
		var reply string
		code := http.StatusOK
		switch r.Method + " " + r.URL.Path {
		case "GET /v3/bill/tradebill", "GET /v3/bill/fundflowbill":
			digest := billDigest
			if badDigest.Load() {
				digest[0] ^= 1
			}
			reply = fmt.Sprintf(`{"hash_type":"SHA1","hash_value":"%x","download_url":"https://%s/v3/billdownload/file?token=test"}`, digest, r.Host)
		case "GET /v3/billdownload/file":
			_, _ = io.WriteString(w, bill)
			return
		case "POST /v3/pay/transactions/native":
			reply = `{"code_url":"weixin://wxpay/bizpayurl?pr=TEST"}`
		case "GET /v3/pay/transactions/out-trade-no/TEST":
			reply = orderJSON
		case "POST /v3/pay/transactions/out-trade-no/TEST/close":
			w.WriteHeader(http.StatusNoContent)
			return
		case "POST /v3/refund/domestic/refunds", "GET /v3/refund/domestic/refunds/REF":
			reply = strings.Replace(refundJSON, "refund_status", "status", 1)
		case "GET /v3/refund/domestic/refunds/MISSING":
			code = 404
			reply = `{"code":"RESOURCE_NOT_EXISTS"}`
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
			return
		}
		for k, v := range signingHeaders(t, newKey, newSerial, now, []byte(reply)) {
			w.Header()[k] = v
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, reply)
	}))
	defer api.Close()
	client := &Client{appID: "wxfixture", merchant: "12345", serial: "AA", notifyURL: "https://fixture.invalid/payment/callback/wechatpay", base: api.URL, key: oldKey, verify: verify, http: api.Client()}
	order := channel.Order{ID: "TEST", Amount: 1350, Currency: "CNY", Expires: now.Add(time.Hour)}
	if url, err := client.CreatePayment(t.Context(), order); err != nil || url == "" {
		t.Fatalf("prepay: %q %v", url, err)
	}
	if result, err := client.QueryPayment(t.Context(), "TEST"); err != nil || result.Status != channel.Paid {
		t.Fatalf("query: %+v %v", result, err)
	}
	if err := client.ClosePayment(t.Context(), "TEST"); err != nil {
		t.Fatal(err)
	}
	if result, err := client.CreateRefund(t.Context(), channel.Refund{ID: "REF", Order: order, Amount: 300}); err != nil || result.Status != channel.Refunded {
		t.Fatalf("submit refund: %+v %v", result, err)
	}
	if result, err := client.QueryRefund(t.Context(), "REF"); err != nil || result.Amount != 300 {
		t.Fatalf("query refund: %+v %v", result, err)
	}
	files, err := client.DownloadBills(t.Context(), "2026-12-09", "BASIC")
	if err != nil || string(files.Trade) != bill || string(files.Fund) != bill || files.Merchant != "12345" || files.DownloadedAt.IsZero() {
		t.Fatalf("bill download: %+v %v", files, err)
	}
	badDigest.Store(true)
	if _, err := client.DownloadBills(t.Context(), "2026-12-09", "BASIC"); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("invalid bill checksum: %v", err)
	}
	if _, err := client.QueryRefund(t.Context(), "MISSING"); !errors.Is(err, channel.ErrNotFound) {
		t.Fatalf("signed not found: %v", err)
	}
}
