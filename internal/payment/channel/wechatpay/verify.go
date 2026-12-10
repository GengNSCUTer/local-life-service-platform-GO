package wechatpay

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
)

var serialPattern = regexp.MustCompile(`^(?:[0-9A-Fa-f]{1,64}|PUB_KEY_ID_[0-9]{1,48})$`)
var merchantPattern = regexp.MustCompile(`^[0-9]{1,32}$`)
var appPattern = regexp.MustCompile(`^wx[A-Za-z0-9]{1,32}$`)

type Verifier struct {
	appID, merchant, preferred, directory string
	aead                                  cipher.AEAD
	now                                   func() time.Time
}

func LoadVerifier() (*Verifier, error) {
	dir := os.Getenv("WECHATPAY_VERIFY_DIR")
	apiKey, err := os.ReadFile(filepath.Join(dir, "api-v3-key"))
	if dir == "" || err != nil {
		return nil, errors.New("load WeChat Pay verification secret")
	}
	if len(apiKey) != 32 {
		return nil, errors.New("WeChat Pay API v3 key must be 32 bytes")
	}
	block, err := aes.NewCipher(apiKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	v := &Verifier{appID: os.Getenv("WECHATPAY_APP_ID"), merchant: os.Getenv("WECHATPAY_MERCHANT_ID"), preferred: os.Getenv("WECHATPAY_PLATFORM_SERIAL"), directory: dir, aead: aead, now: time.Now}
	if !merchantPattern.MatchString(v.merchant) || !appPattern.MatchString(v.appID) {
		return nil, errors.New("invalid WeChat Pay merchant or app ID")
	}
	if _, err := v.key(v.preferred); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *Verifier) key(serial string) (*rsa.PublicKey, error) {
	if !serialPattern.MatchString(serial) {
		return nil, errors.New("invalid WeChat Pay certificate or key ID")
	}
	contents, err := os.ReadFile(filepath.Join(v.directory, serial+".pem"))
	if err != nil {
		return nil, errors.New("unrecognized WeChat Pay certificate or key ID")
	}
	block, _ := pem.Decode(contents)
	if block == nil {
		return nil, errors.New("invalid WeChat Pay platform PEM")
	}
	var public any
	if strings.HasPrefix(serial, "PUB_KEY_ID_") && block.Type == "PUBLIC KEY" {
		public, err = x509.ParsePKIXPublicKey(block.Bytes)
	} else if block.Type == "CERTIFICATE" {
		var cert *x509.Certificate
		cert, err = x509.ParseCertificate(block.Bytes)
		if err == nil && strings.EqualFold(cert.SerialNumber.Text(16), serial) && !v.now().Before(cert.NotBefore) && v.now().Before(cert.NotAfter) {
			public = cert.PublicKey
		}
	}
	key, ok := public.(*rsa.PublicKey)
	if err != nil || !ok || key.N.BitLen() < 2048 {
		return nil, errors.New("invalid or expired WeChat Pay platform key")
	}
	return key, nil
}

func (v *Verifier) signature(header http.Header, body []byte) error {
	for _, field := range []string{"Wechatpay-Timestamp", "Wechatpay-Nonce", "Wechatpay-Serial", "Wechatpay-Signature"} {
		if len(header.Values(field)) != 1 {
			return errors.New("missing or duplicate WeChat Pay signature header")
		}
	}
	timestamp := header.Get("Wechatpay-Timestamp")
	nonce := header.Get("Wechatpay-Nonce")
	epoch, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || len(nonce) < 1 || len(nonce) > 128 {
		return errors.New("invalid WeChat Pay signature metadata")
	}
	now := v.now().Unix()
	if epoch < now-300 || epoch > now+300 {
		return errors.New("WeChat Pay signature timestamp outside verification window")
	}
	key, err := v.key(header.Get("Wechatpay-Serial"))
	if err != nil {
		return err
	}
	signature, err := base64.StdEncoding.DecodeString(header.Get("Wechatpay-Signature"))
	if err != nil {
		return err
	}
	digest := sha256.Sum256(fmt.Appendf(nil, "%s\n%s\n%s\n", timestamp, nonce, body))
	return rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature)
}

func (v *Verifier) Verify(header http.Header, body []byte) (channel.Notification, error) {
	var n channel.Notification
	if err := v.signature(header, body); err != nil {
		return n, err
	}
	var envelope struct {
		ID       string `json:"id"`
		Event    string `json:"event_type"`
		Type     string `json:"resource_type"`
		Resource struct {
			Algorithm  string `json:"algorithm"`
			Nonce      string `json:"nonce"`
			AAD        string `json:"associated_data"`
			Ciphertext string `json:"ciphertext"`
		} `json:"resource"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return n, err
	}
	r := envelope.Resource
	if envelope.Type != "encrypt-resource" || r.Algorithm != "AEAD_AES_256_GCM" || len(r.Nonce) != v.aead.NonceSize() {
		return n, channel.ErrInvalid
	}
	data, err := base64.StdEncoding.DecodeString(r.Ciphertext)
	if err != nil {
		return n, err
	}
	plain, err := v.aead.Open(nil, []byte(r.Nonce), data, []byte(r.AAD))
	if err != nil {
		return n, err
	}
	n.ID = envelope.ID
	switch envelope.Event {
	case "TRANSACTION.SUCCESS":
		var payload paymentData
		if err := json.Unmarshal(plain, &payload); err != nil {
			return n, err
		}
		n.Payment, err = payload.result(v.appID, v.merchant)
	case "REFUND.SUCCESS", "REFUND.CLOSED", "REFUND.ABNORMAL":
		var payload refundData
		if err := json.Unmarshal(plain, &payload); err != nil {
			return n, err
		}
		if payload.Merchant != v.merchant {
			return n, channel.ErrInvalid
		}
		result, resultErr := payload.result("CNY")
		expected := map[string]string{"REFUND.SUCCESS": channel.Refunded, "REFUND.CLOSED": channel.Failed, "REFUND.ABNORMAL": channel.Processing}
		if resultErr != nil || result.Status != expected[envelope.Event] {
			return n, channel.ErrInvalid
		}
		n.Refund = &result
	default:
		return n, channel.ErrInvalid
	}
	return n, err
}

func LoadClient() (*Client, error) {
	v, err := LoadVerifier()
	if err != nil {
		return nil, err
	}
	dir := os.Getenv("WECHATPAY_SIGN_DIR")
	private, err := os.ReadFile(filepath.Join(dir, "merchant-key.pem"))
	if dir == "" || err != nil {
		return nil, errors.New("load WeChat Pay merchant signing key")
	}
	block, _ := pem.Decode(private)
	if block == nil {
		return nil, errors.New("invalid WeChat Pay merchant key PEM")
	}
	var key any
	switch block.Type {
	case "PRIVATE KEY":
		key, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	case "RSA PRIVATE KEY":
		key, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	}
	rsaKey, ok := key.(*rsa.PrivateKey)
	if err != nil || !ok || rsaKey.N.BitLen() < 2048 {
		return nil, errors.New("invalid WeChat Pay merchant key")
	}
	serial := os.Getenv("WECHATPAY_MERCHANT_SERIAL")
	notify := os.Getenv("WECHATPAY_NOTIFY_URL")
	target, err := http.NewRequest(http.MethodPost, notify, nil)
	if !serialPattern.MatchString(serial) || strings.HasPrefix(serial, "PUB_KEY_ID_") || err != nil || target.URL.Scheme != "https" || target.URL.Hostname() == "" || target.URL.User != nil || target.URL.RawQuery != "" || target.URL.Fragment != "" || target.URL.Path != "/payment/callback/wechatpay" {
		return nil, errors.New("invalid WeChat Pay merchant serial or HTTPS notification URL")
	}
	return &Client{appID: v.appID, merchant: v.merchant, serial: serial, notifyURL: notify, base: apiURL, key: rsaKey, verify: v, http: &http.Client{Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) MerchantID() string { return c.merchant }
