package wechatpay

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel"
)

const Name = "wechatpay"
const apiURL = "https://api.mch.weixin.qq.com"
const maxResponse = 1 << 20

type Client struct {
	appID, merchant, serial, notifyURL, base string
	key                                      *rsa.PrivateKey
	verify                                   *Verifier
	http                                     *http.Client
}

type amount struct {
	Total    uint64 `json:"total"`
	Refund   uint64 `json:"refund,omitempty"`
	Currency string `json:"currency"`
}

type paymentData struct {
	AppID     string    `json:"appid"`
	Merchant  string    `json:"mchid"`
	OrderID   string    `json:"out_trade_no"`
	Reference string    `json:"transaction_id"`
	SuccessAt time.Time `json:"success_time"`
	Status    string    `json:"trade_state"`
	Amount    amount    `json:"amount"`
}

func (p paymentData) result(appID, merchant string) (channel.PaymentResult, error) {
	if p.AppID != appID || p.Merchant != merchant || p.OrderID == "" {
		return channel.PaymentResult{}, channel.ErrInvalid
	}
	statuses := map[string]string{"SUCCESS": channel.Paid, "REFUND": channel.Paid, "NOTPAY": channel.Unpaid, "USERPAYING": channel.Processing, "CLOSED": channel.Closed, "REVOKED": channel.Closed, "PAYERROR": channel.Failed}
	status := statuses[p.Status]
	if status == "" {
		return channel.PaymentResult{}, channel.ErrUnknown
	}
	return channel.PaymentResult{OrderID: p.OrderID, Amount: p.Amount.Total, Currency: p.Amount.Currency, Status: status, Reference: p.Reference, OccurredAt: p.SuccessAt}, nil
}

type refundData struct {
	Merchant             string    `json:"mchid"`
	OrderID              string    `json:"out_trade_no"`
	RefundID             string    `json:"out_refund_no"`
	TransactionReference string    `json:"transaction_id"`
	Reference            string    `json:"refund_id"`
	SuccessAt            time.Time `json:"success_time"`
	Status               string    `json:"status"`
	NotifyStatus         string    `json:"refund_status"`
	Amount               amount    `json:"amount"`
}

func (r refundData) result(currency string) (channel.RefundResult, error) {
	if r.Status == "" {
		r.Status = r.NotifyStatus
	}
	statuses := map[string]string{"SUCCESS": channel.Refunded, "CLOSED": channel.Failed, "PROCESSING": channel.Processing, "ABNORMAL": channel.Processing}
	status := statuses[r.Status]
	if status == "" {
		return channel.RefundResult{}, channel.ErrUnknown
	}
	if r.Amount.Currency != "" {
		currency = r.Amount.Currency
	}
	return channel.RefundResult{RefundID: r.RefundID, Total: r.Amount.Total, TransactionReference: r.TransactionReference, PaymentResult: channel.PaymentResult{OrderID: r.OrderID, Amount: r.Amount.Refund, Currency: currency, Status: status, Reference: r.Reference, OccurredAt: r.SuccessAt}}, nil
}

func (c *Client) CreatePayment(ctx context.Context, order channel.Order) (string, error) {
	request := struct {
		AppID       string `json:"appid"`
		Merchant    string `json:"mchid"`
		Description string `json:"description"`
		OrderID     string `json:"out_trade_no"`
		NotifyURL   string `json:"notify_url"`
		Expires     string `json:"time_expire"`
		Amount      amount `json:"amount"`
	}{c.appID, c.merchant, "本地生活优惠券", order.ID, c.notifyURL, order.Expires.Format(time.RFC3339), amount{Total: order.Amount, Currency: order.Currency}}
	var out struct {
		URL string `json:"code_url"`
	}
	if err := c.request(ctx, http.MethodPost, "/v3/pay/transactions/native", request, &out); err != nil {
		return "", err
	}
	address, err := url.Parse(out.URL)
	if err != nil || address.Scheme != "weixin" || address.Host != "wxpay" || len(out.URL) > 512 {
		return "", channel.ErrInvalid
	}
	return out.URL, nil
}

func (c *Client) QueryPayment(ctx context.Context, id string) (channel.PaymentResult, error) {
	var out paymentData
	path := "/v3/pay/transactions/out-trade-no/" + url.PathEscape(id) + "?mchid=" + url.QueryEscape(c.merchant)
	if err := c.request(ctx, http.MethodGet, path, nil, &out); err != nil {
		return channel.PaymentResult{}, err
	}
	return out.result(c.appID, c.merchant)
}

func (c *Client) ClosePayment(ctx context.Context, id string) error {
	return c.request(ctx, http.MethodPost, "/v3/pay/transactions/out-trade-no/"+url.PathEscape(id)+"/close", map[string]string{"mchid": c.merchant}, nil)
}

func (c *Client) CreateRefund(ctx context.Context, refund channel.Refund) (channel.RefundResult, error) {
	payload := struct {
		OrderID   string `json:"out_trade_no"`
		RefundID  string `json:"out_refund_no"`
		NotifyURL string `json:"notify_url"`
		Amount    amount `json:"amount"`
	}{refund.Order.ID, refund.ID, c.notifyURL, amount{Total: refund.Order.Amount, Refund: refund.Amount, Currency: refund.Order.Currency}}
	var out refundData
	if err := c.request(ctx, http.MethodPost, "/v3/refund/domestic/refunds", payload, &out); err != nil {
		return channel.RefundResult{}, err
	}
	return out.result(refund.Order.Currency)
}

func (c *Client) QueryRefund(ctx context.Context, id string) (channel.RefundResult, error) {
	var out refundData
	if err := c.request(ctx, http.MethodGet, "/v3/refund/domestic/refunds/"+url.PathEscape(id), nil, &out); err != nil {
		return channel.RefundResult{}, err
	}
	return out.result("CNY")
}

func (c *Client) send(ctx context.Context, method, path string, input any) (*http.Response, error) {
	var body []byte
	if input != nil {
		var err error
		body, err = json.Marshal(input)
		if err != nil {
			return nil, err
		}
	}
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	nonce := rand.Text()
	signed := sha256.Sum256(fmt.Appendf(nil, "%s\n%s\n%s\n%s\n%s\n", method, path, timestamp, nonce, body))
	signature, err := rsa.SignPKCS1v15(rand.Reader, c.key, crypto.SHA256, signed[:])
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Wechatpay-Serial", c.verify.preferred)
	req.Header.Set("Authorization", fmt.Sprintf(`WECHATPAY2-SHA256-RSA2048 mchid="%s",nonce_str="%s",timestamp="%s",serial_no="%s",signature="%s"`, c.merchant, nonce, timestamp, c.serial, base64.StdEncoding.EncodeToString(signature)))
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: transport error", channel.ErrUnknown)
	}
	return res, nil
}

func (c *Client) request(ctx context.Context, method, path string, input, output any) error {
	res, err := c.send(ctx, method, path, input)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil || len(data) > maxResponse {
		return channel.ErrUnknown
	}
	success := res.StatusCode >= 200 && res.StatusCode < 300
	if res.Header.Get("Wechatpay-Signature") != "" || (success && (res.StatusCode != http.StatusNoContent || len(data) != 0)) {
		if err := c.verify.signature(res.Header, data); err != nil {
			return fmt.Errorf("%w: response signature", channel.ErrUnknown)
		}
	}
	if success {
		if output == nil {
			return nil
		}
		return json.Unmarshal(data, output)
	}
	var response struct {
		Code string `json:"code"`
	}
	if res.TLS != nil && json.Unmarshal(data, &response) == nil && res.StatusCode == http.StatusNotFound &&
		(response.Code == "ORDER_NOT_EXIST" || response.Code == "RESOURCE_NOT_EXISTS" || response.Code == "RESOURCE_NOT_EXIST") && method == http.MethodGet {
		return channel.ErrNotFound
	}
	return fmt.Errorf("%w: HTTP %d", channel.ErrUnknown, res.StatusCode)
}
