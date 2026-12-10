package wechatpay

import (
	"bytes"
	"context"
	"crypto/sha1" // Required by the WeChat Pay API v3 bill metadata protocol.
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

const maxBillBytes = 32 << 20

type BillFiles struct {
	Merchant     string
	Trade        []byte
	Fund         []byte
	DownloadedAt time.Time
}

func (c *Client) DownloadBills(ctx context.Context, date, account string) (BillFiles, error) {
	if _, err := time.Parse(time.DateOnly, date); err != nil {
		return BillFiles{}, err
	}
	switch account {
	case "BASIC", "OPERATION", "FEES":
	default:
		return BillFiles{}, errors.New("invalid WeChat Pay fund account")
	}
	scope := url.Values{"bill_date": {date}}
	scope.Set("bill_type", "ALL")
	trade, err := c.downloadBill(ctx, "/v3/bill/tradebill?"+scope.Encode())
	if err != nil {
		return BillFiles{}, fmt.Errorf("trade bill: %w", err)
	}
	scope.Del("bill_type")
	scope.Set("account_type", account)
	fund, err := c.downloadBill(ctx, "/v3/bill/fundflowbill?"+scope.Encode())
	if err != nil {
		return BillFiles{}, fmt.Errorf("fund bill: %w", err)
	}
	return BillFiles{Merchant: c.merchant, Trade: trade, Fund: fund, DownloadedAt: time.Now().UTC()}, nil
}

func (c *Client) downloadBill(ctx context.Context, path string) ([]byte, error) {
	var metadata struct {
		HashType  string `json:"hash_type"`
		HashValue string `json:"hash_value"`
		URL       string `json:"download_url"`
	}
	if err := c.request(ctx, http.MethodGet, path, nil, &metadata); err != nil {
		return nil, err
	}
	signedHash, err := hex.DecodeString(metadata.HashValue)
	if err != nil || metadata.HashType != "SHA1" || len(signedHash) != sha1.Size {
		return nil, errors.New("invalid channel bill digest")
	}
	target, err := url.Parse(metadata.URL)
	endpoint, baseErr := url.Parse(c.base)
	if err != nil || baseErr != nil || target.Scheme != "https" || target.Host != endpoint.Host || target.User != nil || target.Fragment != "" ||
		target.Path != "/v3/billdownload/file" || target.Query().Get("token") == "" {
		return nil, errors.New("invalid channel bill download URL")
	}
	res, err := c.send(ctx, http.MethodGet, target.RequestURI(), nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bill download HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBillBytes+1))
	if err != nil || len(data) > maxBillBytes {
		return nil, errors.New("channel bill download exceeded bounds")
	}
	actual := sha1.Sum(data)
	if !bytes.Equal(actual[:], signedHash) {
		return nil, errors.New("channel bill digest mismatch")
	}
	return data, nil
}
