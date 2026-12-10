package payment

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var billRef = regexp.MustCompile(`^[A-Za-z0-9_.:@|*+-]{1,128}$`)
var merchantID = regexp.MustCompile(`^[0-9]{1,32}$`)
var billCurrency = regexp.MustCompile(`^[A-Z]{3}$`)
var billTimezone = time.FixedZone("Asia/Shanghai", 8*60*60)

type billRow struct {
	RowKey           string
	Kind             string
	ChannelReference string
	LocalReference   string
	PaymentReference string
	Currency         string
	Status           string
	Amount           uint64
	OccurredAt       time.Time
	balance          int64
	direction        string
	fundType         string
}

type parsedBill struct {
	rows    []billRow
	opening *int64
	closing *int64
}

func parseWeChatBill(data []byte, kind, merchant string, date time.Time) (parsedBill, error) {
	var file parsedBill
	reader := csv.NewReader(bytes.NewReader(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))))
	reader.FieldsPerRecord = -1
	header, err := reader.Read()
	if err != nil {
		return file, fmt.Errorf("bill header: %w", err)
	}
	columns := make(map[string]int, len(header))
	for i, name := range header {
		columns[strings.TrimSpace(name)] = i
	}
	required := []string{"交易时间", "商户号", "微信订单号", "商户订单号", "交易状态", "货币种类", "微信退款单号", "商户退款单号", "退款状态", "订单金额", "申请退款金额"}
	summary := "总交易单数"
	if kind == "fund" {
		required = []string{"记账时间", "微信支付业务单号", "资金流水单号", "业务名称", "业务类型", "收支类型", "收支金额(元)", "账户结余(元)", "业务凭证号"}
		summary = "资金流水总笔数"
	}
	for _, column := range required {
		if _, ok := columns[column]; !ok {
			return file, fmt.Errorf("bill missing column %s", column)
		}
	}
	keys := map[string]bool{}
	foundSummary := false
	for index := 2; ; index++ {
		fields, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return file, fmt.Errorf("parse bill line %d: %w", index, err)
		}
		if fields[0] == summary {
			total, err := reader.Read()
			if err != nil {
				return file, errors.New("bill is missing summary values")
			}
			count, err := strconv.Atoi(unquoteBill(total[0]))
			if err != nil || count != len(file.rows) {
				return file, errors.New("bill summary count does not match detail")
			}
			if next, err := reader.Read(); !errors.Is(err, io.EOF) && (err != nil || len(next) != 0) {
				return file, errors.New("unexpected content after bill summary")
			}
			foundSummary = true
			break
		}
		if len(fields) != len(header) {
			return file, fmt.Errorf("unexpected column count on line %d", index)
		}
		get := func(key string) string { return unquoteBill(fields[columns[key]]) }
		var row billRow
		if kind == "trade" {
			row, err = parseTradeRow(get, merchant)
		} else {
			row, err = parseFundRow(get)
		}
		if err != nil {
			return file, fmt.Errorf("bill line %d: %w", index, err)
		}
		if row.OccurredAt.In(billTimezone).Format(time.DateOnly) != date.Format(time.DateOnly) {
			return file, fmt.Errorf("line %d outside bill period", index)
		}
		if keys[row.RowKey] {
			return file, fmt.Errorf("duplicate bill reference on line %d", index)
		}
		keys[row.RowKey] = true
		file.rows = append(file.rows, row)
	}
	if !foundSummary {
		return file, errors.New("bill is missing its summary")
	}
	if kind == "fund" && len(file.rows) > 0 {
		sort.SliceStable(file.rows, func(i, j int) bool { return file.rows[i].OccurredAt.Before(file.rows[j].OccurredAt) })
		checkBalance := func() bool {
			for i := 1; i < len(file.rows); i++ {
				if file.rows[i-1].balance+fundDelta(file.rows[i]) != file.rows[i].balance {
					return false
				}
			}
			return true
		}
		if !checkBalance() {
			// Some exports list newest entries first, including rows sharing the same timestamp.
			for i := 0; i < len(file.rows); {
				j := i + 1
				for j < len(file.rows) && file.rows[j].OccurredAt.Equal(file.rows[i].OccurredAt) {
					j++
				}
				for l, r := i, j-1; l < r; l, r = l+1, r-1 {
					file.rows[l], file.rows[r] = file.rows[r], file.rows[l]
				}
				i = j
			}
			if !checkBalance() {
				return file, errors.New("fund bill running balances do not reconcile")
			}
		}
		opening := file.rows[0].balance - fundDelta(file.rows[0])
		closing := file.rows[len(file.rows)-1].balance
		file.opening, file.closing = &opening, &closing
	}
	return file, nil
}

func parseTradeRow(get func(string) string, merchant string) (billRow, error) {
	row := billRow{Kind: "capture", ChannelReference: get("微信订单号"), LocalReference: get("商户订单号"), PaymentReference: get("商户订单号"), Currency: get("货币种类"), Status: "succeeded"}
	if get("商户号") != merchant {
		return row, errors.New("bill row belongs to a different merchant")
	}
	value := get("订单金额")
	switch get("交易状态") {
	case "SUCCESS":
	case "REFUND", "REVOKED":
		row.Kind = "refund"
		row.ChannelReference = get("微信退款单号")
		row.LocalReference = get("商户退款单号")
		value = get("申请退款金额")
		row.Status = map[string]string{"SUCCESS": "succeeded", "PROCESSING": "pending", "FAIL": "failed", "CHANGE": "pending"}[get("退款状态")]
	default:
		return row, errors.New("unsupported transaction bill status")
	}
	if row.Status == "" || !billRef.MatchString(row.ChannelReference) || row.ChannelReference == "0" ||
		!billRef.MatchString(row.LocalReference) || len(row.LocalReference) > 96 || len(row.PaymentReference) > 26 || !billRef.MatchString(row.PaymentReference) || !billCurrency.MatchString(row.Currency) {
		return row, errors.New("invalid transaction bill identity")
	}
	row.RowKey = row.Kind + ":" + row.ChannelReference
	amount, err := billAmount(value, false)
	if err != nil {
		return row, err
	}
	row.Amount = uint64(amount)
	row.OccurredAt, err = parseBillTime(get("交易时间"))
	return row, err
}

func parseFundRow(get func(string) string) (billRow, error) {
	row := billRow{Kind: "other", ChannelReference: get("资金流水单号"), Currency: "CNY", Status: "succeeded", direction: get("收支类型")}
	if !billRef.MatchString(row.ChannelReference) {
		return row, errors.New("invalid fund movement identity")
	}
	row.RowKey = "fund:" + row.ChannelReference
	flow := get("业务类型")
	row.fundType = flow
	if len(flow) > 128 {
		return row, errors.New("fund movement type exceeds bounds")
	}
	switch {
	case flow == "扣除交易手续费" && row.direction == "支出":
		row.Kind = "fee"
	case flow == "退还交易手续费" && row.direction == "收入":
		row.Kind = "fee_return"
	case (flow == "提现" || flow == "自动提现" || flow == "结算提现") && row.direction == "支出":
		row.Kind = "settlement"
	case (flow == "提现失败退回" || flow == "提现退回") && row.direction == "收入":
		row.Kind = "settlement_return"
	case flow == "交易" && row.direction == "收入":
		row.Kind = "channel_capture"
	case flow == "退款" && row.direction == "支出":
		row.Kind = "channel_refund"
	}
	if row.direction != "收入" && row.direction != "支出" {
		return row, errors.New("invalid fund direction")
	}
	if row.Kind == "other" {
		row.Status = "unmapped"
	} else {
		businessID := get("微信支付业务单号")
		if billRef.MatchString(businessID) && len(businessID) <= 96 {
			row.LocalReference = businessID
		}
	}
	value, err := billAmount(get("收支金额(元)"), false)
	if err != nil {
		return row, err
	}
	row.Amount = uint64(value)
	row.balance, err = billAmount(get("账户结余(元)"), true)
	if err != nil {
		return row, err
	}
	row.OccurredAt, err = parseBillTime(get("记账时间"))
	return row, err
}

func fundDelta(row billRow) int64 {
	if row.direction == "收入" {
		return int64(row.Amount)
	}
	return -int64(row.Amount)
}

func unquoteBill(value string) string { return strings.TrimPrefix(strings.TrimSpace(value), "`") }

func parseBillTime(value string) (time.Time, error) {
	at, err := time.ParseInLocation(time.DateTime, value, billTimezone)
	return at.UTC(), err
}

func billAmount(value string, signed bool) (int64, error) {
	negative := strings.HasPrefix(value, "-")
	if negative && signed {
		value = value[1:]
	}
	whole, fraction, decimal := strings.Cut(value, ".")
	if !decimal {
		fraction = "00"
	}
	if len(fraction) == 1 {
		fraction += "0"
	}
	units, e1 := strconv.ParseUint(whole, 10, 54)
	cents, e2 := strconv.ParseUint(fraction, 10, 8)
	if e1 != nil || e2 != nil || len(fraction) != 2 || cents > 99 {
		return 0, errors.New("invalid bill amount")
	}
	amount := int64(units*100 + cents)
	if negative {
		amount = -amount
	}
	return amount, nil
}
