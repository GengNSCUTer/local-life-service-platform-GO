package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/config"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/payment/channel/wechatpay"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/platform/database"
)

func accounting(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("use accounting backfill, init-merchant, reconcile, differences, assign, recheck, close or reverse")
	}
	action := args[0]
	flags := flag.NewFlagSet("accounting "+action, flag.ContinueOnError)
	merchant := flags.String("merchant", os.Getenv("WECHATPAY_MERCHANT_ID"), "configured WeChat merchant ID")
	date := flags.String("date", "", "bill date YYYY-MM-DD in China Standard Time")
	account := flags.String("account", "BASIC", "fund account BASIC, OPERATION or FEES")
	key := flags.String("key", "", "difference key")
	id := flags.Uint64("journal", 0, "journal ID")
	owner := flags.String("owner", "", "operator receiving the assignment")
	operator := flags.String("operator", "", "audit actor")
	reason := flags.String("reason", "", "audit reason")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected accounting arguments")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	db, pool, err := database.Open(config.Load().MySQLConfig())
	if err != nil {
		return err
	}
	defer pool.Close()
	service := payment.New(db)
	scope := payment.BillScope{Merchant: *merchant, Date: *date, Account: *account}
	switch action {
	case "backfill":
		return service.BackfillAccounting(ctx)
	case "init-merchant":
		return service.ConfigureAccountingMerchant(ctx, *merchant)
	case "reconcile", "recheck":
		client, err := wechatpay.LoadClient()
		if err != nil {
			return err
		}
		if client.MerchantID() != *merchant {
			return errors.New("signing credentials and accounting merchant differ")
		}
		if action == "recheck" {
			return service.RecheckDifference(ctx, client, *key, strings.TrimSpace(*operator), strings.TrimSpace(*reason))
		}
		files, err := client.DownloadBills(ctx, *date, *account)
		if err != nil {
			return err
		}
		summary, err := service.ReconcileBills(ctx, scope, files.Trade, files.Fund, files.DownloadedAt)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(summary)
	case "differences":
		records, err := service.AccountingDifferences(ctx, scope)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(records)
	case "assign", "close":
		return service.UpdateDifference(ctx, *key, action, strings.TrimSpace(*owner), strings.TrimSpace(*operator), strings.TrimSpace(*reason))
	case "reverse":
		return service.ReverseJournal(ctx, *id, strings.TrimSpace(*operator), strings.TrimSpace(*reason))
	default:
		return fmt.Errorf("unknown accounting action %q", action)
	}
}
