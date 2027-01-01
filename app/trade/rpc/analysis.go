package main

import (
	"errors"
	"os"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

// Only the Trade RPC process reads model credentials, and only in deepseek mode.
func loadAnalysis(growth bool) (bool, merchantinsight.Reviewer, error) {
	mode := os.Getenv("TRADE_MERCHANT_ANALYSIS")
	switch mode {
	case "", "off":
		return false, nil, nil
	case "local", "deepseek":
		if !growth {
			return false, nil, errors.New("TRADE_MERCHANT_ANALYSIS requires TRADE_GROWTH_ENABLED")
		}
	default:
		return false, nil, errors.New("invalid TRADE_MERCHANT_ANALYSIS mode")
	}
	if mode == "local" {
		return true, nil, nil
	}
	reviewer, err := merchantinsight.NewDeepSeek(os.Getenv("DEEPSEEK_API_KEY"), os.Getenv("DEEPSEEK_BASE_URL"))
	if err != nil {
		return false, nil, errors.New("invalid DeepSeek configuration")
	}
	return true, reviewer, nil
}

func loadQuestionInterpreter(reviewer merchantinsight.Reviewer) (merchantinsight.Interpreter, error) {
	switch os.Getenv("TRADE_MERCHANT_QA_ENABLED") {
	case "", "false":
		return nil, nil
	case "true":
		interpreter, ok := reviewer.(merchantinsight.Interpreter)
		if os.Getenv("TRADE_MERCHANT_ANALYSIS") != "deepseek" || !ok {
			return nil, errors.New("TRADE_MERCHANT_QA_ENABLED requires TRADE_MERCHANT_ANALYSIS=deepseek with question support")
		}
		return interpreter, nil
	default:
		return nil, errors.New("TRADE_MERCHANT_QA_ENABLED must be true or false")
	}
}
