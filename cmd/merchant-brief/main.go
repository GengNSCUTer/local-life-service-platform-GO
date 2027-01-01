// Command merchant-brief demonstrates synthetic metrics or offline FreshRetailNet aggregates.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantdesk"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

func main() {
	dataset := flag.String("dataset", "", "仅离线导入固定版本叮咚买菜八日聚合，需指定 -html")
	chat := flag.Bool("chat", false, "启动本机合成问答页面，需显式指定 -deepseek")
	remote := flag.Bool("deepseek", false, "调用 DeepSeek 分析合成指标或识别当前提问，可能产生费用")
	file := flag.String("env-file", "", "只读取指定文件中的 DEEPSEEK_API_KEY 和 DEEPSEEK_BASE_URL")
	output := flag.String("html", "", "另存可离线打开的经营工作台")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "不支持位置参数。使用 -h 查看可用选项。")
		os.Exit(2)
	}
	datasetMode := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "dataset" {
			datasetMode = true
		}
	})
	if datasetMode {
		if *chat || *remote || *file != "" || *dataset == "" || *output == "" {
			fmt.Fprintln(os.Stderr, "公开数据只支持 -dataset 聚合文件 -html 输出文件，不能联网。")
			os.Exit(2)
		}
		if err := exportDataset(*dataset, *output); err != nil {
			fmt.Fprintln(os.Stderr, "导入失败，请用官方文件重新生成八日聚合并检查输出位置。")
			os.Exit(1)
		}
		fmt.Println("已生成叮咚买菜公开数据离线工作台。")
		return
	}
	if *chat && (!*remote || *output != "") {
		fmt.Fprintln(os.Stderr, "本机问答需要 -chat -deepseek，不能同时指定 -html。")
		os.Exit(2)
	}
	var reviewer merchantinsight.Reviewer
	if *remote {
		key, base := os.Getenv("DEEPSEEK_API_KEY"), os.Getenv("DEEPSEEK_BASE_URL")
		if *file != "" {
			f, err := os.Open(*file)
			if err != nil {
				failConfig()
			}
			key, base, err = readSettings(f)
			f.Close()
			if err != nil {
				failConfig()
			}
		}
		var err error
		reviewer, err = merchantinsight.NewDeepSeek(key, base)
		if err != nil {
			failConfig()
		}
	}
	if *chat {
		interpreter, ok := reviewer.(merchantinsight.Interpreter)
		if !ok || serveChat(interpreter) != nil {
			fmt.Fprintln(os.Stderr, "本机问答服务不可用。")
			os.Exit(1)
		}
		return
	}
	report := merchantinsight.Build(context.Background(), sample(), reviewer)
	printBrief(os.Stdout, report)
	if *output != "" {
		if err := os.WriteFile(*output, merchantdesk.Offline(report), 0600); err != nil {
			fmt.Fprintln(os.Stderr, "无法写入工作台文件", err)
			os.Exit(1)
		}
	}
}

func failConfig() {
	fmt.Fprintln(os.Stderr, "无法读取有效的 DeepSeek 配置，请检查密钥与官方地址。")
	os.Exit(2)
}

func readSettings(r io.Reader) (string, string, error) {
	vals := map[string]string{}
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		name, v, ok := strings.Cut(scanner.Text(), "=")
		name = strings.TrimSpace(name)
		if !ok || (name != "DEEPSEEK_API_KEY" && name != "DEEPSEEK_BASE_URL") {
			continue
		}
		if _, exists := vals[name]; exists {
			return "", "", errors.New("duplicate setting")
		}
		v = strings.TrimSpace(v)
		if len(v) > 0 && (v[0] == '"' || v[0] == '\'') {
			if len(v) < 2 || v[len(v)-1] != v[0] {
				return "", "", errors.New("unmatched quote")
			}
			v = v[1 : len(v)-1]
		}
		vals[name] = v
	}
	return vals["DEEPSEEK_API_KEY"], vals["DEEPSEEK_BASE_URL"], scanner.Err()
}

func sample() merchantinsight.Input { return merchantdesk.Sample() }

func printBrief(w io.Writer, r merchantinsight.Report) {
	fmt.Fprintln(w, "商户日简报（合成数据，仅作演示，不代表真实经营情况）")
	if r.Source == "deepseek" {
		fmt.Fprintln(w, "排查问题来源为 DeepSeek Flash")
	} else {
		fmt.Fprintf(w, "排查问题来源为本地规则（%s）\n", r.Fallback)
	}
	fmt.Fprintln(w, merchantinsight.Summary(r))
	for _, f := range r.Facts {
		fmt.Fprintf(w, "[%s] %s %d", f.Key, merchantinsight.Label(f.Key), f.Value)
		switch f.Key {
		case "net_cents":
			fmt.Fprintf(w, "（%.2f 元）", float64(f.Value)/100)
		case "pay_bps", "redeem_bps":
			fmt.Fprintf(w, "（%.2f%%）", float64(f.Value)/100)
		}
		fmt.Fprintln(w)
	}
	for _, s := range r.Suggestions {
		fmt.Fprintf(w, "[%s] %s\n", s.Key, s.Question)
	}
}

func exportDataset(path, output string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	src, err := f.Stat()
	if err != nil || !src.Mode().IsRegular() {
		return errors.New("invalid source")
	}
	if dst, err := os.Stat(output); err == nil && os.SameFile(src, dst) {
		return errors.New("same file")
	}
	page, err := merchantdesk.RetailOffline(f)
	if err != nil {
		return err
	}
	return os.WriteFile(output, page, 0600)
}
