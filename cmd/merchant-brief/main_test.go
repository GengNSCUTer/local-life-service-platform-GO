package main

import (
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

func TestSettings(t *testing.T) {
	key, base, err := readSettings(strings.NewReader("OTHER=$(ignored)\n DEEPSEEK_API_KEY = '$(literal)'\n DEEPSEEK_BASE_URL = \"https://api.deepseek.com/v1\"\r\n"))
	if err != nil || key != "$(literal)" || base != "https://api.deepseek.com/v1" {
		t.Fatal("unexpected settings")
	}
	for _, line := range []string{"DEEPSEEK_API_KEY='oops", "DEEPSEEK_API_KEY=a\nDEEPSEEK_API_KEY=b"} {
		if _, _, err := readSettings(strings.NewReader(line)); err == nil {
			t.Fatal("ambiguous setting")
		}
	}
}

func TestLocalBrief(t *testing.T) {
	var w strings.Builder
	r := merchantinsight.Build(t.Context(), sample(), nil)
	printBrief(&w, r)
	for _, s := range []string{"合成数据", "本地规则", "（分）", "1860.00 元", "65.00%", "25.00%", "（万分比）", "[refunds]", merchantinsight.Summary(r)} {
		if !strings.Contains(w.String(), s) {
			t.Errorf("missing %q", s)
		}
	}
	if r.Fallback != "disabled" || len(r.Facts) != 8 || len(r.Suggestions) == 0 {
		t.Fatal("unexpected sample")
	}
}

func TestUnexpectedArgument(t *testing.T) {
	if os.Getenv("MERCHANT_TEST_CLI") == "1" {
		flag.CommandLine = flag.NewFlagSet("merchant-brief", flag.ExitOnError)
		os.Args = []string{"merchant-brief", "extra", "-dataset", "retail.json"}
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestUnexpectedArgument$")
	cmd.Env = []string{"MERCHANT_TEST_CLI=1"}
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "位置参数") {
		t.Fatalf("unexpected result %q, %v", out, err)
	}
}

func TestInvalidDatasetPreservesFiles(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "retail.json"), filepath.Join(dir, "report.html")
	for _, file := range []string{src, dst} {
		if err := os.WriteFile(file, []byte("unchanged"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{src, dst} {
		if err := exportDataset(src, file); err == nil {
			t.Fatal("accepted invalid export")
		}
		if data, err := os.ReadFile(file); err != nil || string(data) != "unchanged" {
			t.Fatal("invalid import changed a file")
		}
	}
}
