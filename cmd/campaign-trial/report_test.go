package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// These responses and clocks exist only in tests. Exercise the interactive
// code and checkpoint writer inside an isolated directory.
func TestReportOfflineExercise(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("runtime", 0700); err != nil {
		t.Fatal(err)
	}
	const path = "runtime/campaign-trial-123.json"
	c := schedule("BA", cases())
	now := asOf
	for i := range c.Samples {
		x, s := &c.Samples[i], c.Cases[i/2]
		input := "拒绝\n"
		if s.RejectReason == "" {
			input = fields(s.Requested) + "\n确认\n"
		}
		tick := time.Second
		if x.Arm == "A" {
			tick = 4 * time.Second
			if s.ID == "standard" {
				input = "invalid\ninvalid\n" + input
			}
		} else if s.ID == "timeout" {
			tick = 3 * time.Second
		}
		ui := response(input)
		ui.now = func() time.Time { now = now.Add(tick); return now }
		if err := ui.play(x, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.save(path); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := report(path, &out); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("report modified the checkpoint")
	}
	for _, part := range []string{notice, "首案 BA，共 13 对", "A 完成 13/13，决策时间中位数 4.000 秒（应发布组 8.000 秒）",
		"B 完成 13/13，决策时间中位数 2.000 秒（应发布组 3.000 秒）",
		"修正 2 次，模拟正确发布 4/4，正确拒绝 9/9，应拒绝却确认 0 次，正确发布率 100.0%",
		"该份记录满足数值门槛", "不自动启用"} {
		if !strings.Contains(out.String(), part) {
			t.Errorf("missing %q in %s", part, &out)
		}
	}
}

// Exercise the boundaries independently of the recorded numbers. The
// publishable subset is reported separately from the full-group time gate.
func TestReportThresholds(t *testing.T) {
	a := summary{Planned: 13, Completed: 13, Publishable: 4, CorrectPublished: 4, MustReject: 9, CorrectRefused: 9, MedianMS: new(2000.0), PublishableMedianMS: new(1000.0)}
	b := a
	b.MedianMS, b.PublishableMedianMS = new(1000.0), new(2000.0)
	for _, tc := range []struct {
		name   string
		change func(*summary)
		pass   bool
	}{
		{"faster", func(*summary) {}, true},
		{"equal time", func(r *summary) { r.MedianMS = a.MedianMS }, false},
		{"more corrections", func(r *summary) { r.Corrections++ }, false},
		{"lower accuracy", func(r *summary) { r.CorrectPublished-- }, false},
		{"blocked", func(r *summary) { r.CorrectRefused--; r.UnsafeConfirmations++ }, true},
		{"incorrect simulated publication", func(*summary) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := b
			tc.change(&r)
			c := comparison{Summary: map[string]summary{"A": a, "B": r}}
			if tc.name == "incorrect simulated publication" {
				c.Samples = []sample{{Arm: "A", SimulatedOutcome: "simulated_publish"}}
			}
			var out bytes.Buffer
			if err := writeReport(&out, c); err != nil || strings.Contains(out.String(), "该份记录满足数值门槛") != tc.pass {
				t.Fatal(err, out.String())
			}
			if tc.name == "blocked" && (!strings.Contains(out.String(), "误确认") || !strings.Contains(out.String(), "不建议启用")) {
				t.Fatal(out.String())
			}
		})
	}
}

func TestReportInterruptedAndInvalid(t *testing.T) {
	c := schedule("AB", cases())
	now := asOf
	for i, input := range []string{fields(c.Cases[0].Requested) + "\n确认\n", "bad\n确认\n", "退出\n"} {
		ui := response(input)
		ui.now = func() time.Time { now = now.Add(time.Second); return now }
		if err := ui.play(&c.Samples[i], c.Cases[i/2]); (err != nil) != (i == 2) {
			t.Fatal(err)
		}
	}
	c.Summary = map[string]summary{"A": c.summarize("A"), "B": c.summarize("B")}
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	partial, err := verifyRecord(data)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if writeReport(&out, partial) == nil || !strings.Contains(out.String(), "完成 1/13，决策时间中位数 不可计算") || strings.Contains(out.String(), "满足数值门槛") {
		t.Fatal(&out)
	}
	for name, mutate := range map[string]func(*comparison){
		"plan":              func(c *comparison) { c.Cases[1].RejectReason = "" },
		"order":             func(c *comparison) { c.FirstPair = "BA" },
		"row count":         func(c *comparison) { c.Samples = c.Samples[:25] },
		"sequence":          func(c *comparison) { c.Samples[1].Sequence++ },
		"ordinary tool":     func(c *comparison) { c.Samples[0].SourceReads = []string{"GetRules"} },
		"reads":             func(c *comparison) { c.Samples[1].SourceReads = nil },
		"draft":             func(c *comparison) { c.Samples[1].Draft = nil },
		"tools":             func(c *comparison) { c.Samples[1].Draft.Tools = nil },
		"citation":          func(c *comparison) { c.Samples[1].Draft.Diagnosis.Dashboard.Source = "private-text" },
		"reference":         func(c *comparison) { c.Samples[1].Draft.Diagnosis.Reference = nil },
		"prefill":           func(c *comparison) { c.Samples[1].Trail = c.Samples[1].Trail[1:] },
		"hidden field":      func(c *comparison) { c.Samples[0].Trail[0].Form.VoucherID++ },
		"action":            func(c *comparison) { c.Samples[0].Trail[0].Action = "edit" },
		"decision":          func(c *comparison) { c.Samples[0].Decision = "reject" },
		"decision form":     func(c *comparison) { c.Samples[0].Trail[1].Form = nil },
		"corrections":       func(c *comparison) { c.Samples[1].Corrections = 0 },
		"timing":            func(c *comparison) { c.Samples[1].ElapsedMS++ },
		"overlap":           func(c *comparison) { c.Samples[1].Started = c.Samples[0].Started },
		"backwards":         func(c *comparison) { c.Samples[1].Trail[0].At = c.Samples[1].Ended },
		"correct":           func(c *comparison) { c.Samples[0].Correct = false },
		"outcome":           func(c *comparison) { c.Samples[1].SimulatedOutcome = "blocked" },
		"summary":           func(c *comparison) { delete(c.Summary, "A") },
		"past interruption": func(c *comparison) { c.Samples[3].Decision = "confirm" },
		"pending action":    func(c *comparison) { c.Samples[3].Corrections = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			var altered comparison
			if err := json.Unmarshal(data, &altered); err != nil {
				t.Fatal(err)
			}
			mutate(&altered)
			bad, err := json.Marshal(altered)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := verifyRecord(bad); err == nil || strings.Contains(err.Error(), "private-text") {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
	for _, bad := range [][]byte{nil, append(bytes.Clone(data), '0'), bytes.Replace(data, []byte(`"Corrections":0,`), nil, 1), bytes.Replace(data, []byte(`"Corrections":0,`), []byte(`"Corrections":0,"Corrections":0,`), 1)} {
		if _, err := verifyRecord(bad); err == nil {
			t.Fatal("accepted malformed record")
		}
	}
}

func TestReportReadBoundary(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("runtime", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("private-text", []byte("private-text"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../private-text", "runtime/campaign-trial-1.json"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("runtime/campaign-trial-2.json", make([]byte, maxRecordBytes+1), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("runtime", "alias"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("runtime/renamed.json", []byte("private-text"), 0600); err != nil {
		t.Fatal(err)
	}
	if raw, err := readRecord("runtime/renamed.json"); err != nil || string(raw) != "private-text" {
		t.Fatal("renamed copy unreadable")
	}
	var out bytes.Buffer
	if err := report("private-text", &out); err == nil || strings.Contains(err.Error(), "private-text") || out.Len() != 0 {
		t.Fatal("invalid record disclosed user input")
	}
	for _, path := range []string{"", "runtime", "alias/renamed.json", os.DevNull, "runtime/campaign-trial-1.json", "runtime/campaign-trial-2.json", "runtime/campaign-trial-3.json"} {
		if _, err := readRecord(path); err == nil || strings.Contains(err.Error(), "private-text") {
			t.Fatal("unexpected read result", err)
		}
	}
}

func TestReportDoesNotCleanAcrossSymlink(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.MkdirAll("other/sub", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("other/sub", "alias"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"record.json", "other/record.json"} {
		if err := os.WriteFile(name, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// The kernel resolves alias/.. to other. Cleaning first would select
	// record.json in the current directory and report on the wrong trial.
	for _, path := range []string{"alias/../record.json", "other/../record.json"} {
		if _, err := readRecord(path); err == nil || !strings.Contains(err.Error(), "绝对路径") {
			t.Fatal("ambiguous path accepted or missing recovery instructions", err)
		}
	}
}
