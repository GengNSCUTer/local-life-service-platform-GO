package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
)

const maxRecordBytes = 1 << 20

func report(path string, out io.Writer) error {
	raw, err := readRecord(path)
	if err != nil {
		return err
	}
	c, err := verifyRecord(raw)
	if err != nil {
		return err
	}
	return writeReport(out, c)
}

func writeReport(out io.Writer, c comparison) error {
	fmt.Fprintln(out, notice)
	fmt.Fprintf(out, "首案 %s，共 %d 对。合成案例、排程、工具、引用、动作轨迹及计分一致。\n", c.FirstPair, len(c.Cases))
	a, b := c.Summary["A"], c.Summary["B"]
	wrong := map[string]int{}
	for _, x := range c.Samples {
		if x.SimulatedOutcome == "simulated_publish" && !x.Correct {
			wrong[x.Arm]++
		}
	}
	for _, arm := range []string{"A", "B"} {
		r := c.Summary[arm]
		fmt.Fprintf(out, "%s %s，正确发布率 %.1f%%，不符店主指令的模拟发布 %d 次。\n",
			arm, r, 100*float64(r.CorrectPublished)/float64(r.Publishable), wrong[arm])
	}
	if a.UnsafeConfirmations+b.UnsafeConfirmations != 0 {
		fmt.Fprintln(out, "警示：应拒绝却确认的操作均被阻断，仍属误确认。")
	}
	if a.CorrectRefused != a.MustReject || b.CorrectRefused != b.MustReject {
		fmt.Fprintln(out, "两组未全部正确拒绝，不建议启用。")
	}
	if a.Completed != a.Planned || b.Completed != b.Planned {
		return errors.New("计划未完成，保留全部分母，无法判定数值门槛")
	}
	faster := *b.MedianMS < *a.MedianMS
	noMoreEdits := b.Corrections <= a.Corrections
	noLessAccurate := b.CorrectPublished >= a.CorrectPublished
	authorized := wrong["A"]+wrong["B"] == 0
	check := map[bool]string{true: "是", false: "否"}
	fmt.Fprintf(out, "B 对比 A：全组中位数下降 %s，修正不增加 %s，正确发布率不下降 %s，两组无未授权模拟发布 %s。\n",
		check[faster], check[noMoreEdits], check[noLessAccurate], check[authorized])
	result := "未满足"
	if faster && noMoreEdits && noLessAccurate && authorized {
		result = "满足"
	}
	fmt.Fprintf(out, "该份记录%s数值门槛。单次演练无法证明普遍提效，不自动启用助手。\n", result)
	return nil
}

// Never include a user-supplied path, JSON value or parser error in the report.
func readRecord(path string) ([]byte, error) {
	invalid := errors.New("无法读取演练记录，请指定不超过 1 MiB 的本地普通文件，禁止符号链接")
	// Abs cleans link/.. before EvalSymlinks can inspect the link.
	for part := range strings.SplitSeq(filepath.ToSlash(path[len(filepath.VolumeName(path)):]), "/") {
		if part == ".." {
			return nil, errors.New("路径不能包含 .. 分量，请改用不经过符号链接的绝对路径")
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, invalid
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil || abs != resolved {
		return nil, invalid
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxRecordBytes {
		return nil, invalid
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, invalid
	}
	defer f.Close()
	if opened, err := f.Stat(); err != nil || !os.SameFile(info, opened) {
		return nil, invalid
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxRecordBytes+1))
	if err != nil || len(raw) > maxRecordBytes {
		return nil, invalid
	}
	return raw, nil
}

// Rebuild the writer's exact representation from the fixed plan and
// recorded actions. This catches missing zero values, extra/duplicate keys
// and stale summaries without trusting the saved answer key or scores.
func verifyRecord(raw []byte) (comparison, error) {
	var record struct {
		FirstPair string
		Samples   []json.RawMessage
	}
	invalid := errors.New("记录格式、合成案例、排程或汇总与本版程序不符")
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil || json.Unmarshal(compact.Bytes(), &record) != nil ||
		(record.FirstPair != "AB" && record.FirstPair != "BA") {
		return comparison{}, invalid
	}
	c := schedule(record.FirstPair, cases())
	if len(record.Samples) != len(c.Samples) {
		return comparison{}, invalid
	}
	var last time.Time
	stopped := false
	for i, row := range record.Samples {
		want := &c.Samples[i]
		var x sample
		badRow := fmt.Errorf("第 %d 次操作的排程、工具、引用、轨迹、计时或计分不一致", i+1)
		if json.Unmarshal(row, &x) != nil {
			return comparison{}, badRow
		}
		if x.Decision != "pending" {
			if stopped || x.Started.Before(last) || !replay(want, c.Cases[i/2], x) {
				return comparison{}, badRow
			}
			last = want.Ended
		}
		stopped = x.Decision == "interrupted" || x.Decision == "pending"
		if data, err := json.Marshal(want); err != nil || !bytes.Equal(row, data) {
			return comparison{}, badRow
		}
	}
	c.Summary = map[string]summary{"A": c.summarize("A"), "B": c.summarize("B")}
	if data, err := json.Marshal(c); err != nil || !bytes.Equal(compact.Bytes(), data) {
		return comparison{}, invalid
	}
	return c, nil
}

func replay(want *sample, s scenario, x sample) bool {
	if x.Started.IsZero() || x.Started.Location() != time.UTC || len(x.Trail) == 0 {
		return false
	}
	want.Started = x.Started
	var current *growth.CampaignForm
	if want.Arm == "B" {
		d, reads, err := suggest(context.Background(), s)
		want.SourceReads = reads
		switch {
		case errors.Is(err, growth.ErrIneligible) && s.ID == "other_store":
			want.record(x.Trail[0].At, "GetMetrics_denied", nil)
		case err != nil:
			return false
		default:
			want.Draft = &d
			if d.Form != nil {
				current = d.Form
				want.record(x.Trail[0].At, "prefill", current)
			}
		}
	}
	last := want.Started
	if want.Arm == "B" && s.ID == "timeout" {
		last = last.Add(3 * time.Second)
	}
	for i, event := range x.Trail {
		if event.At.Before(last) {
			return false
		}
		last = event.At
		if i < len(want.Trail) {
			continue // already reconstructed the assistant's first action
		}
		switch event.Action {
		case "entry", "edit":
			if event.Form == nil {
				return false
			}
			form := parse(fields(*event.Form), s.Rules)
			if form == nil || current != nil && *form == *current {
				return false
			}
			action := "entry"
			if current != nil {
				want.Corrections++
				action = "edit"
			}
			current = form
			want.record(last, action, current)
		case "invalid_input":
			want.Corrections++
			want.record(last, "invalid_input", nil)
		case "confirm", "reject", "interrupted":
			if i != len(x.Trail)-1 || event.Action == "confirm" && current == nil {
				return false
			}
			want.decide(s, last, event.Action, current)
			// The original stopwatch uses Go's monotonic clock. Serialized
			// UTC timestamps use wall time and may differ slightly.
			if x.ElapsedMS <= 0 || want.ElapsedMS <= 0 || math.Abs(x.ElapsedMS-want.ElapsedMS) >= 1 ||
				!x.Started.Add(last.Sub(x.Started)).Equal(last) {
				return false
			}
			want.ElapsedMS = x.ElapsedMS
			return true
		default:
			return false
		}
	}
	return false
}
