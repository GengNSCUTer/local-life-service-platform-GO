// Package merchantdesk serves a self-contained, read-only merchant workspace.
package merchantdesk

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/growth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/merchantinsight"
)

//go:embed *.html *.css *.js licences/*.txt
var assets embed.FS

func Sample() merchantinsight.Input {
	metric := func(n uint64) *growth.Metric { return &growth.Metric{Count: n, Users: n} }
	return merchantinsight.Input{
		ClosedAndSealed: true, Simulated: true,
		Occurred: growth.Funnel{NetCents: new(int64(186000)), Refunded: metric(7), NetRedemptions: new(int64(36)), FinancialReversal: metric(0)},
		Cohort:   growth.Funnel{Claimed: metric(120), Captured: metric(78), Redeemed: metric(30), DenominatorUsers: new(uint64(120)), FinancialReversal: metric(0)},
	}
}

func asset(name string) string {
	b, err := assets.ReadFile(name)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// Offline accepts only the synthetic snapshot's report. No connection form,
// network code, environment or model configuration is included in the file.
func Offline(report merchantinsight.Report) []byte {
	page, _ := render(report, "offline")
	return page
}

func render(report merchantinsight.Report, mode string) ([]byte, string) {
	initial, _ := json.Marshal(struct {
		merchantinsight.Report
		Summary string `json:"summary"`
	}{report, merchantinsight.Summary(report)})
	connect, form, network := "'none'", "", ""
	if mode != "offline" {
		connect = "'self'"
		if mode == "gateway" {
			form, network = asset("connect.html"), asset("connect.js")
		} else {
			network = asset("demo.js")
		}
		network += "\n" + asset("question.js")
	}
	code := "(()=>{\n'use strict';\nconst initial=" + string(initial) + ";\n" + asset("tools.js") + "\n" + asset("rill.js") + "\n" + asset("questions.js") + "\n" + asset("conversation.js") + "\n" + asset("chart.js") + "\n" + asset("controls.js") + "\n" + asset("desk.js") + "\n" + asset("chat.js") + "\n" + network + "\n})();"
	return renderPage("desk.html", code, connect, form)
}

// RetailOffline validates the public aggregate schema and never embeds
// source bytes. Only canonical calendar dates and integers reach the page.
func RetailOffline(r io.Reader) ([]byte, error) {
	var dataset struct {
		Revision string `json:"revision"`
		Days     []struct {
			Date  string `json:"date"`
			SKUs  *int   `json:"skus"`
			Sales *int   `json:"salesMilli"`
			Out   *int   `json:"stockoutSkus"`
			Hours *int   `json:"stockoutHours"`
			Promo *int   `json:"discountedSkus"`
			Rate  *int   `json:"discountBps"`
		} `json:"days"`
	}
	invalid := errors.New("invalid FreshRetailNet aggregate")
	raw, err := io.ReadAll(io.LimitReader(r, 8193))
	if err != nil || len(raw) > 8192 || jsonv2.Unmarshal(raw, &dataset, jsonv2.RejectUnknownMembers(true)) != nil ||
		dataset.Revision != "c374e85975c82816c495acfa904cc55ab14a47d3" || len(dataset.Days) != 8 {
		return nil, invalid
	}
	var prev time.Time
	for i, d := range dataset.Days {
		t, err := time.Parse(time.DateOnly, d.Date)
		if err != nil || d.Date < "2024-03-28" || d.Date > "2024-07-02" || i > 0 && t != prev.AddDate(0, 0, 1) ||
			d.SKUs == nil || d.Sales == nil || d.Out == nil || d.Hours == nil || d.Promo == nil || d.Rate == nil {
			return nil, invalid
		}
		n := *d.SKUs
		// The released splits span up to 49.9 normalized sales per SKU and a
		// discount multiplier of 1.088. Do not clamp price increases to 100%.
		if n <= 0 || n > 865 || n != *dataset.Days[0].SKUs || *d.Sales < 0 || *d.Sales > 49900*n ||
			*d.Out < 0 || *d.Out > n || *d.Hours < *d.Out || *d.Hours > *d.Out*16 ||
			*d.Promo < 0 || *d.Promo > n || *d.Rate < 0 || *d.Rate > 10880 {
			return nil, invalid
		}
		// Non-promotional SKUs cost at least full price. Promotional SKUs
		// cost at most full price. Allow rounding to the nearest basis point.
		if *d.Rate < ((n-*d.Promo)*10000+n/2)/n || *d.Rate > (10880*n-880*(*d.Promo)+n/2)/n {
			return nil, invalid
		}
		prev = t
	}
	data, err := json.Marshal(dataset)
	if err != nil {
		return nil, invalid
	}
	code := "(()=>{\n'use strict';\nconst initial=" + string(data) + ";\n" + asset("rill.js") + "\n" + asset("questions.js") + "\n" + asset("conversation.js") + "\n" + asset("chart.js") + "\n" + asset("controls.js") + "\n" + asset("retail.js") + "\n})();"
	page, _ := renderPage("retail.html", code, "'none'", "")
	return page, nil
}

func renderPage(template, code, connect, form string) ([]byte, string) {
	hash := sha256.Sum256([]byte(code))
	policy := fmt.Sprintf("default-src 'none'; script-src 'sha256-%s'; style-src 'unsafe-inline'; connect-src %s; base-uri 'none'; form-action 'none'", base64.StdEncoding.EncodeToString(hash[:]), connect)
	page := strings.NewReplacer("@policy@", policy, "@css@", asset("desk.css"), "@form@", form, "@script@", code,
		"@rill@", html.EscapeString(asset("licences/rill.txt")), "@nexscope@", html.EscapeString(asset("licences/nexscope.txt"))).Replace(asset(template))
	return []byte(page), policy
}

func Handler() http.HandlerFunc { return servePage("gateway") }

// ChatHandler serves the loopback-only synthetic demo without shop credentials.
func ChatHandler() http.HandlerFunc { return servePage("demo") }

func servePage(mode string) http.HandlerFunc {
	page, policy := render(merchantinsight.Build(context.Background(), Sample(), nil), mode)
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", policy+"; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		_, _ = w.Write(page)
	}
}
