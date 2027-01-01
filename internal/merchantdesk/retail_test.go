package merchantdesk

import (
	"fmt"
	"strings"
	"testing"
)

func TestRetailOffline(t *testing.T) {
	var rows []string
	for i := 1; i <= 8; i++ {
		rows = append(rows, fmt.Sprintf(`{"date":"2024-06-%02d","skus":10,"salesMilli":10000,"stockoutSkus":2,"stockoutHours":30,"discountedSkus":5,"discountBps":9400}`, i))
	}
	valid := `{"revision":"c374e85975c82816c495acfa904cc55ab14a47d3","days":[` + strings.Join(rows, ",") + `]}`
	page, err := RetailOffline(strings.NewReader(valid))
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"connect-src 'none'", "CC BY 4.0", "匿名单店", "2024-06-08", "销量指数"} {
		if !strings.Contains(string(page), s) {
			t.Errorf("missing %s", s)
		}
	}
	if strings.Contains(string(page), "fetch(") || strings.Contains(string(page), "Authorization") {
		t.Fatal("network code in offline page")
	}
	for _, pair := range [][2]string{
		{"2024-06-01", "2024-06-02"}, {"2024-06-01", "</script>"}, {"c374e", "bad"},
		{`"skus":10`, `"skus":null`}, {`"skus":10`, `"skus":11`}, {`"skus":10`, `"skus":10,"skus":10`},
		{`"skus":10`, `"skus":10,"details":"private"`}, {"10000", "1.1"}, {"10000", "-1"},
		{"30", "33"}, {rows[0] + ",", ""}, {"9400", "10900"},
		{`"discountedSkus":5`, `"discountedSkus":0`}, {"9400", "10441"},
	} {
		if _, err := RetailOffline(strings.NewReader(strings.Replace(valid, pair[0], pair[1], 1))); err == nil {
			t.Errorf("accepted %v", pair)
		}
	}
}
