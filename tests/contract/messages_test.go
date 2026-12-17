package contract

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/social"
	"github.com/GengNSCUTer/local-life-service-platform-GO/internal/user"
	"github.com/gin-gonic/gin"
)

type missingMention struct{ social.ProfileSource }

func (missingMention) Batch(context.Context, []uint64) (map[uint64]auth.Profile, error) {
	return map[uint64]auth.Profile{}, nil
}

func TestMessageGinRoutes(t *testing.T) {
	users := &user.Service{}
	service := social.New(nil, nil, slog.Default())
	service.ConfigureAccounts(missingMention{}, nil)
	request := func(router *gin.Engine, method, path, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	protected := gin.New()
	service.Register(protected, users.RequireLogin(), users.OptionalLogin())
	for _, path := range []string{"/messages", "/messages/unread", "/blog/of/follow/updates", "/blog/notifications"} {
		request(protected, "GET", path, "", 401)
	}
	for _, path := range []string{"/messages/2/read", "/blog/of/follow/seen/2", "/follow/special/2/true"} {
		request(protected, "PUT", path, "", 401)
	}
	// Exercise parsing without a session backend. No invalid input should reach MySQL.
	routes := gin.New()
	pass := func(c *gin.Context) { c.Next() }
	service.Register(routes, pass, pass)
	for _, path := range []string{"/messages/0/read", "/blog/of/follow/seen/-1", "/follow/special/2/TRUE", "/follow/special/0/true", "/follow/1/maybe"} {
		request(routes, "PUT", path, "", 400)
	}
	request(routes, "GET", "/messages?cursor=a&cursor=b", "", 400)
	if got := request(routes, "POST", "/blog", `{"shopId":1,"title":"test","content":"hi @123"}`, 400); !strings.Contains(got, "mentioned user does not exist") {
		t.Fatal(got)
	}
}
