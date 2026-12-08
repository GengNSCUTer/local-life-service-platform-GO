package observe

import (
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/observability"
	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"net/http"
)

func TraceSeckill(c *gin.Context) {
	if c.Request.Method != http.MethodPost || c.FullPath() != "/voucher-order/seckill/:id" {
		c.Next()
		return
	}
	ctx, span := observability.StartSpan(c.Request.Context(), "POST /voucher-order/seckill/:id", trace.SpanKindServer)
	defer span.End()
	c.Request = c.Request.WithContext(ctx)
	c.Next()
	span.SetAttributes(attribute.Int("http.response.status_code", c.Writer.Status()))
	if c.Writer.Status() >= 500 {
		span.SetStatus(codes.Error, "server request failed")
	}
}
