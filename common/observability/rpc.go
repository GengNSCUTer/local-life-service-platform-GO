package observability

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/GengNSCUTer/local-life-service-platform-GO/common/auth"
	"github.com/GengNSCUTer/local-life-service-platform-GO/common/deployment"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/zrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	gcodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const RequestIDHeader = "X-Request-ID"

type requestIDKey struct{}

func RequestID(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		return id
	}
	return rand.Text()
}

func requestContext(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

func safeRequestID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func (r *Registry) Server(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	md, _ := metadata.FromIncomingContext(ctx)
	headers := make(map[string]string, 2)
	for _, key := range []string{"traceparent", "tracestate"} {
		if values := md.Get(key); len(values) == 1 {
			headers[key] = values[0]
		}
	}
	id := ""
	if values := md.Get(auth.RequestIDMetadata); len(values) == 1 && safeRequestID(values[0]) {
		id = values[0]
	}
	ctx = RestoreTrace(ctx, headers)
	ctx, span := StartSpan(ctx, info.FullMethod, trace.SpanKindServer)
	defer span.End()
	if id != "" {
		ctx = logx.WithFields(requestContext(ctx, id), logx.Field("request_id", id))
		span.SetAttributes(attribute.String("hmdp.request_id", id))
	}
	response, err := handler(ctx, req)
	code := status.Code(err)
	r.rpc.WithLabelValues(info.FullMethod, "server", code.String()).Observe(time.Since(start).Seconds())
	recordRPC(span, code)
	return response, err
}

func (r *Registry) NewRPCClient(conf zrpc.RpcClientConf, replayable ...string) (zrpc.Client, error) {
	conf.Middlewares.Trace = false
	conf.Middlewares.Timeout = true
	if conf.Timeout <= 0 {
		conf.Timeout = 2000
	}
	allowed := make(map[string]bool, len(replayable))
	for _, method := range replayable {
		allowed[method] = true
	}
	dialOptions := []zrpc.ClientOption{zrpc.WithDialOption(grpc.WithDisableRetry())}
	tlsConfig, err := deployment.RPCCredentials()
	if err != nil {
		return nil, err
	}
	if tlsConfig != nil {
		dialOptions = append(dialOptions, zrpc.WithDialOption(grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig))))
	}
	dialOptions = append(dialOptions, zrpc.WithUnaryClientInterceptor(func(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		start := time.Now()
		ctx, span := StartSpan(ctx, method, trace.SpanKindClient)
		defer span.End()
		for key, value := range TraceHeaders(ctx) {
			if key != auth.RequestIDMetadata {
				ctx = metadata.AppendToOutgoingContext(ctx, key, value)
			}
		}
		deadline, bounded := ctx.Deadline()
		err := invoke(ctx, method, req, reply, conn, opts...)
		if allowed[method] && status.Code(err) == gcodes.Unavailable && bounded && time.Until(deadline) > 75*time.Millisecond {
			pause := time.NewTimer(15 * time.Millisecond)
			defer pause.Stop()
			select {
			case <-ctx.Done():
			case <-pause.C:
				span.AddEvent("rpc.retry")
				err = invoke(ctx, method, req, reply, conn, opts...)
			}
		}
		code := status.Code(err)
		r.rpc.WithLabelValues(method, "client", code.String()).Observe(time.Since(start).Seconds())
		recordRPC(span, code)
		return err
	}))
	return zrpc.NewClient(conf, dialOptions...)
}

func recordRPC(span trace.Span, code gcodes.Code) {
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
	if code != gcodes.OK {
		span.SetStatus(codes.Error, code.String())
	}
}
