package observability

import (
	"context"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func Produce(ctx context.Context, topic string, message *kafka.Message) trace.Span {
	ctx, span := StartSpan(ctx, "kafka publish "+topic, trace.SpanKindProducer,
		trace.WithAttributes(attribute.String("messaging.destination.name", topic)))
	for key, value := range TraceHeaders(ctx) {
		message.Headers = append(message.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	return span
}

func Consume(ctx context.Context, message kafka.Message, name string, options ...trace.SpanStartOption) (context.Context, trace.Span) {
	var headers map[string]string
	for _, header := range message.Headers {
		if (header.Key != "traceparent" && header.Key != "tracestate" && header.Key != "x-request-id") || len(header.Value) > 512 {
			continue
		}
		if headers == nil {
			headers = make(map[string]string, 3)
		}
		headers[header.Key] = string(header.Value)
	}
	return StartSpan(RestoreTrace(ctx, headers), name, trace.SpanKindConsumer, append(options,
		trace.WithAttributes(attribute.String("messaging.destination.name", message.Topic),
			attribute.Int("messaging.destination.partition.id", message.Partition),
			attribute.Int64("messaging.kafka.offset", message.Offset)))...)
}
