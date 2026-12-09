package deployment

import (
	"context"
	"database/sql"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

// Leave time to write the response within Kubernetes' one-second probe timeout.
const workerProbeTimeout = 750 * time.Millisecond

// StartWorkerHealth exposes the same probe paths as Trade and Social workers.
func StartWorkerHealth(ctx context.Context, addr string, pool *sql.DB, brokers []string, topics ...string) (ready func(), stop func() error, err error) {
	if !Kubernetes() {
		return nil, func() error { return nil }, nil
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}
	var started atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		if !started.Load() || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		probe, cancel := context.WithTimeout(r.Context(), workerProbeTimeout)
		defer cancel()
		if pool.PingContext(probe) != nil || !workerKafkaReady(probe, brokers, topics) || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return func() { started.Store(true) }, server.Close, nil
}

func workerKafkaReady(ctx context.Context, brokers, topics []string) bool {
	// A reused kafka-go transport can return cached metadata even after the broker goes down.
	transport := &kafka.Transport{Context: ctx, DialTimeout: workerProbeTimeout, MetadataTopics: topics}
	defer transport.CloseIdleConnections()
	client := kafka.Client{Addr: kafka.TCP(brokers...), Transport: transport}
	metadata, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
	if err != nil || len(metadata.Topics) != len(topics) {
		return false
	}
	for _, topic := range metadata.Topics {
		if topic.Error != nil || len(topic.Partitions) == 0 {
			return false
		}
		for _, partition := range topic.Partitions {
			if partition.Error != nil || partition.Leader.Host == "" {
				return false
			}
		}
	}
	return true
}
