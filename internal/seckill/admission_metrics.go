package seckill

import (
	"strconv"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

type admissionMetrics struct {
	feedback, budget   *prometheus.GaugeVec
	updates, requests  *prometheus.CounterVec
	dropped, fallbacks prometheus.Counter
	mu                 sync.Mutex
	inFallback         bool
}

func registerAdmissionMetrics(reg prometheus.Registerer, hard int) *admissionMetrics {
	const prefix = "hmdp_seckill_admission_"
	m := &admissionMetrics{
		feedback:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: prefix + "feedback", Help: "Last published shard confirmation count, pending budget and Redis snapshot time."}, []string{"setting"}),
		budget:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: prefix + "budget", Help: "Pending threshold and adaptive mode used by the latest eligible hot request."}, []string{"setting"}),
		updates:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "feedback_updates_total", Help: "Published or failed Worker feedback updates, excluding same-second duplicate writers."}, []string{"result"}),
		requests:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "budget_requests_total", Help: "New saleable hot requests by applied policy, including hard rejections."}, []string{"mode"}),
		dropped:   prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "feedback_dropped_total", Help: "Confirmation observations lost or of uncertain delivery."}),
		fallbacks: prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "fallbacks_total", Help: "First observed request in each period using only hard limits."}),
	}
	reg.MustRegister(m.feedback, m.budget, m.updates, m.requests, m.dropped, m.fallbacks)
	for _, key := range []string{"confirmed_5s", "hot_pending", "updated_at_ms"} {
		m.feedback.WithLabelValues(key)
	}
	m.budget.WithLabelValues("hot_pending").Set(float64(hard))
	m.budget.WithLabelValues("adaptive")
	m.updates.WithLabelValues("success")
	m.updates.WithLabelValues("failure")
	m.requests.WithLabelValues("adaptive")
	m.requests.WithLabelValues("fixed_fallback")
	return m
}

func (s *Service) observeBudget(raw string) {
	if s.metrics == nil || s.metrics.admission == nil {
		return
	}
	m := s.metrics.admission
	n, err := strconv.Atoi(raw)
	adaptive := err == nil && n > 0 && n <= s.admission.HotPending
	m.mu.Lock()
	defer m.mu.Unlock()
	if adaptive {
		m.requests.WithLabelValues("adaptive").Inc()
	} else {
		n = s.admission.PendingLimit
		m.requests.WithLabelValues("fixed_fallback").Inc()
		if !m.inFallback {
			m.fallbacks.Inc()
		}
	}
	m.inFallback = !adaptive
	m.budget.WithLabelValues("hot_pending").Set(float64(n))
	m.budget.WithLabelValues("adaptive").Set(boolValue(adaptive))
}
