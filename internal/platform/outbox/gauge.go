package outbox

import (
	"context"
	"math"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"
)

func RegisterGauge(reg prometheus.Registerer, db *gorm.DB, name, help, query string) {
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var value float64
		if err := db.WithContext(ctx).Raw(query).Row().Scan(&value); err != nil {
			return math.NaN()
		}
		return value
	}))
}
