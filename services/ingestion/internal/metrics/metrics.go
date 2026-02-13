package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// EventsReceived counts total events received
	EventsReceived = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ingestion_events_received_total",
			Help: "Total number of events received",
		},
		[]string{"event_type"},
	)

	// EventsQueued counts events successfully queued
	EventsQueued = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ingestion_events_queued_total",
			Help: "Total number of events queued for processing",
		},
		[]string{"event_type"},
	)

	// EventsFailed counts events that failed to queue
	EventsFailed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "ingestion_events_failed_total",
			Help: "Total number of events that failed to queue",
		},
		[]string{"event_type", "reason"},
	)

	// QueueSize tracks current channel buffer usage
	QueueSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "ingestion_queue_size",
			Help: "Current number of events in queue",
		},
	)

	// RequestDuration tracks HTTP request latency
	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "ingestion_request_duration_seconds",
			Help:    "HTTP request duration in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"endpoint", "method", "status"},
	)
)
