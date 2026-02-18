package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// EventsConsumed counts total events consumed from Kafka
	EventsConsumed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "event_processor_events_consumed_total",
			Help: "Total number of events consumed from Kafka",
		},
		[]string{"topic"},
	)

	// EventsProcessed counts successfully processed events
	EventsProcessed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "event_processor_events_processed_total",
			Help: "Total number of events successfully processed",
		},
		[]string{"event_type"},
	)

	// EventsFailed counts failed events
	EventsFailed = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "event_processor_events_failed_total",
			Help: "Total number of events that failed processing",
		},
		[]string{"event_type", "reason"},
	)

	// EventsPublished counts events published to output topics
	EventsPublished = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "event_processor_events_published_total",
			Help: "Total number of events published to output topics",
		},
		[]string{"topic"},
	)

	// EnrichmentDuration tracks how long enrichment takes
	EnrichmentDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "event_processor_enrichment_duration_seconds",
			Help:    "Duration of event enrichment",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"event_type"},
	)

	// WorkerQueueSize tracks channel buffer usage
	WorkerQueueSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "event_processor_worker_queue_size",
			Help: "Current number of events in worker queue",
		},
	)

	// ResultQueueSize tracks result channel buffer usage
	ResultQueueSize = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "event_processor_result_queue_size",
			Help: "Current number of results in result queue",
		},
	)

	// AlertsGenerated counts alerts generated
	AlertsGenerated = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "event_processor_alerts_generated_total",
			Help: "Total number of alerts generated",
		},
		[]string{"alert_type"},
	)
)