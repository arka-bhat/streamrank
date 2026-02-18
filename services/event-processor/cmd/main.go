package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/arka-bhat/streamrank/event-processor/internal/config"
	"github.com/arka-bhat/streamrank/event-processor/internal/kafka"
	"github.com/arka-bhat/streamrank/event-processor/internal/processor"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	log.Println("Starting Event Processor Service...")
	// Load configuration
	cfg := config.LoadConfig()

	// Start metrics server
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte("OK"))
		})
		log.Println("Metrics server listening on :8081")
		if err := http.ListenAndServe(":8081", nil); err != nil {
			log.Fatalf("Failed to start metrics server: %v", err)
		}
	}()

	// Create enricher
	enricher := processor.NewEnricher()
	// Create Kafka producer
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("Failed to create producer: %v", err)
	}
	defer producer.Close()

	// Create Kafka consumer
	consumer, err := kafka.NewConsumer(
		cfg.KafkaBrokers,
		cfg.ConsumerGroup,
		enricher,
		producer,
		&cfg.OutputTopics,
	)

	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}
	defer consumer.Close()

	// Start consuming with 4 workers
	if err := consumer.Start(cfg.InputTopic, cfg.NumWorkers); err != nil {
		log.Fatalf("Failed to start consumer: %v", err)
	}

	log.Println("Event Processor started successfully")
	log.Printf("Consuming from topic: %s", cfg.InputTopic)
	log.Printf("Worker pool size: %d", cfg.NumWorkers)
	log.Println("Metrics available at http://localhost:8081/metrics")

	// Wait for interrupt signal (Ctrl+C)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Event Processor...")
	log.Println("Event Processor stopped")
}