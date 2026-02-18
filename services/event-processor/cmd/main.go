package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/arka-bhat/streamrank/event-processor/internal/config"
	"github.com/arka-bhat/streamrank/event-processor/internal/kafka"
	"github.com/arka-bhat/streamrank/event-processor/internal/processor"
)

func main() {
	log.Println("Starting Event Processor Service...")
	// Load configuration
	cfg := config.LoadConfig()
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

	// Wait for interrupt signal (Ctrl+C)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down Event Processor...")

	// Consumer.Close() is called via defer
	// It will:
	// 1. Cancel context
	// 2. Close channels
	// 3. Wait for all goroutines
	// 4. Close Kafka connections

	log.Println("Event Processor stopped")
}