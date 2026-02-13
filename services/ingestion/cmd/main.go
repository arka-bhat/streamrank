package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/arka-bhat/streamrank/ingestion/internal/config"
	"github.com/arka-bhat/streamrank/ingestion/internal/handler"
	"github.com/arka-bhat/streamrank/ingestion/internal/kafka"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	log.Println("Starting Ingestion Service...")

	cfg := config.LoadConfig() // Load configuration

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, 4) // Create Kafka producer with 4 workers
	if err != nil {
		log.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	eventHandler := handler.NewEventHandler(producer) // Create HTTP handler
	router := gin.Default() // Setup Gin router
	router.GET("/health", eventHandler.HealthCheck) // Health check endpoint
	router.GET("/metrics", gin.WrapH(promhttp.Handler())) // Prometheus metrics endpoint
	v1 := router.Group("/api/v1") // API routes
	{
		v1.POST("/events", eventHandler.CreateEvent)
		v1.POST("/events/bulk", eventHandler.CreateBulkEvents)
		v1.POST("/simulate/:race_id", eventHandler.SimulateRace)
	}

	server := &http.Server{ // Create HTTP server
		Addr:    ":" + cfg.ServerPort,
		Handler: router,
	}

	// Start server in a goroutine (so we can handle shutdown)
	go func() {
		log.Printf("Server listening on port %s", cfg.ServerPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Wait for interrupt signal (Ctrl+C)
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down server...")

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Shutdown HTTP server
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	// Close Kafka producer (waits for all workers to finish)
	log.Println("Closing Kafka producer...")
	if err := producer.Close(); err != nil {
		log.Printf("Error closing producer: %v", err)
	}

	log.Println("Server exited")
}