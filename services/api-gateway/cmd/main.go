package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/arka-bhat/streamrank/api-gateway/internal/client"
	"github.com/arka-bhat/streamrank/api-gateway/internal/config"
	"github.com/arka-bhat/streamrank/api-gateway/internal/handler"
	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
)

func main() {
	log.Println("Starting API Gateway...")

	// Load configuration
	cfg := config.LoadConfig()

	// Create Query Service client
	queryClient := client.NewQueryClient(cfg.QueryServiceURL)

	// Create handlers
	raceHandler := handler.NewRaceHandler(queryClient)

	// Setup Gin router
	router := gin.Default()

	// CORS middleware
	router.Use(cors.New(cors.Config{
		AllowOrigins:     cfg.AllowedOrigins,
		AllowMethods:     []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowHeaders:     []string{"Origin", "Content-Type", "Accept", "Authorization"},
		ExposeHeaders:    []string{"Content-Length"},
		AllowCredentials: true,
	}))

	// Health check
	router.GET("/health", raceHandler.HealthCheck)

	// API routes
	v1 := router.Group("/api/v1")
	{
		v1.GET("/races/:race_id", raceHandler.GetRaceState)
		v1.GET("/races/:race_id/leaderboard", raceHandler.GetLeaderboard)
	}

	// Start server
	log.Printf("API Gateway listening on port %s", cfg.ServerPort)
	log.Printf("Query Service URL: %s", cfg.QueryServiceURL)

	server := &http.Server{
		Addr:    ":" + cfg.ServerPort,
		Handler: router,
	}

	// Start server in goroutine
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed: %v", err)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down API Gateway...")
	log.Println("API Gateway stopped")
}