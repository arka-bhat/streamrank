package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/arka-bhat/streamrank/api-gateway/internal/client"
	"github.com/arka-bhat/streamrank/api-gateway/internal/config"
	"github.com/arka-bhat/streamrank/api-gateway/internal/handler"
	"github.com/arka-bhat/streamrank/api-gateway/internal/middleware"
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
	
	// Create middlewares
	rateLimiter := middleware.NewRateLimiter(2, 5) // 2 req/sec, burst of 5
	auth := middleware.NewAuthMiddleware([]string{
		"secret-key-123",      // Demo key 1
		"another-key-456",     // Demo key 2
		"dev-test-key-789",    // Demo key 3
	})

	// Start cleanup goroutine for rate limiter (runs every 5 minutes)
	go func() {
		ticker := time.NewTicker(5 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			rateLimiter.Cleanup()
			log.Println("Rate limiter cleanup completed")
		}
	}()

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
	v1.Use(rateLimiter.Middleware())  // rate limiting
	v1.Use(auth.Middleware())         // authentication
	{
		v1.GET("/races/:race_id", raceHandler.GetRaceState)
		v1.GET("/races/:race_id/leaderboard", raceHandler.GetLeaderboard)
	}

	// Start server
	log.Printf("API Gateway listening on port %s", cfg.ServerPort)
	log.Printf("Query Service URL: %s", cfg.QueryServiceURL)
	log.Println("Valid API keys: secret-key-123, another-key-456, dev-test-key-789")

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