package handler

import (
	"log"
	"net/http"

	"github.com/arka-bhat/streamrank/api-gateway/internal/client"
	"github.com/gin-gonic/gin"
)

// RaceHandler handles race-related HTTP requests
type RaceHandler struct {
	queryClient *client.QueryClient
}

// NewRaceHandler creates a new race handler
func NewRaceHandler(queryClient *client.QueryClient) *RaceHandler {
	return &RaceHandler{
		queryClient: queryClient,
	}
}

// GetRaceState handles GET /api/v1/races/:race_id
func (h *RaceHandler) GetRaceState(c *gin.Context) {
	raceID := c.Param("race_id")
	if raceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "race_id is missing or empty"})
		return
	}

	raceState, err := h.queryClient.GetRaceState(raceID)
	if err != nil {
		log.Printf("Failed to get race state: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch race state"})
		return
	}
	
	c.JSON(http.StatusOK, gin.H{"race_state": raceState})
}


// GetLeaderboard handles GET /api/v1/races/:race_id/leaderboard
func (h *RaceHandler) GetLeaderboard(c *gin.Context) {
	raceID := c.Param("race_id")
	if raceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "race_id is missing or empty"})
		return
	}

	leaderboard, err := h.queryClient.GetLeaderboard(raceID)
	if err != nil {
		log.Printf("Failed to get race state: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to fetch race state"})
		return
	}
	
	c.JSON(http.StatusOK, gin.H{"leaderboard": leaderboard})
}

// HealthCheck handles GET /health
func (h *RaceHandler) HealthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "healthy",
		"service": "api-gateway",
	})
}