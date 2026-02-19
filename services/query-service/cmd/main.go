package main

import (
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

// Temporary: Mock data for testing
type RaceState struct {
	RaceID    	string    	`json:"race_id"`
	RaceName  	string    	`json:"race_name"`
	Status    	string    	`json:"status"`
	Lap       	int       	`json:"current_lap"`
	TotalLaps 	int       	`json:"total_laps"`
	Leader    	string    	`json:"leader"`
	UpdatedAt 	time.Time 	`json:"updated_at"`
}

type LeaderboardEntry struct {
	Position   	int     	`json:"position"`
	DriverID   	string  	`json:"driver_id"`
	DriverName 	string  	`json:"driver_name"`
	TeamName   	string  	`json:"team_name"`
	LapTime    	float64 	`json:"lap_time"`
	Gap        	string  	`json:"gap"`
}

func main() {
	log.Println("Starting Query Service...")

	router := gin.Default()

	// Health check
	router.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "healthy"})
	})

	// Get current race state
	router.GET("/api/v1/races/:race_id", func(c *gin.Context) {
		raceID := c.Param("race_id")
		
		// Mock data
		state := RaceState{
			RaceID:    raceID,
			RaceName:  "Monaco Grand Prix",
			Status:    "racing",
			Lap:       45,
			TotalLaps: 78,
			Leader:    "VER",
			UpdatedAt: time.Now(),
		}
		
		c.JSON(200, state)
	})

	// Get leaderboard
	router.GET("/api/v1/races/:race_id/leaderboard", func(c *gin.Context) {
		// Mock data
		leaderboard := []LeaderboardEntry{
			{Position: 1, DriverID: "VER", DriverName: "Max Verstappen", TeamName: "Red Bull Racing", LapTime: 78.234, Gap: "Leader"},
			{Position: 2, DriverID: "HAM", DriverName: "Lewis Hamilton", TeamName: "Mercedes", LapTime: 78.456, Gap: "+1.234"},
			{Position: 3, DriverID: "LEC", DriverName: "Charles Leclerc", TeamName: "Ferrari", LapTime: 78.567, Gap: "+2.345"},
			{Position: 4, DriverID: "NOR", DriverName: "Lando Norris", TeamName: "McLaren", LapTime: 78.678, Gap: "+3.456"},
			{Position: 5, DriverID: "SAI", DriverName: "Carlos Sainz", TeamName: "Ferrari", LapTime: 78.789, Gap: "+4.567"},
		}
		
		c.JSON(200, leaderboard)
	})

	log.Println("Query Service listening on :9091")
	if err := http.ListenAndServe(":9091", router); err != nil {
		log.Fatal(err)
	}
}