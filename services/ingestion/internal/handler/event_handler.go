package handler

import (
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/arka-bhat/streamrank/ingestion/internal/kafka"
	"github.com/arka-bhat/streamrank/ingestion/internal/model"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

// EventHandler handles HTTP requests for race events
type EventHandler struct {
	producer *kafka.Producer
}

// NewEventHandler creates a new event handler
func NewEventHandler(producer *kafka.Producer) *EventHandler {
	return &EventHandler{
		producer: producer,
	}
}

// CreateEvent handles POST /api/v1/events
func (h *EventHandler) CreateEvent(c *gin.Context) {
	var event model.RaceEvent

	// Parse JSON from request body
	if err := c.ShouldBindJSON(&event); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid request body",
			"details": err.Error(),
		})
		return
	}

	// Generate event ID if not provided
	if event.EventID == "" {
		event.EventID = uuid.New().String()
	}

	// Set timestamp if not provided
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now()
	}

	// Validate required fields
	if err := h.validateEvent(&event); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Validation failed",
			"details": err.Error(),
		})
		return
	}

	// Send to Kafka asynchronously (background processing)
	if err := h.producer.SendAsync(&event); err != nil {
		log.Printf("Failed to queue event: %v", err)
		c.JSON(http.StatusServiceUnavailable, gin.H{
			"error": "Failed to queue event",
			"details": "Service is busy, please try again",
		})
		return
	}

	// Return success immediately
	c.JSON(http.StatusAccepted, gin.H{
		"message": "Event accepted for processing",
		"event_id": event.EventID,
	})
}

// CreateBulkEvents handles POST /api/v1/events/bulk
// This shows how multiple events can be queued quickly
func (h *EventHandler) CreateBulkEvents(c *gin.Context) {
	var events []model.RaceEvent

	if err := c.ShouldBindJSON(&events); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Invalid request body",
			"details": err.Error(),
		})
		return
	}

	if len(events) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "No events provided",
		})
		return
	}

	if len(events) > 1000 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Too many events (max 1000)",
		})
		return
	}

	accepted := 0
	failed := 0

	// Queue all events
	for i := range events {
		event := &events[i]

		// Generate ID and timestamp
		if event.EventID == "" {
			event.EventID = uuid.New().String()
		}
		if event.Timestamp.IsZero() {
			event.Timestamp = time.Now()
		}

		// Validate
		if err := h.validateEvent(event); err != nil {
			log.Printf("Invalid event in bulk: %v", err)
			failed++
			continue
		}

		// Send async
		if err := h.producer.SendAsync(event); err != nil {
			log.Printf("Failed to queue event: %v", err)
			failed++
		} else {
			accepted++
		}
	}

	c.JSON(http.StatusAccepted, gin.H{
		"message": "Bulk events processed",
		"accepted": accepted,
		"failed": failed,
		"total": len(events),
	})
}

// SimulateRace simulates a race with generated events
func (h *EventHandler) SimulateRace(c *gin.Context) {
	raceID := c.Param("race_id")
	if raceID == "" {
		raceID = "test_race_" + uuid.New().String()[:8]
	}

	// Simulate 10 lap complete events
	numEvents := 10
	drivers := []string{"VER", "HAM", "LEC", "NOR", "SAI"}

	for lap := 1; lap <= numEvents; lap++ {
		for pos, driver := range drivers {
			event := &model.RaceEvent{
				EventID:   uuid.New().String(),
				RaceID:    raceID,
				Timestamp: time.Now(),
				EventType: model.EventTypeLapComplete,
				DriverID:  driver,
				Data: map[string]any{
					"position":     pos + 1,
					"lap_number":   lap,
					"lap_time_ms":  75000 + (lap * 100) + (pos * 50),
					"tire_compound": "soft",
				},
			}

			if err := h.producer.SendAsync(event); err != nil {
				log.Printf("Failed to queue simulated event: %v", err)
			}
		}
	}

	c.JSON(http.StatusAccepted, gin.H{
		"message": "Race simulation started",
		"race_id": raceID,
		"events": numEvents * len(drivers),
	})
}

// validateEvent validates required fields
func (h *EventHandler) validateEvent(event *model.RaceEvent) error {
	if event.RaceID == "" {
		return fmt.Errorf("race_id is required")
	}
	if event.EventType == "" {
		return fmt.Errorf("event_type is required")
	}
	if event.DriverID == "" {
		return fmt.Errorf("driver_id is required")
	}
	if event.Data == nil {
		return fmt.Errorf("data is required")
	}

	// Validate event type
	validTypes := map[model.EventType]bool{
		model.EventTypePositionChange: true,
		model.EventTypeLapComplete:    true,
		model.EventTypePitStop:        true,
		model.EventTypeIncident:       true,
	}

	if !validTypes[event.EventType] {
		return fmt.Errorf("invalid event_type: %s", event.EventType)
	}

	return nil
}

// HealthCheck handles GET /health
func (h *EventHandler) HealthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status": "healthy",
		"service": "ingestion-service",
		"timestamp": time.Now(),
	})
}