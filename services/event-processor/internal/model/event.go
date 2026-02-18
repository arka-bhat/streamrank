package model

import "time"

type EventType string

const (
	EventTypePositionChange EventType = "position_change"
	EventTypeLapComplete    EventType = "lap_complete"
	EventTypePitStop        EventType = "pit_stop"
	EventTypeIncident       EventType = "incident"
)

// RaceEvent is what we receive from Kafka
type RaceEvent struct {
	EventID   string         `json:"event_id"`
	RaceID    string         `json:"race_id"`
	Timestamp time.Time      `json:"timestamp"`
	EventType EventType      `json:"event_type"`
	DriverID  string         `json:"driver_id"`
	Data      map[string]any `json:"data"`
}

// EnrichedEvent is what we produce after enrichment
type EnrichedEvent struct {
	EventID    string         `json:"event_id"`
	RaceID     string         `json:"race_id"`
	RaceName   string         `json:"race_name"` // ← Added by enrichment
	Timestamp  time.Time      `json:"timestamp"`
	EventType  EventType      `json:"event_type"`
	DriverID   string         `json:"driver_id"`
	DriverName string         `json:"driver_name"` // ← Added by enrichment
	TeamName   string         `json:"team_name"`   // ← Added by enrichment
	Data       map[string]any `json:"data"`
	Metadata   EventMetadata  `json:"metadata"` // ← Added by enrichment
}

// EventMetadata contains calculated information
type EventMetadata struct {
	ProcessedAt    time.Time `json:"processed_at"`
	IsFastestLap   bool      `json:"is_fastest_lap,omitempty"`
	IsPersonalBest bool      `json:"is_personal_best,omitempty"`
	PositionChange int       `json:"position_change,omitempty"` // +2 = gained 2 positions
}

// Alert represents an alert to be sent
type Alert struct {
	AlertID   string         `json:"alert_id"`
	AlertType string         `json:"alert_type"` // "fastest_lap", "overtake", "incident"
	RaceID    string         `json:"race_id"`
	DriverID  string         `json:"driver_id"`
	Message   string         `json:"message"`
	Timestamp time.Time      `json:"timestamp"`
	Data      map[string]any `json:"data"`
}
