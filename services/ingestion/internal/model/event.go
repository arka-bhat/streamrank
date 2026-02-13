package model

import (
	"time"
)

// EventType defines the type of race event
type EventType string

const (
	EventTypePositionChange EventType = "position_change"
	EventTypeLapComplete    EventType = "lap_complete"
	EventTypePitStop        EventType = "pit_stop"
	EventTypeIncident       EventType = "incident"
)

// RaceEvent represents a single race event
type RaceEvent struct {
	EventID   string			`json:"event_id"`
	RaceID    string        	`json:"race_id"`
	Timestamp time.Time    	    `json:"timestamp"`
	EventType EventType  		`json:"event_type"`
	DriverID  string         	`json:"driver_id"`
	Data      map[string]any	`json:"data"`
}

// LapData represents lap-specific data
type LapData struct {
	Position     int    `json:"position"`
	LapNumber    int    `json:"lap_number"`
	LapTimeMs    int64  `json:"lap_time_ms"`
	Sector1Ms    int64  `json:"sector_1_ms,omitempty"`
	Sector2Ms    int64  `json:"sector_2_ms,omitempty"`
	Sector3Ms    int64  `json:"sector_3_ms,omitempty"`
	TireCompound string `json:"tire_compound,omitempty"`
}

// PitStopData represents pit stop data
type PitStopData struct {
	LapNumber    int    `json:"lap_number"`
	Duration     int64  `json:"duration_ms"`
	TireCompound string `json:"tire_compound"`
}

// IncidentData represents incident data
type IncidentData struct {
	LapNumber   int    `json:"lap_number"`
	Description string `json:"description"`
	Severity    string `json:"severity"` // "minor", "major", "critical"
}