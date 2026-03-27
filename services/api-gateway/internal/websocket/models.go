package websocket

import "time"

// MessageType defines the type of WebSocket message
type MessageType string

const (
	MessageTypeLeaderboardUpdate MessageType = "leaderboard_update"
	MessageTypeAlert             MessageType = "alert"
	MessageTypePositionChange    MessageType = "position_change"
	MessageTypeRaceState         MessageType = "race_state"
	MessageTypePing              MessageType = "ping"
	MessageTypePong              MessageType = "pong"
)

// Message represents a WebSocket message
type Message struct {
	Type      MessageType `json:"type"`
	RaceID    string      `json:"race_id"`
	Data      any         `json:"data"`
	Timestamp time.Time   `json:"timestamp"`
}

// LeaderboardUpdate represents a leaderboard update
type LeaderboardUpdate struct {
	Positions []Position `json:"positions"`
}

type Position struct {
	Position   int     `json:"position"`
	DriverID   string  `json:"driver_id"`
	DriverName string  `json:"driver_name"`
	TeamName   string  `json:"team_name"`
	LapTime    float64 `json:"lap_time"`
	Gap        string  `json:"gap"`
}

// AlertData represents an alert message
type AlertData struct {
	AlertType string `json:"alert_type"`
	DriverID  string `json:"driver_id"`
	Message   string `json:"message"`
}

// RaceStateData represents current race state
type RaceStateData struct {
	Status    string `json:"status"`
	Lap       int    `json:"current_lap"`
	TotalLaps int    `json:"total_laps"`
	Leader    string `json:"leader"`
}
