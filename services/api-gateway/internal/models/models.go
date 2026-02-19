package models

import "time"

type RaceState struct {
	RaceID    string    `json:"race_id"`
	RaceName  string    `json:"race_name"`
	Status    string    `json:"status"`
	Lap       int       `json:"current_lap"`
	TotalLaps int       `json:"total_laps"`
	Leader    string    `json:"leader"`
	UpdatedAt time.Time `json:"updated_at"`
}

type LeaderboardEntry struct {
	Position   int     `json:"position"`
	DriverID   string  `json:"driver_id"`
	DriverName string  `json:"driver_name"`
	TeamName   string  `json:"team_name"`
	LapTime    float64 `json:"lap_time"`
	Gap        string  `json:"gap"`
}

type WebSocketMessage struct {
	Type   	string    `json:"type"` // "race_update", "leaderboard_update", "alert"
	RaceID 	string    `json:"race_id"`
	Data   	any       `json:"data"`
	Time   	time.Time `json:"timestamp"`
}
