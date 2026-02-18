package processor

import (
	"fmt"
	"time"

	"github.com/arka-bhat/streamrank/event-processor/internal/model"
)

type DriverInfo struct {
	DriverID   string
	DriverName string
	TeamName   string
}

type RaceInfo struct {
	RaceID   string
	RaceName string
	Circuit  string
}

// Enricher handles event enrichment
type Enricher struct {
	// In-memory cache of driver and race information
	// In production, this would be Redis or a database
	drivers map[string]DriverInfo
	races   map[string]RaceInfo

	// Track fastest lap per race (for detection)
	fastestLaps map[string]int64 // raceID -> fastest lap time in ms
}

// NewEnricher creates a new enricher with mock data
func NewEnricher() *Enricher {
	return &Enricher{
		drivers:     mockDriverData(),
		races:       mockRaceData(),
		fastestLaps: make(map[string]int64),
	}
}

// mockDriverData returns mock driver information
// In production, this would come from a database or Redis
func mockDriverData() map[string]DriverInfo {
	return map[string]DriverInfo{
		"VER": {DriverID: "VER", DriverName: "Max Verstappen", TeamName: "Red Bull Racing"},
		"HAM": {DriverID: "HAM", DriverName: "Lewis Hamilton", TeamName: "Mercedes"},
		"LEC": {DriverID: "LEC", DriverName: "Charles Leclerc", TeamName: "Ferrari"},
		"NOR": {DriverID: "NOR", DriverName: "Lando Norris", TeamName: "McLaren"},
		"SAI": {DriverID: "SAI", DriverName: "Carlos Sainz", TeamName: "Ferrari"},
	}
}

// mockRaceData returns mock race information
func mockRaceData() map[string]RaceInfo {
	return map[string]RaceInfo{
		"monaco_2024":      {RaceID: "monaco_2024", RaceName: "Monaco Grand Prix", Circuit: "Circuit de Monaco"},
		"silverstone_2024": {RaceID: "silverstone_2024", RaceName: "British Grand Prix", Circuit: "Silverstone"},
		"spa_2024":         {RaceID: "spa_2024", RaceName: "Belgian Grand Prix", Circuit: "Spa-Francorchamps"},
	}
}

// EnrichEvent takes a raw event and enriches it with additional information
func (e *Enricher) EnrichEvent(event *model.RaceEvent) (*model.EnrichedEvent, error) {
	// Step 1: Look up driver info
	driver, exists := e.drivers[event.DriverID]
	if !exists {
		return nil, fmt.Errorf("Driver not found: %s", event.DriverID)
	}

	// Step 2: Look up race info
	race, exists := e.races[event.RaceID]
	if !exists {
		return nil, fmt.Errorf("Race not found: %s", event.RaceID)
	}

	// Step 3: Create EnrichedEvent
	enriched := &model.EnrichedEvent{
		EventID: event.EventID,
		RaceID: event.RaceID,
		DriverID: event.DriverID,
		RaceName: race.RaceName,
		DriverName: driver.DriverName,
		Timestamp: event.Timestamp,
		TeamName: driver.TeamName,
		EventType: event.EventType, 
		Data: event.Data,
		Metadata: model.EventMetadata{
			ProcessedAt: time.Now(),
		},
	}

	// Step 4: Detect if fastest lap (only for lap_complete events)
	if event.EventType == model.EventTypeLapComplete {
		enriched.Metadata.IsFastestLap = e.detectFastestLap(event)
	}

	// Step 5: Return enriched event
	return enriched, nil
}

// detectFastestLap checks if this lap is the fastest in the race so far
func (e *Enricher) detectFastestLap(event *model.RaceEvent) bool {
	// Only works for lap_complete events
	if event.EventType != model.EventTypeLapComplete {
		return false
	}

	// Get lap time from event data
	lapTimeMs, ok := event.Data["lap_time_ms"].(float64)
	if !ok {
		return false
	}

	lapTime := int64(lapTimeMs)

	// Get current fastest lap for this race
	currentFastest, exists := e.fastestLaps[event.RaceID]

	// If no fastest lap yet, or this lap is faster
	if !exists || lapTime < currentFastest {
		e.fastestLaps[event.RaceID] = lapTime
		return true
	}

	return false
}
