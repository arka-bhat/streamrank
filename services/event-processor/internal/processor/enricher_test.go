package processor

import (
	"testing"
	"time"

	"github.com/arka-bhat/streamrank/event-processor/internal/model"
)

func TestEnrichEvent(t *testing.T) {
	enricher := NewEnricher()

	// Test 1: Valid event
	t.Run("Valid lap complete event", func(t *testing.T) {
		rawEvent := &model.RaceEvent{
			EventID:   "test-123",
			RaceID:    "monaco_2024",
			Timestamp: time.Now(),
			EventType: model.EventTypeLapComplete,
			DriverID:  "VER",
			Data: map[string]interface{}{
				"lap_time_ms": 78234.0,
				"lap_number":  5,
			},
		}

		enriched, err := enricher.EnrichEvent(rawEvent)
		if err != nil {
			t.Fatalf("Expected no error, got: %v", err)
		}

		// Check enriched fields
		if enriched.DriverName != "Max Verstappen" {
			t.Errorf("Expected driver name 'Max Verstappen', got '%s'", enriched.DriverName)
		}

		if enriched.TeamName != "Red Bull Racing" {
			t.Errorf("Expected team 'Red Bull Racing', got '%s'", enriched.TeamName)
		}

		if enriched.RaceName != "Monaco Grand Prix" {
			t.Errorf("Expected race name 'Monaco Grand Prix', got '%s'", enriched.RaceName)
		}

		if enriched.Metadata.IsFastestLap != true {
			t.Error("Expected first lap to be fastest lap")
		}

		t.Logf("✅ Enriched event: %+v", enriched)
	})

	// Test 2: Unknown driver
	t.Run("Unknown driver", func(t *testing.T) {
		rawEvent := &model.RaceEvent{
			EventID:   "test-456",
			RaceID:    "monaco_2024",
			Timestamp: time.Now(),
			EventType: model.EventTypeLapComplete,
			DriverID:  "UNKNOWN",
			Data:      map[string]interface{}{},
		}

		_, err := enricher.EnrichEvent(rawEvent)
		if err == nil {
			t.Fatal("Expected error for unknown driver, got nil")
		}

		t.Logf("✅ Correctly returned error: %v", err)
	})

	// Test 3: Unknown race
	t.Run("Unknown race", func(t *testing.T) {
		rawEvent := &model.RaceEvent{
			EventID:   "test-789",
			RaceID:    "unknown_race",
			Timestamp: time.Now(),
			EventType: model.EventTypeLapComplete,
			DriverID:  "VER",
			Data:      map[string]interface{}{},
		}

		_, err := enricher.EnrichEvent(rawEvent)
		if err == nil {
			t.Fatal("Expected error for unknown race, got nil")
		}

		t.Logf("✅ Correctly returned error: %v", err)
	})

	// Test 4: Fastest lap detection
	t.Run("Fastest lap detection", func(t *testing.T) {
    // Create a fresh enricher for this test to avoid state from previous tests
    testEnricher := NewEnricher()
    
    // First lap - 80 seconds
    lap1 := &model.RaceEvent{
        EventID:   "lap1",
        RaceID:    "monaco_2024",
        EventType: model.EventTypeLapComplete,
        DriverID:  "VER",
        Timestamp: time.Now(),
        Data:      map[string]interface{}{"lap_time_ms": 80000.0},
    }

    enriched1, err := testEnricher.EnrichEvent(lap1)
    if err != nil {
        t.Fatalf("Failed to enrich lap1: %v", err)
    }
    t.Logf("Lap 1: time=%v, isFastest=%v", lap1.Data["lap_time_ms"], enriched1.Metadata.IsFastestLap)
    if !enriched1.Metadata.IsFastestLap {
        t.Error("First lap should be fastest")
    }

    // Slower lap - 85 seconds
    lap2 := &model.RaceEvent{
        EventID:   "lap2",
        RaceID:    "monaco_2024",
        EventType: model.EventTypeLapComplete,
        DriverID:  "HAM",
        Timestamp: time.Now(),
        Data:      map[string]interface{}{"lap_time_ms": 85000.0},
    }

    enriched2, err := testEnricher.EnrichEvent(lap2)
    if err != nil {
        t.Fatalf("Failed to enrich lap2: %v", err)
    }
    t.Logf("Lap 2: time=%v, isFastest=%v", lap2.Data["lap_time_ms"], enriched2.Metadata.IsFastestLap)
    if enriched2.Metadata.IsFastestLap {
        t.Errorf("Slower lap (85000ms) should not be fastest when current fastest is 80000ms")
    }

    // Faster lap - 75 seconds
    lap3 := &model.RaceEvent{
        EventID:   "lap3",
        RaceID:    "monaco_2024",
        EventType: model.EventTypeLapComplete,
        DriverID:  "LEC",
        Timestamp: time.Now(),
        Data:      map[string]interface{}{"lap_time_ms": 75000.0},
    }

    enriched3, err := testEnricher.EnrichEvent(lap3)
    if err != nil {
        t.Fatalf("Failed to enrich lap3: %v", err)
    }
    t.Logf("Lap 3: time=%v, isFastest=%v", lap3.Data["lap_time_ms"], enriched3.Metadata.IsFastestLap)
    if !enriched3.Metadata.IsFastestLap {
        t.Errorf("Faster lap (75000ms) should be fastest when current fastest is 80000ms")
    }

    t.Log("✅ Fastest lap detection working correctly")
})
}