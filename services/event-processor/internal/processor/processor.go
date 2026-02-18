package processor

import "github.com/arka-bhat/streamrank/event-processor/internal/model"

// ProcessResult contains the result of processing an event
type ProcessResult struct {
	Original *model.RaceEvent
	Enriched *model.EnrichedEvent
	Error    error
}