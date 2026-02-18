package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/arka-bhat/streamrank/event-processor/internal/config"
	"github.com/arka-bhat/streamrank/event-processor/internal/model"
	"github.com/arka-bhat/streamrank/event-processor/internal/processor"
	"github.com/google/uuid"
)

type Consumer struct {
	consumer 		sarama.ConsumerGroup
	enricher 		*processor.Enricher
	producer 		*Producer
	topics 			*config.OutputTopics

	eventChannel 	chan *model.RaceEvent
	resultChannel	chan *processor.ProcessResult

	ctx 			context.Context
	cancel 			context.CancelFunc
	wg 				sync.WaitGroup
}

func NewConsumer(brokers []string, groupId string, enricher *processor.Enricher, producer *Producer, topic *config.OutputTopics) (*Consumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.NewBalanceStrategyRoundRobin()
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Return.Errors = true

	consumer, err := sarama.NewConsumerGroup(brokers, groupId, config)

	if err != nil {
		return nil, fmt.Errorf("failed to create consumer group: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &Consumer{
		consumer: consumer,
		enricher: enricher,
		producer: producer,
		topics: topic,
		eventChannel: make(chan *model.RaceEvent, 100),
		resultChannel: make(chan *processor.ProcessResult, 100),
		ctx: ctx,
		cancel: cancel,
		wg: sync.WaitGroup{},
	}

	return c, nil
}

// Start begins consuming and processing with worker pool
func (c *Consumer) Start(topic string, numWorkers int) error{
	log.Printf("Starting consumer with %d workers", numWorkers)

	for i := range numWorkers {
		c.wg.Add(1)
		go c.worker(i)
	}

	c.wg.Add(1)
	go c.publisher()

	c.wg.Add(1)
	go func() error{
		defer c.wg.Done()
		for {
			if err := c.consumer.Consume(c.ctx, []string{topic}, c); err != nil {
				return fmt.Errorf("Error from consumer start: %v", err)
			}
			if err := c.ctx.Err(); err != nil {
				return fmt.Errorf("Error from consumer start: %v", err)
			}
		}
	}()

	return nil
}

// Setup is called by Sarama at the beginning of a session
func (c *Consumer) Setup(session sarama.ConsumerGroupSession) error {
	log.Printf("Consumer group session started, member_id=%s generation_id=%d", 
		session.MemberID(), session.GenerationID())
	return nil
}

func (c *Consumer) Cleanup(session sarama.ConsumerGroupSession) error {
	log.Printf("Consumer group session ended")
	return nil
}

// ConsumeClaim is called by Sarama to process messages
// This function receives messages from Kafka and sends them to the worker pool
func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for{
		select{
		case message := <- claim.Messages():
			log.Printf("Raw message received from Kafka") 
			if message == nil {
				log.Println("Received nil message, returning")
				return nil
			}

			var event model.RaceEvent
			if err := json.Unmarshal(message.Value, &event); err != nil {
				log.Printf("Failed to unmarshal message: %v", err)
				session.MarkMessage(message, "")
				continue
			}

			log.Printf("Received event: %s (type=%s, driver=%s)", event.EventID, event.EventType, event.DriverID)
			
			// Send to worker pool with cancellation check
            select {
            case c.eventChannel <- &event: // Event successfully queued
				log.Printf("Sent event to channel")
            case <-c.ctx.Done():
                return nil  // Stop if context cancelled
            }

            // Mark message as processed (commit to Kafka)
            session.MarkMessage(message, "")

		case <- c.ctx.Done():
			return nil
		}
	}
}

// worker reads events from eventCh, enriches them, and sends results to resultCh
// This is the FAN-OUT part - multiple workers process in parallel!
func (c *Consumer) worker(id int) {
	log.Printf("Worked %d started", id)
	defer c.wg.Done()


	for {
		select {
		case event, ok := <- c.eventChannel:
			if !ok{
				log.Println("Worker stopped (channel closed)")
				return
			}
			log.Printf("Worker %d processing event %s", id, event.EventID)
			enrichedEvent, err := c.enricher.EnrichEvent(event)
			processedResult := &processor.ProcessResult{
				Original: event,
				Enriched: enrichedEvent,
				Error: err,
			}

			select{
			case c.resultChannel <- processedResult:
				//added to channel
			case <- c.ctx.Done():
				return
			}
		case <- c.ctx.Done():
			log.Printf("Worker %d stopped", id)
			return
		}
	}
}

// publisher reads from resultCh and publishes to Kafka topics
// This is the FAN-IN part - collects results from all workers!
func (c *Consumer) publisher() {
	defer c.wg.Done()
	log.Printf("Publisher started")
	
	for {
		select {
		case result, ok := <-c.resultChannel:
			if !ok {
				log.Printf("Publisher stopped (channel closed)")
				return
			}
			
			if result.Error != nil {
				log.Printf("Failed to enrich event %s: %v", 
					result.Original.EventID, result.Error)
				// TODO: Send to dead-letter queue
			}

			// Route the enriched event
			if err := c.routeEnrichedEvent(result.Enriched); err != nil {
				log.Printf("Failed to route event %s: %v", 
					result.Enriched.EventID, err)
				// Event failed to publish - could retry or send to DLQ
			}

		case <-c.ctx.Done():
			log.Printf("Publisher stopped (context cancelled)")
			return
		}
	}
}

// routeEnrichedEvent publishes the enriched event to the appropriate Kafka topics
func (c *Consumer) routeEnrichedEvent(enriched *model.EnrichedEvent) error {
	// 1. Always publish to validated_race_events
	if err := c.producer.SendMessage(c.topics.Validated, enriched.RaceID, enriched); err != nil {
		return fmt.Errorf("failed to publish to validated topic: %w", err)
	}

	// 2. If lap_complete, also publish to lap_complete_events
	if enriched.EventType == model.EventTypeLapComplete {
		if err := c.producer.SendMessage(c.topics.LapComplete, enriched.RaceID, enriched); err != nil {
			return fmt.Errorf("failed to publish to lap_complete topic: %w", err)
		}
	}

	// 3. If position_change, publish to significant_moments
	if enriched.EventType == model.EventTypePositionChange {
		if err := c.producer.SendMessage(c.topics.SignificantMoments, enriched.RaceID, enriched); err != nil {
			return fmt.Errorf("failed to publish to significant_moments topic: %w", err)
		}
	}

	// 4. If fastest lap, create alert and publish
	if enriched.Metadata.IsFastestLap {
		alert := &model.Alert{
			AlertID:   "alert_" + uuid.NewString(),
			AlertType: "fastest_lap",
			RaceID:    enriched.RaceID,
			DriverID:  enriched.DriverID,
			Message:   fmt.Sprintf("%s set fastest lap in %s!", enriched.DriverName, enriched.RaceName),
			Timestamp: time.Now(),
			Data:      enriched.Data,
		}
		
		if err := c.producer.SendMessage(c.topics.Alerts, enriched.RaceID, alert); err != nil {
			return fmt.Errorf("failed to publish alert: %w", err)
		}
	}

	return nil
}

func (c *Consumer) Close() error {
	log.Println("Shutting down consumer...")
	// 1. Cancel context (stop all goroutines)
	c.cancel()
	// 2. Close channels (signal goroutines)
	close(c.eventChannel)
	close(c.resultChannel)
	// 3. Wait for all goroutines to finish
	c.wg.Wait()
	// 4. Close Kafka consumer
	if err := c.consumer.Close(); err != nil {
		return fmt.Errorf("failed to close consumer: %w", err)
	}

	log.Println("Consumer shut down successfully")
	return nil
}