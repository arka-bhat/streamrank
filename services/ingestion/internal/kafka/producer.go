package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/arka-bhat/streamrank/ingestion/internal/model"
)

// Producer handles sending messages to Kafka
type Producer struct {
	producer sarama.SyncProducer
	eventCh  chan *model.RaceEvent // Channel for async sending
	wg       sync.WaitGroup        // WaitGroup to track goroutines
	ctx      context.Context
	cancel   context.CancelFunc
}

// NewProducer creates a new Kafka producer with worker pool
func NewProducer(brokers []string, numWorkers int) (*Producer, error) {
	// Kafka configuration
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForAll // Wait for all replicas
	config.Producer.Retry.Max = 3                    // Retry up to 3 times
	config.Producer.Return.Successes = true

	// Create sync producer (we'll use it in goroutines)
	producer, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	p := &Producer{
		producer: producer,
		eventCh:  make(chan *model.RaceEvent, 100), // Buffer of 100 events
		ctx:      ctx,
		cancel:   cancel,
	}

	// Start worker goroutines (WORKER POOL pattern)
	for i := range numWorkers {
		p.wg.Add(1)
		go p.worker(i)
	}

	log.Printf("Started %d Kafka producer workers", numWorkers)

	return p, nil
}

// worker is a goroutine that reads from channel and sends to Kafka
func (p *Producer) worker(id int) {
	defer p.wg.Done() // Signal when this goroutine finishes

	log.Printf("Worker %d started", id)

	//runs until the channel is closed
	for {
		select {
		case event, ok := <-p.eventCh:
			// Channel closed, exit goroutine
			if !ok {
				log.Printf("Worker %d stopped (channel closed)", id)
				return
			}

			// Send event to Kafka
			if err := p.sendToKafka(event); err != nil {
				log.Printf("Worker %d: Failed to send event: %v", id, err)
				// In production, you'd send to dead-letter queue here
			} else {
				log.Printf("Worker %d: Sent event %s to Kafka", id, event.EventID)
			}

		case <-p.ctx.Done():
			// Context cancelled, exit goroutine
			log.Printf("Worker %d stopped (context cancelled)", id)
			return
		}
	}
}

// SendAsync sends event asynchronously through the channel
// This is what HTTP handlers will call
func (p *Producer) SendAsync(event *model.RaceEvent) error {
	select {
	case p.eventCh <- event:
		return nil // Successfully added to channel (buffer had space)
	case <-time.After(5 * time.Second):
		// Channel buffer full, timeout after 5 seconds
		return fmt.Errorf("failed to queue event: channel buffer full")
	}
}

// sendToKafka actually sends the message to Kafka
func (p *Producer) sendToKafka(event *model.RaceEvent) error {
	eventJSON, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	topic := p.getTopicForEvent(event.EventType) // Determine topic based on event type

	// Create Kafka message
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.StringEncoder(event.RaceID), // Partition by race_id
		Value: sarama.ByteEncoder(eventJSON),
		Headers: []sarama.RecordHeader{
			{
				Key:   []byte("event_type"),
				Value: []byte(event.EventType),
			},
			{
				Key:   []byte("driver_id"),
				Value: []byte(event.DriverID),
			},
		},
	}

	// Send to Kafka (blocks until sent)
	partition, offset, err := p.producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("failed to send to kafka: %w", err)
	}

	log.Printf("Message sent to partition %d at offset %d", partition, offset)
	return nil
}

// getTopicForEvent determines which Kafka topic to use
func (p *Producer) getTopicForEvent(eventType model.EventType) string {
	switch eventType {
	case model.EventTypeLapComplete:
		return "raw_lap_times"
	case model.EventTypePitStop:
		return "raw_pit_stops"
	default:
		return "raw_race_events"
	}
}

// Close gracefully shuts down the producer
func (p *Producer) Close() error {
	log.Println("Shutting down Kafka producer...")

	p.cancel()       // Cancel context (signals workers to stop)
	close(p.eventCh) // Close channel (signals workers no more events coming)
	p.wg.Wait()      // Wait for all workers to finish (like Promise.all)

	// Close Kafka connection
	if err := p.producer.Close(); err != nil {
		return fmt.Errorf("failed to close producer: %w", err)
	}

	log.Println("Kafka producer shut down successfully")
	return nil
}
