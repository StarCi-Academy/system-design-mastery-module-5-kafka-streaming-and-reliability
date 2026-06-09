// Package main — ingest-api: HTTP gateway that produces events to Kafka.
// (EN: HTTP producer service: accepts POST /events, emits to Kafka keyed by clientMessageId.)
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

// PublishEventRequest is the JSON body accepted by POST /events.
type PublishEventRequest struct {
	ClientMessageID string         `json:"clientMessageId" binding:"required"`
	Type            string         `json:"type" binding:"required"`
	SimulateFailure bool           `json:"simulateFailure"`
	Payload         map[string]any `json:"payload"`
}

// PublishResult is the response returned after the event is enqueued.
type PublishResult struct {
	Status string `json:"status"`
	Topic  string `json:"topic"`
	Key    string `json:"key"`
}

// Envelope is the message persisted to the Kafka log.
type Envelope struct {
	ClientMessageID string         `json:"clientMessageId"`
	Type            string         `json:"type"`
	Payload         map[string]any `json:"payload"`
	SimulateFailure bool           `json:"simulateFailure"`
	Timestamp       string         `json:"timestamp"`
}

// EventService holds the Kafka writer and topic name.
type EventService struct {
	writer *kafka.Writer
	topic  string
}

// Publish wraps the request in an envelope and writes it to Kafka keyed by clientMessageId.
func (s *EventService) Publish(ctx context.Context, req PublishEventRequest) (PublishResult, error) {
	envelope := Envelope{
		ClientMessageID: req.ClientMessageID,
		Type:            req.Type,
		Payload:         req.Payload,
		SimulateFailure: req.SimulateFailure,
		// Timestamp stamped at ingest time so replay preserves original order.
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	value, _ := json.Marshal(envelope)
	// Same key → same partition → same consumer instance handles all duplicates in order.
	err := s.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(req.ClientMessageID),
		Value: value,
	})
	if err != nil {
		return PublishResult{}, err
	}
	log.Printf("Produced to %s key=%s", s.topic, req.ClientMessageID)
	return PublishResult{Status: "queued", Topic: s.topic, Key: req.ClientMessageID}, nil
}

// getEnv reads an env var and falls back to defaultVal when not set.
func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func main() {
	// Read config from environment; defaults allow running via Docker Compose without a .env file.
	brokers := getEnv("KAFKA_BROKERS", "kafka:9092")
	topic := getEnv("KAFKA_TOPIC", "reliability-events")
	port := getEnv("PORT", "3000")

	// kafka.Writer in async mode so POST /events returns immediately (fire-and-forget HTTP).
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers),
		Topic:                  topic,
		Balancer:               &kafka.Hash{}, // Hash partitioner routes same key to same partition.
		AllowAutoTopicCreation: true,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Printf("Kafka writer close error: %v", err)
		}
	}()

	svc := &EventService{writer: writer, topic: topic}

	r := gin.Default()

	// POST /events — accept an event, enqueue to Kafka, return 201 immediately.
	r.POST("/events", func(c *gin.Context) {
		var req PublishEventRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			// Return 400 with validation details so the client knows which field is missing.
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		result, err := svc.Publish(c.Request.Context(), req)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": fmt.Sprintf("kafka error: %v", err)})
			return
		}
		// 201 Created: event accepted; processing is async in reliability-consumer.
		c.JSON(http.StatusCreated, result)
	})

	// Bind to 0.0.0.0 so Docker's published port is reachable from the host.
	addr := fmt.Sprintf("0.0.0.0:%s", port)
	log.Printf("ingest-api listening on %s", addr)
	if err := r.Run(addr); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
