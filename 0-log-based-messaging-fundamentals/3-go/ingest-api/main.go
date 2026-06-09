// ingest-api: Gin HTTP producer — writes events to the Kafka platform-events topic.
// The partitionKey field is used as the Kafka message Key, so the same key always
// lands on the same partition (deterministic partition routing via hash).
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

// publishRequest is the JSON body for POST /events.
type publishRequest struct {
	Type         string         `json:"type" binding:"required"`
	PartitionKey string         `json:"partitionKey"`
	Payload      map[string]any `json:"payload" binding:"required"`
}

// Handler holds the Kafka writer shared across requests.
// (EN: Handler holds the Kafka writer shared across requests.)
type Handler struct {
	writer *kafka.Writer
	topic  string
}

// publish appends the incoming event to the Kafka log keyed by partitionKey.
// Kafka hashes the Key to pick a partition: same key -> same partition, preserving order.
func (h *Handler) publish(c *gin.Context) {
	var req publishRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		// Return 400 if the request body is invalid or missing required fields.
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	// Default key when partitionKey is empty — ensures all keyless events route to the same partition.
	key := req.PartitionKey
	if key == "" {
		key = "default"
	}
	// Build the event envelope — same shape as TS/Java/C# variants for cross-lang parity.
	envelope, _ := json.Marshal(map[string]any{
		"type":         req.Type,
		"payload":      req.Payload,
		"partitionKey": key,
		// ISO-8601 timestamp for auditability.
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	})
	// Kafka uses the message Key to pick a partition: same key -> same partition.
	err := h.writer.WriteMessages(c.Request.Context(), kafka.Message{
		Key:   []byte(key),
		Value: envelope,
	})
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	// Return same {status, topic, key} contract as TS/Java/C# variants (HTTP 201).
	c.JSON(http.StatusCreated, gin.H{"status": "queued", "topic": h.topic, "key": key})
}

func main() {
	// Read config from environment (set by Docker Compose).
	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "platform-events")
	port := getEnv("PORT", "3000")

	// kafka.Writer is safe for concurrent use; create once and share.
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    topic,
		Balancer: &kafka.Hash{}, // Hash balancer: same key -> same partition.
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Printf("writer close error: %v", err)
		}
	}()

	// Ensure the topic exists before accepting requests (retry up to 30s).
	waitForKafka(brokers, topic)

	h := &Handler{writer: writer, topic: topic}
	r := gin.Default()
	r.POST("/events", h.publish)
	log.Printf("ingest-api listening on :%s", port)
	if err := r.Run(":" + port); err != nil {
		log.Fatalf("server error: %v", err)
	}
}

// waitForKafka retries connecting to the broker until the topic is reachable.
// Prevents startup failures when the Kafka container is still initialising.
func waitForKafka(brokers, topic string) {
	for i := 0; i < 30; i++ {
		conn, err := kafka.DialLeader(context.Background(), "tcp", brokers, topic, 0)
		if err == nil {
			conn.Close()
			return
		}
		log.Printf("waiting for Kafka (%d/30): %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
}

// getEnv returns the environment variable value or fallback.
func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
