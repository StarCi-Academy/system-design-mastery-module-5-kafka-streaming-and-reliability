// Ordering Kafka demo — Go (Gin + segmentio/kafka-go)
// Producer: POST /events → emit with key=partitionKey (same key→same partition→FIFO).
// Consumer: two goroutine-based readers share the same GroupID, one with 3000ms delay.

package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	kafka "github.com/segmentio/kafka-go"
)

// Envelope is the JSON payload written to the Kafka topic value.
// All fields are camelCase to match the TypeScript / Java / C# contracts.
type Envelope struct {
	Type         string                 `json:"type"`         // Business event type.
	Payload      map[string]interface{} `json:"payload"`      // Caller-provided data.
	PartitionKey string                 `json:"partitionKey"` // Routing key (mirrors Kafka message key).
	Timestamp    string                 `json:"timestamp"`    // ISO-8601 produce time.
}

// PublishEventRequest is the bound JSON body for POST /events.
// PartitionKey is a pointer so we can distinguish missing vs empty string.
type PublishEventRequest struct {
	PartitionKey *string                `json:"partitionKey"`
	Type         string                 `json:"type" binding:"required"`
	Payload      map[string]interface{} `json:"payload" binding:"required"`
}

// getenv returns the environment variable value or a default when the var is unset/empty.
func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	// --- Configuration — resolved from environment first (set by Docker Compose). ---
	brokers := strings.Split(getenv("KAFKA_BROKERS", "kafka:9092"), ",")
	topic := getenv("KAFKA_TOPIC", "ordering-events")
	groupId := getenv("KAFKA_GROUP_ID", "broker-lesson1-group")
	clientId := getenv("KAFKA_CLIENT_ID", "consumer-fast")
	port := getenv("PORT", "3000")
	delayStr := getenv("CONSUMER_DELAY_MS", "0")
	consumerDelayMs, _ := strconv.Atoi(delayStr)

	// --- Kafka writer (producer) — Hash balancer routes same key to same partition. ---
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafka.Hash{}, // hash(key) % numPartitions → stable partition per key.
	}
	defer writer.Close()

	// --- Kafka reader (consumer) — same GroupID means Kafka splits partitions with fast. ---
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupId, // same group → partitions are split across consumers
		Topic:    topic,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	// Run consumer in a goroutine so the HTTP server can start concurrently.
	go func() {
		processed := 0
		defer reader.Close()
		for {
			m, err := reader.ReadMessage(context.Background())
			if err != nil {
				// Fatal read error — log and stop the goroutine.
				log.Printf("consumer read error: %v", err)
				break
			}
			// Slow consumer sleeps CONSUMER_DELAY_MS before processing the next message.
			if consumerDelayMs > 0 {
				time.Sleep(time.Duration(consumerDelayMs) * time.Millisecond)
			}
			processed++
			// Deserialize the envelope to extract partitionKey and type for logging.
			var env Envelope
			if err := json.Unmarshal(m.Value, &env); err == nil {
				pKey := env.PartitionKey
				if pKey == "" {
					pKey = "?"
				}
				log.Printf("[%s] #%d partitionKey=%s type=%s", clientId, processed, pKey, env.Type)
			}
		}
	}()

	// --- HTTP server ---
	r := gin.Default()

	r.POST("/events", func(c *gin.Context) {
		var req PublishEventRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			// Gin binding failure (type/required constraint not satisfied).
			c.JSON(http.StatusBadRequest, gin.H{
				"statusCode": http.StatusBadRequest,
				"message":    []string{err.Error()},
				"error":      "Bad Request",
			})
			return
		}

		// Explicitly reject nil or empty partitionKey.
		if req.PartitionKey == nil || *req.PartitionKey == "" {
			c.JSON(http.StatusBadRequest, gin.H{
				"statusCode": http.StatusBadRequest,
				"message":    []string{"partitionKey must be a string"},
				"error":      "Bad Request",
			})
			return
		}

		partitionKey := *req.PartitionKey

		// Build the envelope — same structure as TS / Java / C#.
		envelope := Envelope{
			Type:         req.Type,
			Payload:      req.Payload,
			PartitionKey: partitionKey,
			Timestamp:    time.Now().UTC().Format(time.RFC3339Nano),
		}
		valBytes, _ := json.Marshal(envelope)

		// Key = partitionKey: kafka-go Hash balancer picks a stable partition.
		err := writer.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(partitionKey),
			Value: valBytes,
		})
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		log.Printf("Produced to %s key=%s", topic, partitionKey)
		// HTTP 201 Created — event accepted and pushed into the Kafka log.
		c.JSON(http.StatusCreated, gin.H{
			"status": "queued",
			"topic":  topic,
			"key":    partitionKey,
		})
	})

	log.Printf("ordering-producer (Go) listening on :%s", port)
	if err := r.Run(":" + port); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
