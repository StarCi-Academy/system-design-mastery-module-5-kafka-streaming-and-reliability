// consumer-a: Kafka consumer in group broker-lesson0-group.
// Kafka assigns a disjoint subset of the 3 topic partitions to this consumer
// (the other partitions go to consumer-b) — load sharing with no duplicate delivery.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/segmentio/kafka-go"
)

// Consumer holds the reader config and identity info for log lines.
// (EN: Consumer holds the reader config and identity info for log lines.)
type Consumer struct {
	brokers  string
	topic    string
	groupID  string // same GroupID as consumer-b -> Kafka splits partitions across both
	clientID string // distinct per container so Flow 2 logs distinguish a vs b
	delayMs  int64  // optional sleep to simulate a slow consumer (Flow 5 lag demo)
}

// Run starts the read loop; returns only on context cancellation or error.
// Reading a message via ReadMessage commits the offset — log record is NOT deleted.
func (c *Consumer) Run(ctx context.Context) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{c.brokers},
		Topic:   c.topic,
		// GroupID is the crux: same GroupID as consumer-b => Kafka splits 3 partitions across both.
		// Different GroupIDs => both get every message (broadcast).
		GroupID: c.groupID,
		// Start from earliest so replay (Flow 3) and first-run tests work correctly.
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()
	var processed int64
	for {
		// ReadMessage blocks until a message is available, then commits the offset on success.
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			return err
		}
		var envelope map[string]any
		_ = json.Unmarshal(m.Value, &envelope)
		atomic.AddInt64(&processed, 1)
		n := atomic.LoadInt64(&processed)
		// Log partition number so Flow 2 proves each consumer only sees its assigned partitions.
		log.Printf("[%s] #%d partition=%d key=%s type=%v",
			c.clientID, n, m.Partition, string(m.Key), envelope["type"])

		// Simulate slow consumer when CONSUMER_DELAY_MS > 0 (Flow 5 lag demo).
		if c.delayMs > 0 {
			time.Sleep(time.Duration(c.delayMs) * time.Millisecond)
		}
	}
}

func main() {
	brokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "platform-events")
	groupID := getEnv("KAFKA_GROUP_ID", "broker-lesson0-group")
	clientID := getEnv("KAFKA_CLIENT_ID", "consumer-a")
	delayMs, _ := strconv.ParseInt(getEnv("CONSUMER_DELAY_MS", "0"), 10, 64)

	c := &Consumer{
		brokers:  brokers,
		topic:    topic,
		groupID:  groupID,
		clientID: clientID,
		delayMs:  delayMs,
	}

	log.Printf("[%s] starting — group=%s topic=%s brokers=%s", clientID, groupID, topic, brokers)
	// Run blocks until context is cancelled (container stops).
	if err := c.Run(context.Background()); err != nil {
		log.Fatalf("[%s] consumer error: %v", clientID, err)
	}
}

// getEnv returns the environment variable value or fallback.
func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
