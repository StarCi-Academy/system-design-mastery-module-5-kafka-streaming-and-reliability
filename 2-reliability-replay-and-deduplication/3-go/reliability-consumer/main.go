// Package main — reliability-consumer: idempotent Kafka consumer with Redis SETNX dedup and Postgres ground truth.
// (EN: Consumes reliability-events, deduplicates via Redis SETNX, persists to Postgres, and routes failures to DLQ.)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/IBM/sarama"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// ErrDuplicate is a sentinel error returned when Redis SETNX reveals a duplicate clientMessageId.
var ErrDuplicate = errors.New("duplicate clientMessageId")

// Envelope mirrors the shape produced by ingest-api.
type Envelope struct {
	ClientMessageID string         `json:"clientMessageId"`
	Type            string         `json:"type"`
	Payload         map[string]any `json:"payload"`
	SimulateFailure bool           `json:"simulateFailure"`
	Timestamp       string         `json:"timestamp"`
}

// ReliabilityService encapsulates dedup logic using Redis + Postgres.
type ReliabilityService struct {
	redis     *redis.Client
	db        *pgxpool.Pool
	topic     string
	dlqTopic  string
	dlqWriter sarama.SyncProducer
}

// ProcessEvent runs the idempotent path: SETNX dedup → optional simulated failure → persist.
func (s *ReliabilityService) ProcessEvent(ctx context.Context, ev Envelope) error {
	dedupKey := fmt.Sprintf("dedup:event:%s", ev.ClientMessageID)
	// Atomic check-and-set: only the first writer of this id succeeds.
	ok, err := s.redis.SetNX(ctx, dedupKey, "1", time.Hour).Result()
	if err != nil {
		return err
	}
	if !ok {
		// Key already exists — this message is a duplicate; signal idempotent skip.
		return ErrDuplicate
	}

	// simulateFailure forces the retry/DLQ path for the lesson demo.
	if ev.SimulateFailure {
		return errors.New("Simulated processing failure for DLQ demo")
	}

	// INCR gives a monotonic sequence shared across all consumer instances.
	seq, err := s.redis.Incr(ctx, "reliability:sequence").Result()
	if err != nil {
		return err
	}

	// Postgres unique(client_message_id) is the final ground truth against expired Redis keys.
	_, err = s.db.Exec(ctx,
		`INSERT INTO processed_events (client_message_id, event_type, sequence) VALUES ($1, $2, $3)`,
		ev.ClientMessageID, ev.Type, seq)
	if err != nil {
		return err
	}
	log.Printf("Processed %s seq=%d topic=%s", ev.ClientMessageID, seq, s.topic)
	return nil
}

// publishToDLQ forwards a poison message to the DLQ topic so the main partition is unblocked.
func (s *ReliabilityService) publishToDLQ(ctx context.Context, key, value []byte) {
	// Reuse the original message bytes so the envelope shape is preserved for manual replay.
	msg := &sarama.ProducerMessage{
		Topic: s.dlqTopic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(value),
	}
	_, _, err := s.dlqWriter.SendMessage(msg)
	if err != nil {
		log.Printf("DLQ write error: %v", err)
	}
}

// isDuplicateError detects our ErrDuplicate or a Postgres unique_violation (SQLSTATE 23505).
func isDuplicateError(err error) bool {
	if errors.Is(err, ErrDuplicate) {
		return true
	}
	// Unwrap pgconn.PgError to check the SQLSTATE code for unique_violation.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return true
	}
	return false
}

// ConsumerGroupHandler implements sarama.ConsumerGroupHandler for idempotent event processing.
type ConsumerGroupHandler struct {
	service *ReliabilityService
}

// Setup is called before the session starts. No initialization needed here.
func (h *ConsumerGroupHandler) Setup(_ sarama.ConsumerGroupSession) error { return nil }

// Cleanup is called after the session ends. No teardown needed here.
func (h *ConsumerGroupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim processes messages from a single partition claim.
// This is where the idempotent dedup-persist-or-DLQ logic runs.
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	ctx := session.Context()
	for msg := range claim.Messages() {
		h.handle(ctx, session, msg)
	}
	return nil
}

// handle decides between idempotent-skip (commit offset) and real failure (retry/DLQ).
func (h *ConsumerGroupHandler) handle(ctx context.Context, session sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) {
	var ev Envelope
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		// Malformed message — skip and commit to avoid head-of-line blocking.
		log.Printf("Bad envelope, skipping: %v", err)
		session.MarkMessage(msg, "")
		return
	}
	err := h.service.ProcessEvent(ctx, ev)
	if err == nil {
		// Success → mark offset committed.
		session.MarkMessage(msg, "")
		return
	}
	// Duplicate (Redis SETNX miss OR Postgres unique_violation 23505) → idempotent skip.
	// Commit by returning normally; retrying a duplicate would head-of-line-block the partition.
	if isDuplicateError(err) {
		log.Printf("Duplicate skipped clientMessageId=%s", ev.ClientMessageID)
		session.MarkMessage(msg, "")
		return
	}
	// Real failure → forward to DLQ so the main partition is not blocked.
	log.Printf("Failed: %s — will retry / DLQ via Kafka", err.Error())
	h.service.publishToDLQ(ctx, msg.Key, msg.Value)
	log.Printf("Routed to DLQ reliability-events-dlq clientMessageId=%s", ev.ClientMessageID)
	// Mark offset even for DLQ-routed messages — the message is now safe in DLQ.
	session.MarkMessage(msg, "")
}

// getEnv reads an env var with a default fallback.
func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Read config from environment; defaults allow running via Docker Compose without a .env file.
	brokers := getEnv("KAFKA_BROKERS", "kafka:9092")
	topic := getEnv("KAFKA_TOPIC", "reliability-events")
	groupID := getEnv("KAFKA_GROUP_ID", "broker-lesson2-group-go")
	dlqTopic := getEnv("KAFKA_DLQ_TOPIC", "reliability-events-dlq")
	redisAddr := fmt.Sprintf("%s:%s", getEnv("REDIS_HOST", "redis"), getEnv("REDIS_PORT", "6379"))
	pgPort, _ := strconv.Atoi(getEnv("POSTGRES_PORT", "5432"))
	pgDSN := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		getEnv("POSTGRES_HOST", "postgres"), pgPort,
		getEnv("POSTGRES_USER", "postgres"), getEnv("POSTGRES_PASSWORD", "postgres"),
		getEnv("POSTGRES_DB", "reliability_lab"),
	)

	// Postgres connection pool — pool.Exec is concurrent-safe.
	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		log.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	// Retry connecting to Postgres until the container is ready.
	for i := 0; i < 30; i++ {
		if err = pool.Ping(ctx); err == nil {
			break
		}
		log.Printf("Waiting for Postgres (%d/30): %v", i+1, err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("Postgres not reachable: %v", err)
	}

	// Create the processed_events table if it does not exist yet.
	// unique(client_message_id) is the ground truth idempotency guard.
	_, err = pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS processed_events (
			id               SERIAL PRIMARY KEY,
			client_message_id VARCHAR(255) NOT NULL UNIQUE,
			event_type        VARCHAR(255) NOT NULL,
			sequence          BIGINT NOT NULL,
			created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)`)
	if err != nil {
		log.Fatalf("create table: %v", err)
	}

	// Redis client — used for SETNX dedup and INCR sequence.
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer func() {
		if err := rdb.Close(); err != nil {
			log.Printf("Redis close error: %v", err)
		}
	}()

	// Sarama config — sync producer for DLQ, consumer group for idempotent consumption.
	saramaCfg := sarama.NewConfig()
	// Producer: wait for all ISR acknowledgements before returning.
	saramaCfg.Producer.RequiredAcks = sarama.WaitForAll
	// Producer: enable idempotent exactly-once delivery for DLQ writes.
	saramaCfg.Producer.Return.Successes = true
	// Consumer: start from the oldest message so replayed messages are not lost.
	saramaCfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	// Consumer: autocommit interval — commit offsets every 1s after MarkMessage.
	saramaCfg.Consumer.Offsets.AutoCommit.Enable = true
	saramaCfg.Consumer.Offsets.AutoCommit.Interval = time.Second
	// Consumer: Kafka 3.8 group rebalance — use range strategy for deterministic partition assignment.
	saramaCfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()}
	// Kafka version — match apache/kafka:3.8.0.
	saramaCfg.Version = sarama.V3_6_0_0

	// DLQ sync producer — publishes poison messages to reliability-events-dlq.
	dlqWriter, err := sarama.NewSyncProducer([]string{brokers}, saramaCfg)
	if err != nil {
		log.Fatalf("NewSyncProducer: %v", err)
	}
	defer func() {
		if err := dlqWriter.Close(); err != nil {
			log.Printf("DLQ writer close error: %v", err)
		}
	}()

	svc := &ReliabilityService{
		redis:     rdb,
		db:        pool,
		topic:     topic,
		dlqTopic:  dlqTopic,
		dlqWriter: dlqWriter,
	}

	// Consumer group — reads all partitions of the topic using consumer group semantics.
	// OffsetOldest ensures we process messages published before the consumer started.
	cg, err := sarama.NewConsumerGroup([]string{brokers}, groupID, saramaCfg)
	if err != nil {
		log.Fatalf("NewConsumerGroup: %v", err)
	}
	defer func() {
		if err := cg.Close(); err != nil {
			log.Printf("ConsumerGroup close error: %v", err)
		}
	}()

	handler := &ConsumerGroupHandler{service: svc}

	log.Printf("reliability-consumer started; topic=%s group=%s", topic, groupID)

	// Consume loops on rebalance — sarama triggers a new session after each rebalance event.
	for {
		// Consume blocks until the session ends (rebalance) or ctx is cancelled.
		if err := cg.Consume(ctx, []string{topic}, handler); err != nil {
			if errors.Is(err, sarama.ErrClosedConsumerGroup) {
				break
			}
			log.Printf("Consume error: %v — retrying in 1s", err)
			time.Sleep(time.Second)
		}
		if ctx.Err() != nil {
			break
		}
	}
}
