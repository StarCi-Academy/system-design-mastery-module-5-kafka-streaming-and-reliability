/**
 * Idempotent consumer — dedup Redis + persist Postgres + simulate failure.
 * (EN: Idempotent consumer — Redis dedup + Postgres persist + simulated failure.)
 */
import {
    ConflictException,
    Inject,
    Injectable,
    Logger,
    OnModuleDestroy,
    OnModuleInit,
} from "@nestjs/common"
import {
    ConfigService,
} from "@nestjs/config"
import {
    ClientKafka,
} from "@nestjs/microservices"
import {
    InjectRepository,
} from "@nestjs/typeorm"
import {
    Repository,
} from "typeorm"
import Redis from "ioredis"
import {
    ProcessedEventEntity,
} from "../entities"
import type {
    KafkaConfig,
    RedisConfig,
} from "../config"
import type {
    ProcessEventPayload,
} from "./dto"

@Injectable()
/**
 * Class `ReliabilityService` — thành phần lab (controller/service/module).
 * (EN: Class `ReliabilityService` — lesson lab component.)
 */
export class ReliabilityService implements OnModuleInit, OnModuleDestroy {
    private readonly logger = new Logger(ReliabilityService.name)
    private redis!: Redis

    constructor(
        @InjectRepository(ProcessedEventEntity) private readonly repo: Repository<ProcessedEventEntity>,
        @Inject("KAFKA_DLQ_PRODUCER") private readonly dlq: ClientKafka,
        private readonly config: ConfigService,
    ) {}
/**
 * Logic — Khởi tạo client/hook khi module sẵn sàng (Redis/Kafka/DB pool).
 * Code — Hook `OnModuleInit`: đọc `ConfigService` và tạo connection/client.
 * (EN Logic: Initialize clients when the module becomes ready.)
 * (EN Code: `OnModuleInit` hook: read `ConfigService` and open connections.)
 */
    onModuleInit(): void {
        const redis = this.config.getOrThrow<RedisConfig>("redis")
        this.redis = new Redis({
            host: redis.host,
            port: redis.port,
        })
    }
/**
 * Logic — Đóng connection sạch khi container/process tắt.
 * Code — Hook `OnModuleDestroy`: `quit()` / `disconnect()` trên client.
 * (EN Logic: Gracefully close connections on shutdown.)
 * (EN Code: `OnModuleDestroy` hook: `quit()` / `disconnect()` on clients.)
 */
    async onModuleDestroy(): Promise<void> {
        await this.redis?.quit()
    }

    /**
     * Logic — idempotent consumer: SETNX dedup theo clientMessageId; sequence INCR; simulateFailure → throw (retry/DLQ).
     * Code — redis.set NX → ConflictException nếu trùng; repo.save processed_events; log topic.
     * (EN Logic: Idempotent path via SETNX on clientMessageId; INCR sequence; simulateFailure triggers retry/DLQ.)
     * (EN Code: redis.set NX → ConflictException on duplicate; repo.save; log topic.)
     */
    async processEvent(data: ProcessEventPayload): Promise<ProcessedEventEntity> {
        const kafka = this.config.getOrThrow<KafkaConfig>("kafka")
        const { clientMessageId, type, simulateFailure } = data

        const dedupKey = `dedup:event:${clientMessageId}`
        const lock = await this.redis.set(dedupKey, "1", "EX", 3600, "NX")
        if (lock !== "OK") {
            throw new ConflictException(`Duplicate clientMessageId: ${clientMessageId}`)
        }

        if (simulateFailure) {
            throw new Error("Simulated processing failure for DLQ demo")
        }

        const seq = await this.redis.incr("reliability:sequence")
        const row = this.repo.create({ clientMessageId, eventType: type, sequence: seq })
        const saved = await this.repo.save(row)
        this.logger.log(`Processed ${clientMessageId} seq=${seq} topic=${kafka.topic}`)
        return saved
    }

    /**
     * Logic — park a poison message into the DLQ topic so the main partition is freed.
     * Code — connect ClientKafka → emit(dlqTopic, {key, value}) keyed by clientMessageId.
     * (EN Logic: Route a real-failure message to the DLQ topic to unblock the partition.)
     * (EN Code: connect → emit to dlqTopic keyed by clientMessageId.)
     */
    async publishToDlq(data: ProcessEventPayload): Promise<void> {
        const kafka = this.config.getOrThrow<KafkaConfig>("kafka")

        // build the same envelope shape the producer used, so manual replay is straightforward
        const envelope = {
            clientMessageId: data.clientMessageId,
            type: data.type,
            payload: data.payload ?? {},
            simulateFailure: data.simulateFailure ?? false,
            timestamp: new Date().toISOString(),
        }

        // emit to the DLQ topic keyed by clientMessageId (same-key → same partition)
        await this.dlq.connect()
        this.dlq.emit(kafka.dlqTopic, { key: data.clientMessageId, value: envelope })
    }
}
