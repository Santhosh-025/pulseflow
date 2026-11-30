jest.mock("../lib/rabbitmq", () => ({
    QUEUES: { MAIN: "payment.events", RETRY: "payment.events.retry", DLQ: "payment.events.dlq" },
    connectRabbitMQ: jest.fn(),
    publishToRetryQueue: jest.fn(),
    publishToDlq: jest.fn(),
    closeRabbitMQ: jest.fn()
}));

const rabbitmq = require("../lib/rabbitmq");
const redisLib = require("../lib/redis");
const { handleMessage } = require("../worker");
const {
    pool,
    ensureTestDatabase,
    resetEventsTable,
    closeTestPool,
    startFailingRedisServer
} = require("./helpers/testDb");

function createMockChannel() {
    return {
        ack: jest.fn(),
        nack: jest.fn()
    };
}

function createMessage(payload) {
    const raw = typeof payload === "string" ? payload : JSON.stringify(payload);
    return {
        content: Buffer.from(raw, "utf8")
    };
}

describe("Background Worker Integration (PostgreSQL + Redis + Retry/DLQ)", () => {
    const testCacheKeys = [];

    beforeAll(async () => {
        await ensureTestDatabase();
    });

    beforeEach(async () => {
        jest.clearAllMocks();
        rabbitmq.publishToRetryQueue.mockResolvedValue(undefined);
        rabbitmq.publishToDlq.mockResolvedValue(undefined);
        await resetEventsTable();
    });

    afterEach(async () => {
        try {
            const redis = await redisLib.getReadyRedisClient();
            if (redis && testCacheKeys.length > 0) {
                await redis.del(...testCacheKeys);
            }
        } catch {
            // Ignore Redis cleanup failure if Redis is unavailable during fallback tests
        }
        testCacheKeys.length = 0;
    });

    afterAll(async () => {
        await redisLib.closeRedis();
        await closeTestPool();
    });

    test("processes a valid queued event, caches in Redis, and ACKs", async () => {
        const ch = createMockChannel();
        const eventId = "evt_worker_ok_001";
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        await handleMessage(
            ch,
            createMessage({
                eventId,
                type: "payment.succeeded",
                amount: 199.5
            })
        );

        expect(ch.ack).toHaveBeenCalledTimes(1);
        expect(ch.nack).not.toHaveBeenCalled();

        const dbResult = await pool.query(
            `SELECT event_id, status, error_message, retry_count
             FROM processed_events
             WHERE event_id = $1`,
            [eventId]
        );
        expect(dbResult.rows[0]).toEqual({
            event_id: eventId,
            status: "processed",
            error_message: null,
            retry_count: 0
        });

        const cached = await redisLib.isEventProcessedInCache(eventId);
        expect(cached).toBe(true);
    });

    test("skips duplicate event via Redis fast-path and still prevents DB duplicates if Redis misses", async () => {
        const ch = createMockChannel();
        const eventId = "evt_worker_dup_001";
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        await handleMessage(
            ch,
            createMessage({ eventId, type: "payment.succeeded", amount: 50 })
        );
        expect(ch.ack).toHaveBeenCalledTimes(1);

        // Second delivery hits Redis cache fast-path
        await handleMessage(
            ch,
            createMessage({ eventId, type: "payment.succeeded", amount: 50 })
        );
        expect(ch.ack).toHaveBeenCalledTimes(2);

        // Simulate Redis cache eviction/miss; PostgreSQL must still deduplicate
        const redis = await redisLib.getReadyRedisClient();
        if (redis) {
            await redis.del(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);
        }

        await handleMessage(
            ch,
            createMessage({ eventId, type: "payment.succeeded", amount: 50 })
        );
        expect(ch.ack).toHaveBeenCalledTimes(3);

        const countResult = await pool.query(
            "SELECT COUNT(*)::int AS count FROM processed_events WHERE event_id = $1",
            [eventId]
        );
        expect(countResult.rows[0].count).toBe(1);
    });

    test("falls back gracefully to PostgreSQL when Redis is unavailable", async () => {
        const ch = createMockChannel();
        const eventId = "evt_worker_redis_down_001";
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        await redisLib.closeRedis();
        const failingRedis = await startFailingRedisServer();
        const originalUrl = process.env.REDIS_URL;
        process.env.REDIS_URL = failingRedis.url;

        const warnSpy = jest.spyOn(console, "warn").mockImplementation(() => {});

        try {
            await handleMessage(
                ch,
                createMessage({ eventId, type: "payment.succeeded", amount: 75 })
            );

            expect(ch.ack).toHaveBeenCalledTimes(1);
            expect(ch.nack).not.toHaveBeenCalled();

            const dbResult = await pool.query(
                "SELECT status FROM processed_events WHERE event_id = $1",
                [eventId]
            );
            expect(dbResult.rows[0].status).toBe("processed");
        } finally {
            warnSpy.mockRestore();
            if (originalUrl === undefined) {
                delete process.env.REDIS_URL;
            } else {
                process.env.REDIS_URL = originalUrl;
            }
            await redisLib.closeRedis();
            await failingRedis.close();
        }
    });

    test("routes failed attempts < 3 to retry queue and attempt 3 to DLQ before ACKing", async () => {
        const ch = createMockChannel();
        const eventId = "evt_worker_fail_001";
        const payload = {
            eventId,
            type: "payment.succeeded",
            amount: 88,
            simulateFailure: true
        };

        // Attempt 1 -> retry queue
        await handleMessage(ch, createMessage(payload));
        expect(rabbitmq.publishToRetryQueue).toHaveBeenCalledTimes(1);
        expect(rabbitmq.publishToDlq).not.toHaveBeenCalled();
        expect(ch.ack).toHaveBeenCalledTimes(1);

        // Attempt 2 -> retry queue
        await handleMessage(ch, createMessage(payload));
        expect(rabbitmq.publishToRetryQueue).toHaveBeenCalledTimes(2);
        expect(rabbitmq.publishToDlq).not.toHaveBeenCalled();
        expect(ch.ack).toHaveBeenCalledTimes(2);

        // Attempt 3 -> DLQ
        await handleMessage(ch, createMessage(payload));
        expect(rabbitmq.publishToRetryQueue).toHaveBeenCalledTimes(2);
        expect(rabbitmq.publishToDlq).toHaveBeenCalledTimes(1);
        expect(ch.ack).toHaveBeenCalledTimes(3);

        const dbResult = await pool.query(
            `SELECT status, error_message, retry_count
             FROM processed_events
             WHERE event_id = $1`,
            [eventId]
        );
        expect(dbResult.rows[0]).toEqual({
            status: "failed",
            error_message: "Simulated processing failure",
            retry_count: 3
        });
    });

    test("does NOT ack message if routing to retry queue fails", async () => {
        const ch = createMockChannel();
        const eventId = "evt_worker_nack_001";
        rabbitmq.publishToRetryQueue.mockRejectedValueOnce(new Error("Broker publish failed"));

        const errSpy = jest.spyOn(console, "error").mockImplementation(() => {});

        try {
            await handleMessage(
                ch,
                createMessage({
                    eventId,
                    type: "payment.succeeded",
                    amount: 30,
                    simulateFailure: true
                })
            );

            expect(ch.ack).not.toHaveBeenCalled();
            expect(ch.nack).toHaveBeenCalledWith(expect.any(Object), false, true);
        } finally {
            errSpy.mockRestore();
        }
    });

    test("routes malformed JSON payloads to DLQ and ACKs", async () => {
        const ch = createMockChannel();
        const errSpy = jest.spyOn(console, "error").mockImplementation(() => {});

        try {
            await handleMessage(ch, createMessage("{not-valid-json"));

            expect(rabbitmq.publishToDlq).toHaveBeenCalledWith(
                expect.objectContaining({
                    rawContent: "{not-valid-json",
                    error: "Malformed JSON payload"
                })
            );
            expect(ch.ack).toHaveBeenCalledTimes(1);
            expect(ch.nack).not.toHaveBeenCalled();
        } finally {
            errSpy.mockRestore();
        }
    });
});
