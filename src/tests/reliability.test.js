const request = require("supertest");
const app = require("../app");
const { QUEUES, connectRabbitMQ, closeRabbitMQ } = require("../lib/rabbitmq");
const redisLib = require("../lib/redis");
const { startConsumer } = require("../worker");
const {
    pool,
    ensureTestDatabase,
    resetEventsTable,
    closeTestPool,
    startFailingRedisServer
} = require("./helpers/testDb");

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(predicate, timeoutMs = 15000, intervalMs = 100) {
    const deadline = Date.now() + timeoutMs;

    while (Date.now() < deadline) {
        const result = await predicate();
        if (result) return result;
        await delay(intervalMs);
    }

    throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

async function purgeAllQueues(ch) {
    await ch.purgeQueue(QUEUES.MAIN);
    await ch.purgeQueue(QUEUES.RETRY);
    await ch.purgeQueue(QUEUES.DLQ);
}

describe("Reliability & Concurrency End-to-End", () => {
    let consumer;
    const testCacheKeys = [];

    beforeAll(async () => {
        await ensureTestDatabase();
        const { channel } = await connectRabbitMQ();
        await purgeAllQueues(channel);
        consumer = await startConsumer({ prefetch: 5 });
    });

    beforeEach(async () => {
        await resetEventsTable();
        if (consumer) {
            await purgeAllQueues(consumer.channel);
        }
    });

    afterEach(async () => {
        if (consumer) {
            await consumer.waitForIdle();
            await purgeAllQueues(consumer.channel);
        }

        try {
            const redis = await redisLib.getReadyRedisClient();
            if (redis && testCacheKeys.length > 0) {
                await redis.del(...testCacheKeys);
            }
        } catch {
            // Ignore cleanup errors if Redis was intentionally disabled in a test
        }

        testCacheKeys.length = 0;
    });

    afterAll(async () => {
        if (consumer) {
            await consumer.stop();
            await purgeAllQueues(consumer.channel).catch(() => {});
        }
        await closeRabbitMQ();
        await redisLib.closeRedis();
        await closeTestPool();
    });

    test("processes valid webhook end-to-end into PostgreSQL and Redis cache", async () => {
        const eventId = `rel_e2e_${Date.now()}`;
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        const res = await request(app)
            .post("/webhooks/payment")
            .send({
                eventId,
                type: "payment.succeeded",
                amount: 250.75
            });

        expect(res.status).toBe(202);
        expect(res.body).toEqual({
            message: "Event accepted for processing",
            eventId
        });

        const row = await waitFor(async () => {
            const dbRes = await pool.query(
                `SELECT event_id, event_type, amount, status, error_message, retry_count
                 FROM processed_events
                 WHERE event_id = $1`,
                [eventId]
            );
            return dbRes.rows[0]?.status === "processed" ? dbRes.rows[0] : null;
        });

        await consumer.waitForIdle();

        expect(row).toEqual({
            event_id: eventId,
            event_type: "payment.succeeded",
            amount: "250.75",
            status: "processed",
            error_message: null,
            retry_count: 0
        });

        const cached = await redisLib.isEventProcessedInCache(eventId);
        expect(cached).toBe(true);
    });

    test("deduplicates 5 simultaneous duplicate POST /webhooks/payment requests to 1 DB row", async () => {
        const eventId = `rel_concurrent_${Date.now()}`;
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        const payload = {
            eventId,
            type: "payment.succeeded",
            amount: 49.99
        };

        const responses = await Promise.all(
            Array.from({ length: 5 }, () =>
                request(app).post("/webhooks/payment").send(payload)
            )
        );

        for (const res of responses) {
            expect(res.status).toBe(202);
            expect(res.body.eventId).toBe(eventId);
        }

        await waitFor(async () => {
            const q = await consumer.channel.checkQueue(QUEUES.MAIN);
            const dbRes = await pool.query(
                "SELECT status FROM processed_events WHERE event_id = $1",
                [eventId]
            );
            return q.messageCount === 0 && dbRes.rows[0]?.status === "processed";
        });

        await consumer.waitForIdle();

        const countRes = await pool.query(
            "SELECT COUNT(*)::int AS count FROM processed_events WHERE event_id = $1",
            [eventId]
        );
        expect(countRes.rows[0].count).toBe(1);
    });

    test("falls back gracefully to PostgreSQL and deduplicates when Redis is unavailable", async () => {
        const eventId = `rel_redis_down_${Date.now()}`;
        testCacheKeys.push(`${redisLib.PROCESSED_KEY_PREFIX}${eventId}`);

        await redisLib.closeRedis();
        const failingRedis = await startFailingRedisServer();
        const originalUrl = process.env.REDIS_URL;
        process.env.REDIS_URL = failingRedis.url;

        const warnSpy = jest.spyOn(console, "warn").mockImplementation(() => {});

        try {
            const payload = {
                eventId,
                type: "payment.succeeded",
                amount: 75
            };

            const [first, second] = await Promise.all([
                request(app).post("/webhooks/payment").send(payload),
                request(app).post("/webhooks/payment").send(payload)
            ]);

            expect(first.status).toBe(202);
            expect(second.status).toBe(202);

            await waitFor(async () => {
                const q = await consumer.channel.checkQueue(QUEUES.MAIN);
                const dbRes = await pool.query(
                    "SELECT status FROM processed_events WHERE event_id = $1",
                    [eventId]
                );
                return q.messageCount === 0 && dbRes.rows[0]?.status === "processed";
            });

            await consumer.waitForIdle();

            const countRes = await pool.query(
                "SELECT COUNT(*)::int AS count FROM processed_events WHERE event_id = $1",
                [eventId]
            );
            expect(countRes.rows[0].count).toBe(1);
            expect(warnSpy).toHaveBeenCalled();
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

    test("retries failed event 3 times via 5s TTL loop and routes to payment.events.dlq", async () => {
        const eventId = `rel_dlq_${Date.now()}`;

        const res = await request(app)
            .post("/webhooks/payment")
            .send({
                eventId,
                type: "payment.failed",
                amount: 99,
                simulateFailure: true
            });

        expect(res.status).toBe(202);

        const dlqPayload = await waitFor(async () => {
            const msg = await consumer.channel.get(QUEUES.DLQ, { noAck: true });
            if (!msg) return null;
            return JSON.parse(msg.content.toString("utf8"));
        }, 18000, 250);

        await consumer.waitForIdle();

        expect(dlqPayload).toEqual(
            expect.objectContaining({
                eventId,
                type: "payment.failed",
                amount: 99,
                simulateFailure: true,
                attempt: 3,
                lastError: "Simulated processing failure"
            })
        );

        const dbRes = await pool.query(
            `SELECT event_id, status, retry_count, error_message
             FROM processed_events
             WHERE event_id = $1`,
            [eventId]
        );

        expect(dbRes.rows[0]).toEqual({
            event_id: eventId,
            status: "failed",
            retry_count: 3,
            error_message: "Simulated processing failure"
        });
    }, 20000);
});
