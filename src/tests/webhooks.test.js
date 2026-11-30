jest.mock("../lib/rabbitmq", () => ({
    publishPaymentEvent: jest.fn()
}));

const request = require("supertest");
const app = require("../app");
const { publishPaymentEvent } = require("../lib/rabbitmq");
const { processQueuedEvent } = require("../services/eventService");
const {
    pool,
    ensureTestDatabase,
    resetEventsTable,
    closeTestPool
} = require("./helpers/testDb");

describe("Payment Webhook API Integration", () => {
    beforeAll(async () => {
        await ensureTestDatabase();
    });

    beforeEach(async () => {
        jest.clearAllMocks();
        publishPaymentEvent.mockResolvedValue(undefined);
        await resetEventsTable();
    });

    afterAll(async () => {
        await closeTestPool();
    });

    describe("POST /webhooks/payment", () => {
        test("accepts valid payment event with 202 and publishes to RabbitMQ without sync DB processing", async () => {
            const payload = {
                eventId: "evt_valid_001",
                type: "payment.succeeded",
                amount: 149.99
            };

            const response = await request(app)
                .post("/webhooks/payment")
                .send(payload);

            expect(response.status).toBe(202);
            expect(response.body).toEqual({
                message: "Event accepted for processing",
                eventId: "evt_valid_001"
            });

            expect(publishPaymentEvent).toHaveBeenCalledTimes(1);
            expect(publishPaymentEvent).toHaveBeenCalledWith(
                expect.objectContaining({
                    eventId: "evt_valid_001",
                    type: "payment.succeeded",
                    amount: 149.99,
                    simulateFailure: false,
                    receivedAt: expect.any(String)
                })
            );

            // Business processing must happen asynchronously in the worker, not in the HTTP path.
            const countResult = await pool.query("SELECT COUNT(*)::int AS count FROM processed_events");
            expect(countResult.rows[0].count).toBe(0);
        });

        test.each([
            ["missing eventId", { type: "payment.succeeded", amount: 50 }],
            ["missing type", { eventId: "evt_bad_001", amount: 50 }],
            ["missing amount", { eventId: "evt_bad_002", type: "payment.succeeded" }],
            ["empty amount", { eventId: "evt_bad_003", type: "payment.succeeded", amount: "" }],
            ["non-numeric amount", { eventId: "evt_bad_004", type: "payment.succeeded", amount: "abc" }],
            ["negative amount", { eventId: "evt_bad_005", type: "payment.succeeded", amount: -10 }]
        ])("rejects invalid payload (%s) with 400", async (_label, payload) => {
            const response = await request(app)
                .post("/webhooks/payment")
                .send(payload);

            expect(response.status).toBe(400);
            expect(response.body).toEqual({
                error: "Valid eventId, type, and non-negative amount are required"
            });
            expect(publishPaymentEvent).not.toHaveBeenCalled();
        });

        test("returns 503 when RabbitMQ publish fails", async () => {
            publishPaymentEvent.mockRejectedValueOnce(new Error("Broker connection closed"));

            const response = await request(app)
                .post("/webhooks/payment")
                .send({
                    eventId: "evt_broker_down_001",
                    type: "payment.succeeded",
                    amount: 25
                });

            expect(response.status).toBe(503);
            expect(response.body).toEqual({
                error: "Message broker unavailable"
            });
        });
    });

    describe("POST /webhooks/retry/:eventId", () => {
        test("returns 404 when event does not exist", async () => {
            const response = await request(app)
                .post("/webhooks/retry/evt_missing_001")
                .send({});

            expect(response.status).toBe(404);
            expect(response.body).toEqual({
                error: "Event not found"
            });
        });

        test("returns 409 when event is already processed", async () => {
            await processQueuedEvent({
                eventId: "evt_processed_001",
                type: "payment.succeeded",
                amount: 40
            });

            const response = await request(app)
                .post("/webhooks/retry/evt_processed_001")
                .send({});

            expect(response.status).toBe(409);
            expect(response.body).toEqual({
                error: "Only failed events can be retried",
                currentStatus: "processed"
            });
        });

        test("retries a failed event and succeeds when simulateFailure is false", async () => {
            await pool.query(
                `INSERT INTO processed_events (event_id, event_type, amount, status, error_message, retry_count)
                 VALUES ($1, $2, $3, 'failed', 'Simulated processing failure', 0)`,
                ["evt_retry_ok_001", "payment.succeeded", 99]
            );

            const retryResponse = await request(app)
                .post("/webhooks/retry/evt_retry_ok_001")
                .send({ simulateFailure: false });

            expect(retryResponse.status).toBe(200);
            expect(retryResponse.body).toEqual({
                message: "Event retried successfully",
                eventId: "evt_retry_ok_001",
                status: "processed"
            });

            const dbResult = await pool.query(
                `SELECT status, error_message, retry_count
                 FROM processed_events
                 WHERE event_id = $1`,
                ["evt_retry_ok_001"]
            );

            expect(dbResult.rows[0]).toEqual({
                status: "processed",
                error_message: null,
                retry_count: 1
            });
        });

        test("retries a failed event even when request body is omitted", async () => {
            await pool.query(
                `INSERT INTO processed_events (event_id, event_type, amount, status, error_message, retry_count)
                 VALUES ($1, $2, $3, 'failed', 'Simulated processing failure', 0)`,
                ["evt_retry_nobody_001", "payment.succeeded", 15]
            );

            const retryResponse = await request(app)
                .post("/webhooks/retry/evt_retry_nobody_001");

            expect(retryResponse.status).toBe(200);
            expect(retryResponse.body).toEqual({
                message: "Event retried successfully",
                eventId: "evt_retry_nobody_001",
                status: "processed"
            });
        });

        test("enforces the 3-attempt retry limit with HTTP 429", async () => {
            await pool.query(
                `INSERT INTO processed_events (event_id, event_type, amount, status, error_message, retry_count)
                 VALUES ($1, $2, $3, 'failed', 'Simulated processing failure', 0)`,
                ["evt_retry_limit_001", "payment.succeeded", 120]
            );

            for (let attempt = 1; attempt <= 3; attempt++) {
                const res = await request(app)
                    .post("/webhooks/retry/evt_retry_limit_001")
                    .send({ simulateFailure: true });

                expect(res.status).toBe(500);
                expect(res.body).toEqual({
                    error: "Retry processing failed",
                    eventId: "evt_retry_limit_001"
                });
            }

            const fourthAttempt = await request(app)
                .post("/webhooks/retry/evt_retry_limit_001")
                .send({ simulateFailure: false });

            expect(fourthAttempt.status).toBe(429);
            expect(fourthAttempt.body).toEqual({
                error: "Maximum retry attempts reached",
                eventId: "evt_retry_limit_001"
            });

            const dbResult = await pool.query(
                `SELECT status, retry_count
                 FROM processed_events
                 WHERE event_id = $1`,
                ["evt_retry_limit_001"]
            );

            expect(dbResult.rows[0]).toEqual({
                status: "failed",
                retry_count: 3
            });
        });
    });
});
