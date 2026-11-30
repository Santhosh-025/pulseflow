const request = require("supertest");
const app = require("../server");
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
        await resetEventsTable();
    });

    afterAll(async () => {
        await closeTestPool();
    });

    describe("POST /webhooks/payment", () => {
        test("creates and processes a valid payment event", async () => {
            const payload = {
                eventId: "evt_valid_001",
                type: "payment.succeeded",
                amount: 149.99
            };

            const response = await request(app)
                .post("/webhooks/payment")
                .send(payload);

            expect(response.status).toBe(201);
            expect(response.body).toEqual({
                message: "Event processed successfully",
                eventId: "evt_valid_001"
            });

            const dbResult = await pool.query(
                `SELECT event_id, event_type, amount, status, error_message, retry_count
                 FROM processed_events
                 WHERE event_id = $1`,
                ["evt_valid_001"]
            );

            expect(dbResult.rowCount).toBe(1);
            expect(dbResult.rows[0]).toEqual({
                event_id: "evt_valid_001",
                event_type: "payment.succeeded",
                amount: "149.99",
                status: "processed",
                error_message: null,
                retry_count: 0
            });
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

            const countResult = await pool.query("SELECT COUNT(*)::int AS count FROM processed_events");
            expect(countResult.rows[0].count).toBe(0);
        });

        test("ignores duplicate eventId and stores only 1 row", async () => {
            const payload = {
                eventId: "evt_dup_001",
                type: "payment.succeeded",
                amount: 25
            };

            const first = await request(app)
                .post("/webhooks/payment")
                .send(payload);
            expect(first.status).toBe(201);

            const second = await request(app)
                .post("/webhooks/payment")
                .send(payload);

            expect(second.status).toBe(200);
            expect(second.body).toEqual({
                message: "Duplicate event ignored",
                eventId: "evt_dup_001"
            });

            const countResult = await pool.query(
                "SELECT COUNT(*)::int AS count FROM processed_events WHERE event_id = $1",
                ["evt_dup_001"]
            );
            expect(countResult.rows[0].count).toBe(1);
        });

        test("persists failed status and error_message when simulateFailure is true", async () => {
            const payload = {
                eventId: "evt_fail_001",
                type: "payment.failed",
                amount: 75.5,
                simulateFailure: true
            };

            const response = await request(app)
                .post("/webhooks/payment")
                .send(payload);

            expect(response.status).toBe(500);
            expect(response.body).toEqual({
                error: "Internal server error"
            });

            const dbResult = await pool.query(
                `SELECT event_id, status, error_message, retry_count
                 FROM processed_events
                 WHERE event_id = $1`,
                ["evt_fail_001"]
            );

            expect(dbResult.rowCount).toBe(1);
            expect(dbResult.rows[0]).toEqual({
                event_id: "evt_fail_001",
                status: "failed",
                error_message: "Simulated processing failure",
                retry_count: 0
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
            await request(app)
                .post("/webhooks/payment")
                .send({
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
            await request(app)
                .post("/webhooks/payment")
                .send({
                    eventId: "evt_retry_ok_001",
                    type: "payment.succeeded",
                    amount: 99,
                    simulateFailure: true
                });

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
            await request(app)
                .post("/webhooks/payment")
                .send({
                    eventId: "evt_retry_nobody_001",
                    type: "payment.succeeded",
                    amount: 15,
                    simulateFailure: true
                });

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
            await request(app)
                .post("/webhooks/payment")
                .send({
                    eventId: "evt_retry_limit_001",
                    type: "payment.succeeded",
                    amount: 120,
                    simulateFailure: true
                });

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
