const pool = require("../lib/db");

const MAX_RETRIES = 3;

/**
 * Simulates downstream payment processing and marks the event as processed
 * inside the active database transaction.
 */
async function processEvent(client, eventId, simulateFailure = false) {
    if (simulateFailure) {
        throw new Error("Simulated processing failure");
    }

    await client.query(
        `UPDATE processed_events
         SET status = 'processed',
             error_message = NULL
         WHERE event_id = $1`,
        [eventId]
    );
}

/**
 * Records a failed event outside a rolled-back transaction without masking the
 * original failure response.
 */
async function persistFailedEvent(eventId, type, amount, errorMessage) {
    try {
        await pool.query(
            `INSERT INTO processed_events
                (event_id, event_type, amount, status, error_message)
             VALUES ($1, $2, $3, 'failed', $4)
             ON CONFLICT (event_id) DO NOTHING`,
            [eventId, type, amount, errorMessage]
        );
    } catch (dbError) {
        console.error("Could not save failed event:", dbError.message);
    }
}

/**
 * Persists and processes a payment webhook idempotently using PostgreSQL's
 * UNIQUE(event_id) constraint and transactional boundaries.
 */
async function ingestPaymentEvent({ eventId, type, amount, simulateFailure = false }) {
    let client;

    try {
        client = await pool.connect();
        await client.query("BEGIN");

        const result = await client.query(
            `INSERT INTO processed_events
                (event_id, event_type, amount)
             VALUES ($1, $2, $3)
             ON CONFLICT (event_id) DO NOTHING
             RETURNING event_id`,
            [eventId, type, amount]
        );

        if (result.rowCount === 0) {
            await client.query("ROLLBACK");
            return { outcome: "duplicate", eventId };
        }

        await processEvent(client, eventId, simulateFailure);
        await client.query("COMMIT");

        return { outcome: "processed", eventId };
    } catch (error) {
        if (client) {
            await client.query("ROLLBACK").catch(() => {});
        }

        console.error("Webhook processing failed:", error.message);
        await persistFailedEvent(eventId, type, amount, error.message);

        return { outcome: "failed", eventId };
    } finally {
        if (client) client.release();
    }
}

/**
 * Retries a previously failed event under a row-level lock (`FOR UPDATE`) and
 * enforces the maximum retry attempt limit.
 */
async function retryFailedEvent({ eventId, simulateFailure = false }) {
    let client;

    try {
        client = await pool.connect();
        await client.query("BEGIN");

        const result = await client.query(
            `SELECT event_id, status, retry_count
             FROM processed_events
             WHERE event_id = $1
             FOR UPDATE`,
            [eventId]
        );

        if (result.rowCount === 0) {
            await client.query("ROLLBACK");
            return { outcome: "not_found" };
        }

        const event = result.rows[0];

        if (event.status !== "failed") {
            await client.query("ROLLBACK");
            return { outcome: "invalid_status", currentStatus: event.status };
        }

        if (event.retry_count >= MAX_RETRIES) {
            await client.query("ROLLBACK");
            return { outcome: "max_retries_exceeded", eventId };
        }

        try {
            await processEvent(client, eventId, simulateFailure);

            await client.query(
                `UPDATE processed_events
                 SET retry_count = retry_count + 1
                 WHERE event_id = $1`,
                [eventId]
            );

            await client.query("COMMIT");

            return { outcome: "retried", eventId, status: "processed" };
        } catch (processingError) {
            // Record the failed retry and its count in the same transaction.
            await client.query(
                `UPDATE processed_events
                 SET status = 'failed',
                     error_message = $2,
                     retry_count = retry_count + 1
                 WHERE event_id = $1`,
                [eventId, processingError.message]
            );

            await client.query("COMMIT");
            console.error("Retry failed:", processingError.message);

            return { outcome: "retry_failed", eventId };
        }
    } catch (error) {
        if (client) {
            await client.query("ROLLBACK").catch(() => {});
        }

        console.error("Retry endpoint failed:", error.message);
        return { outcome: "error" };
    } finally {
        if (client) client.release();
    }
}

/**
 * Processes a queued webhook event idempotently using PostgreSQL transactions
 * and row-level locking (`FOR UPDATE`).
 */
async function processQueuedEvent({ eventId, type, amount, simulateFailure = false }) {
    let client;

    try {
        client = await pool.connect();
        await client.query("BEGIN");

        await client.query(
            `INSERT INTO processed_events
                (event_id, event_type, amount, status)
             VALUES ($1, $2, $3, 'received')
             ON CONFLICT (event_id) DO NOTHING`,
            [eventId, type, amount]
        );

        const result = await client.query(
            `SELECT event_id, status, retry_count
             FROM processed_events
             WHERE event_id = $1
             FOR UPDATE`,
            [eventId]
        );

        const event = result.rows[0];

        if (event.status === "processed") {
            await client.query("COMMIT");
            return { outcome: "duplicate", eventId };
        }

        if (event.status === "failed" && event.retry_count >= MAX_RETRIES) {
            await client.query("COMMIT");
            return {
                outcome: "dlq_exhausted",
                eventId,
                retryCount: event.retry_count
            };
        }

        try {
            await processEvent(client, eventId, simulateFailure);
            await client.query("COMMIT");

            return { outcome: "processed", eventId };
        } catch (processingError) {
            const updated = await client.query(
                `UPDATE processed_events
                 SET status = 'failed',
                     error_message = $2,
                     retry_count = retry_count + 1
                 WHERE event_id = $1
                 RETURNING retry_count`,
                [eventId, processingError.message]
            );

            await client.query("COMMIT");

            return {
                outcome: "failed",
                eventId,
                retryCount: updated.rows[0].retry_count,
                errorMessage: processingError.message
            };
        }
    } catch (error) {
        if (client) {
            await client.query("ROLLBACK").catch(() => {});
        }
        throw error;
    } finally {
        if (client) client.release();
    }
}

module.exports = {
    MAX_RETRIES,
    processEvent,
    ingestPaymentEvent,
    processQueuedEvent,
    retryFailedEvent
};
