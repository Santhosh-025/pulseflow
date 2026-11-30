require("dotenv").config({ quiet: true });

const pool = require("./lib/db");
const {
    QUEUES,
    connectRabbitMQ,
    publishToRetryQueue,
    publishToDlq,
    closeRabbitMQ
} = require("./lib/rabbitmq");
const {
    isEventProcessedInCache,
    markEventProcessedInCache,
    closeRedis
} = require("./lib/redis");
const { MAX_RETRIES, processQueuedEvent } = require("./services/eventService");

async function routeToDlqAndAck(ch, msg, payload) {
    try {
        await publishToDlq(payload);
        ch.ack(msg);
    } catch (dlqError) {
        console.error("Failed to route message to DLQ:", dlqError.message);
        ch.nack(msg, false, true);
    }
}

async function handleMessage(ch, msg) {
    if (!msg) return;

    let payload;
    try {
        payload = JSON.parse(msg.content.toString("utf8"));
    } catch (parseError) {
        console.error("Malformed webhook message, routing to DLQ:", parseError.message);
        await routeToDlqAndAck(ch, msg, {
            rawContent: msg.content.toString("utf8"),
            error: "Malformed JSON payload",
            failedAt: new Date().toISOString()
        });
        return;
    }

    const { eventId, type, amount, simulateFailure = false } = payload;

    if (!eventId || !type || amount === undefined || amount === null) {
        console.error("Invalid queued payload missing required fields, routing to DLQ");
        await routeToDlqAndAck(ch, msg, {
            ...payload,
            error: "Invalid queued payload",
            failedAt: new Date().toISOString()
        });
        return;
    }

    try {
        // Fast-path deduplication in Redis; degrades cleanly to PostgreSQL on error.
        const cached = await isEventProcessedInCache(eventId);
        if (cached) {
            console.log(`Event ${eventId} skipped via Redis cache`);
            ch.ack(msg);
            return;
        }

        const result = await processQueuedEvent({
            eventId,
            type,
            amount,
            simulateFailure: simulateFailure === true
        });

        if (result.outcome === "processed" || result.outcome === "duplicate") {
            await markEventProcessedInCache(eventId);
            console.log(`Event ${eventId} ${result.outcome}`);
            ch.ack(msg);
            return;
        }

        if (result.outcome === "failed" && result.retryCount < MAX_RETRIES) {
            await publishToRetryQueue({
                ...payload,
                attempt: result.retryCount,
                lastError: result.errorMessage
            });
            console.warn(
                `Event ${eventId} failed (attempt ${result.retryCount}/${MAX_RETRIES}); scheduled for retry`
            );
            ch.ack(msg);
            return;
        }

        await publishToDlq({
            ...payload,
            attempt: result.retryCount,
            lastError: result.errorMessage || "Maximum retry attempts exceeded",
            failedAt: new Date().toISOString()
        });
        console.error(
            `Event ${eventId} exceeded retry limit (${result.retryCount}/${MAX_RETRIES}); routed to DLQ`
        );
        ch.ack(msg);
    } catch (error) {
        console.error(`Worker error processing event ${eventId}:`, error.message);
        ch.nack(msg, false, true);
    }
}

async function startConsumer({ prefetch = 1 } = {}) {
    const { channel } = await connectRabbitMQ();
    await channel.prefetch(prefetch);

    const inFlight = new Set();

    console.log(`PulseFlow worker listening on queue "${QUEUES.MAIN}"...`);

    const { consumerTag } = await channel.consume(
        QUEUES.MAIN,
        (msg) => {
            const task = Promise.resolve(handleMessage(channel, msg)).finally(() => {
                inFlight.delete(task);
            });
            inFlight.add(task);
        },
        { noAck: false }
    );

    async function waitForIdle() {
        while (inFlight.size > 0) {
            await Promise.allSettled([...inFlight]);
        }
    }

    async function stop() {
        await channel.cancel(consumerTag).catch(() => {});
        await waitForIdle();
    }

    return {
        channel,
        consumerTag,
        waitForIdle,
        stop
    };
}

async function startWorker() {
    const consumer = await startConsumer({ prefetch: 1 });

    let shuttingDown = false;

    async function shutdown(signal) {
        if (shuttingDown) return;
        shuttingDown = true;

        console.log(`Worker received ${signal}, shutting down gracefully...`);
        await consumer.stop();
        await closeRabbitMQ().catch(() => {});
        await closeRedis().catch(() => {});
        await pool.end().catch(() => {});
        process.exit(0);
    }

    process.on("SIGINT", () => shutdown("SIGINT"));
    process.on("SIGTERM", () => shutdown("SIGTERM"));
}

if (require.main === module) {
    startWorker().catch(async (error) => {
        console.error("Worker failed to start:", error.message);
        await closeRabbitMQ().catch(() => {});
        await closeRedis().catch(() => {});
        await pool.end().catch(() => {});
        process.exit(1);
    });
}

module.exports = {
    handleMessage,
    startConsumer,
    startWorker
};
