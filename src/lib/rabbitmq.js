const amqp = require("amqplib");

const EXCHANGES = {
    MAIN: "payment.events.exchange",
    RETRY: "payment.events.retry.exchange",
    DLQ: "payment.events.dlq.exchange"
};

const QUEUES = {
    MAIN: "payment.events",
    RETRY: "payment.events.retry",
    DLQ: "payment.events.dlq"
};

const ROUTING_KEYS = {
    MAIN: "payment.event",
    RETRY: "payment.event.retry",
    DLQ: "payment.event.dlq"
};

const DEFAULT_RETRY_DELAY_MS = Number(process.env.RETRY_DELAY_MS) || 5000;

let connection = null;
let channel = null;
let connectPromise = null;

/**
 * Declares durable main, delayed-retry (TTL -> main), and DLQ exchanges/queues.
 */
async function assertTopology(ch, retryDelayMs = DEFAULT_RETRY_DELAY_MS) {
    await ch.assertExchange(EXCHANGES.MAIN, "direct", { durable: true });
    await ch.assertExchange(EXCHANGES.RETRY, "direct", { durable: true });
    await ch.assertExchange(EXCHANGES.DLQ, "direct", { durable: true });

    await ch.assertQueue(QUEUES.MAIN, { durable: true });
    await ch.bindQueue(QUEUES.MAIN, EXCHANGES.MAIN, ROUTING_KEYS.MAIN);

    await ch.assertQueue(QUEUES.RETRY, {
        durable: true,
        messageTtl: retryDelayMs,
        deadLetterExchange: EXCHANGES.MAIN,
        deadLetterRoutingKey: ROUTING_KEYS.MAIN
    });
    await ch.bindQueue(QUEUES.RETRY, EXCHANGES.RETRY, ROUTING_KEYS.RETRY);

    await ch.assertQueue(QUEUES.DLQ, { durable: true });
    await ch.bindQueue(QUEUES.DLQ, EXCHANGES.DLQ, ROUTING_KEYS.DLQ);
}

async function connectRabbitMQ() {
    if (connection && channel) {
        return { connection, channel };
    }

    if (connectPromise) {
        return connectPromise;
    }

    const url = process.env.RABBITMQ_URL || "amqp://guest:guest@localhost:5672";

    connectPromise = (async () => {
        const conn = await amqp.connect(url);

        conn.on("error", (err) => {
            console.error("RabbitMQ connection error:", err.message);
        });

        conn.on("close", () => {
            if (connection === conn) {
                connection = null;
                channel = null;
            }
        });

        const ch = await conn.createConfirmChannel();

        ch.on("error", (err) => {
            console.error("RabbitMQ channel error:", err.message);
        });

        ch.on("close", () => {
            if (channel === ch) {
                channel = null;
            }
        });

        await assertTopology(ch);

        connection = conn;
        channel = ch;

        return { connection, channel };
    })();

    try {
        return await connectPromise;
    } finally {
        connectPromise = null;
    }
}

function publishWithConfirm(exchange, routingKey, payload) {
    return connectRabbitMQ().then(({ channel: ch }) => {
        const buffer = Buffer.isBuffer(payload)
            ? payload
            : Buffer.from(JSON.stringify(payload));

        return new Promise((resolve, reject) => {
            ch.publish(
                exchange,
                routingKey,
                buffer,
                {
                    persistent: true,
                    contentType: "application/json"
                },
                (err) => {
                    if (err) return reject(err);
                    return resolve();
                }
            );
        });
    });
}

function publishPaymentEvent(payload) {
    return publishWithConfirm(EXCHANGES.MAIN, ROUTING_KEYS.MAIN, payload);
}

function publishToRetryQueue(payload) {
    return publishWithConfirm(EXCHANGES.RETRY, ROUTING_KEYS.RETRY, payload);
}

function publishToDlq(payload) {
    return publishWithConfirm(EXCHANGES.DLQ, ROUTING_KEYS.DLQ, payload);
}

async function closeRabbitMQ() {
    const ch = channel;
    const conn = connection;

    channel = null;
    connection = null;
    connectPromise = null;

    if (ch) {
        await ch.close().catch(() => {});
    }

    if (conn) {
        await conn.close().catch(() => {});
    }
}

module.exports = {
    EXCHANGES,
    QUEUES,
    ROUTING_KEYS,
    DEFAULT_RETRY_DELAY_MS,
    assertTopology,
    connectRabbitMQ,
    publishPaymentEvent,
    publishToRetryQueue,
    publishToDlq,
    closeRabbitMQ
};
