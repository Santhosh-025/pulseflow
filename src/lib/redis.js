const Redis = require("ioredis");

const PROCESSED_KEY_PREFIX = "processed_event:";
const DEFAULT_TTL_SECONDS = 86400;

let client = null;
let lastConnectFailureAt = 0;

function getCooldownMs() {
    return process.env.NODE_ENV === "test" ? 250 : 5000;
}

function createRedisClient() {
    const url = process.env.REDIS_URL || "redis://localhost:6379";
    const isTest = process.env.NODE_ENV === "test";

    const instance = new Redis(url, {
        lazyConnect: true,
        connectTimeout: isTest ? 500 : 2000,
        commandTimeout: 1500,
        maxRetriesPerRequest: 1,
        enableOfflineQueue: false,
        retryStrategy: isTest
            ? () => null
            : (times) => (times > 3 ? null : Math.min(times * 200, 1000))
    });

    instance.on("error", (err) => {
        console.warn("Redis client error:", err.message);
    });

    return instance;
}

async function getReadyRedisClient() {
    if (lastConnectFailureAt > 0 && Date.now() - lastConnectFailureAt < getCooldownMs()) {
        return null;
    }

    if (!client || client.status === "end") {
        client = createRedisClient();
    }

    if (client.status === "wait") {
        try {
            await client.connect();
            lastConnectFailureAt = 0;
        } catch (error) {
            lastConnectFailureAt = Date.now();
            throw error;
        }
    }

    if (client.status !== "ready") {
        return null;
    }

    return client;
}

/**
 * Fast-path idempotency check in Redis. Degrades gracefully to `false` on any
 * Redis outage so callers fall back to PostgreSQL as the source of truth.
 */
async function isEventProcessedInCache(eventId) {
    try {
        const redis = await getReadyRedisClient();
        if (!redis) return false;

        const value = await redis.get(`${PROCESSED_KEY_PREFIX}${eventId}`);
        return value === "1";
    } catch (error) {
        console.warn("Redis read failed, falling back to PostgreSQL:", error.message);
        return false;
    }
}

/**
 * Best-effort cache write after durable PostgreSQL commit.
 */
async function markEventProcessedInCache(eventId, ttlSeconds = DEFAULT_TTL_SECONDS) {
    try {
        const redis = await getReadyRedisClient();
        if (!redis) return false;

        await redis.set(`${PROCESSED_KEY_PREFIX}${eventId}`, "1", "EX", ttlSeconds);
        return true;
    } catch (error) {
        console.warn("Redis write failed (non-fatal):", error.message);
        return false;
    }
}

async function closeRedis() {
    lastConnectFailureAt = 0;

    if (!client) return;

    const current = client;
    client = null;

    if (current.status === "ready" || current.status === "connect" || current.status === "connecting") {
        await current.quit().catch(() => {
            current.disconnect();
        });
        return;
    }

    current.disconnect();
}

module.exports = {
    PROCESSED_KEY_PREFIX,
    DEFAULT_TTL_SECONDS,
    getReadyRedisClient,
    isEventProcessedInCache,
    markEventProcessedInCache,
    closeRedis
};
