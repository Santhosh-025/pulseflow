const fs = require("node:fs");
const net = require("node:net");
const path = require("node:path");
const { Pool } = require("pg");
const pool = require("../../lib/db");

const SCHEMA_PATH = path.resolve(__dirname, "../../db/schema.sql");

function assertSafeTestDatabase(databaseName) {
    if (!databaseName || databaseName === "pulseflow_") {
        throw new Error(`Unsafe test database target: "${databaseName}"`);
    }

    if (!/^[a-zA-Z0-9_]+$/.test(databaseName)) {
        throw new Error(`Invalid test database identifier: "${databaseName}"`);
    }
}

async function ensureTestDatabase() {
    const testDbName = pool.options.database;
    assertSafeTestDatabase(testDbName);

    const adminPool = new Pool({
        host: pool.options.host,
        port: pool.options.port,
        database: process.env.TEST_ADMIN_DB || "postgres",
        user: pool.options.user,
        password: pool.options.password
    });

    try {
        const existing = await adminPool.query(
            "SELECT 1 FROM pg_database WHERE datname = $1",
            [testDbName]
        );

        if (existing.rowCount === 0) {
            await adminPool.query(`CREATE DATABASE "${testDbName}"`);
        }
    } finally {
        await adminPool.end();
    }

    const schemaSql = fs.readFileSync(SCHEMA_PATH, "utf8");
    await pool.query(schemaSql);

    const dbCheck = await pool.query("SELECT current_database() AS name");
    if (dbCheck.rows[0].name !== testDbName) {
        throw new Error(`Expected test DB "${testDbName}", got "${dbCheck.rows[0].name}"`);
    }
}

async function resetEventsTable() {
    assertSafeTestDatabase(pool.options.database);
    await pool.query("TRUNCATE TABLE processed_events RESTART IDENTITY");
}

async function closeTestPool() {
    await pool.end();
}

async function startFailingRedisServer() {
    const server = net.createServer((socket) => {
        socket.destroy();
    });

    await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address();

    return {
        url: `redis://127.0.0.1:${port}`,
        close: () =>
            new Promise((resolve) => {
                server.closeAllConnections?.();
                server.close(resolve);
            })
    };
}

module.exports = {
    pool,
    ensureTestDatabase,
    resetEventsTable,
    closeTestPool,
    startFailingRedisServer
};
