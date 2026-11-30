require("dotenv").config({ quiet: true });

const { Pool } = require("pg");

const isTest = process.env.NODE_ENV === "test";
const database = isTest
    ? (process.env.TEST_DB_NAME || "pulseflow_test")
    : process.env.DB_NAME;

if (isTest && database === "pulseflow_") {
    throw new Error("Refusing to run tests against the pulseflow_ development database");
}

const pool = new Pool({
    host: process.env.DB_HOST,
    port: Number(process.env.DB_PORT),
    database,
    user: process.env.DB_USER,
    password: process.env.DB_PASSWORD
});

module.exports = pool;
