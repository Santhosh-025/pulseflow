require("dotenv").config({ quiet: true });

const app = require("./app");
const pool = require("./lib/db");
const { closeRabbitMQ } = require("./lib/rabbitmq");

const PORT = Number(process.env.PORT) || 3000;

if (require.main === module) {
    const server = app.listen(PORT, () => {
        console.log(`PulseFlow running on port ${PORT}`);
    });

    async function shutdown(signal) {
        console.log(`Received ${signal}, shutting down API server...`);

        server.close(async () => {
            await closeRabbitMQ().catch(() => {});
            await pool.end().catch(() => {});
            process.exit(0);
        });
    }

    process.on("SIGINT", () => shutdown("SIGINT"));
    process.on("SIGTERM", () => shutdown("SIGTERM"));
}
