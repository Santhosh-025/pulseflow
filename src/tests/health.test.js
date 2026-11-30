const request = require("supertest");
const app = require("../server");
const { closeTestPool } = require("./helpers/testDb");

describe("GET /health", () => {
    afterAll(async () => {
        await closeTestPool();
    });

    test("returns status ok", async () => {
        const response = await request(app).get("/health");

        expect(response.status).toBe(200);
        expect(response.body).toEqual({ status: "ok" });
    });
});