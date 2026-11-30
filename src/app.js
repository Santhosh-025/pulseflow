const express = require("express");
const webhookRoutes = require("./routes/webhooks");

const app = express();

app.use(express.json());

app.get("/health", (req, res) => {
    res.json({ status: "ok" });
});

app.use("/webhooks", webhookRoutes);

module.exports = app;
