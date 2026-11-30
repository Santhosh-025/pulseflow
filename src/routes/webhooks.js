const express = require("express");
const { ingestPaymentEvent, retryFailedEvent } = require("../services/eventService");

const router = express.Router();

function isValidPaymentPayload(body) {
    const { eventId, type, amount } = body;

    return Boolean(
        eventId &&
        type &&
        amount !== undefined &&
        amount !== null &&
        amount !== "" &&
        Number.isFinite(Number(amount)) &&
        Number(amount) >= 0
    );
}

router.post("/payment", async (req, res) => {
    const body = req.body || {};

    if (!isValidPaymentPayload(body)) {
        return res.status(400).json({
            error: "Valid eventId, type, and non-negative amount are required"
        });
    }

    const { eventId, type, amount } = body;
    const simulateFailure = body.simulateFailure === true;

    const result = await ingestPaymentEvent({
        eventId,
        type,
        amount,
        simulateFailure
    });

    if (result.outcome === "duplicate") {
        return res.status(200).json({
            message: "Duplicate event ignored",
            eventId: result.eventId
        });
    }

    if (result.outcome === "processed") {
        return res.status(201).json({
            message: "Event processed successfully",
            eventId: result.eventId
        });
    }

    return res.status(500).json({
        error: "Internal server error"
    });
});

router.post("/retry/:eventId", async (req, res) => {
    const { eventId } = req.params;
    const simulateFailure = req.body?.simulateFailure === true;

    const result = await retryFailedEvent({ eventId, simulateFailure });

    switch (result.outcome) {
        case "not_found":
            return res.status(404).json({
                error: "Event not found"
            });
        case "invalid_status":
            return res.status(409).json({
                error: "Only failed events can be retried",
                currentStatus: result.currentStatus
            });
        case "max_retries_exceeded":
            return res.status(429).json({
                error: "Maximum retry attempts reached",
                eventId: result.eventId
            });
        case "retried":
            return res.status(200).json({
                message: "Event retried successfully",
                eventId: result.eventId,
                status: result.status
            });
        case "retry_failed":
            return res.status(500).json({
                error: "Retry processing failed",
                eventId: result.eventId
            });
        default:
            return res.status(500).json({
                error: "Internal server error"
            });
    }
});

module.exports = router;
