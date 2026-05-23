// server/routes/api.js
const express = require("express");
const router = express.Router();
const { getDb } = require("../../config/mongo");
const {
  startProducer,
  stopProducer,
  getStatus,
} = require("../services/producer-manager");

router.get("/stats", async (req, res) => {
  try {
    const db = await getDb();
    const [positions, notifications, livraisons] = await Promise.all([
      db.collection("positions").countDocuments(),
      db.collection("notifications").countDocuments(),
      db.collection("notifications").countDocuments({ type: "arrive" }),
    ]);
    res.json({ positions, notifications, livraisons });
  } catch (err) {
    console.error("❌ GET /api/stats:", err.message);
    res.status(500).json({ error: err.message });
  }
});

router.get("/positions", async (req, res) => {
  try {
    const db = await getDb();
    const limit = parseInt(req.query.limit, 10) || 50;
    const positions = await db
      .collection("positions")
      .find()
      .sort({ saved_at: -1 })
      .limit(limit)
      .toArray();
    res.json(positions);
  } catch (err) {
    console.error("❌ GET /api/positions:", err.message);
    res.status(500).json({ error: err.message });
  }
});

router.get("/notifications", async (req, res) => {
  try {
    const db = await getDb();
    const limit = parseInt(req.query.limit, 10) || 20;
    const notifications = await db
      .collection("notifications")
      .find()
      .sort({ saved_at: -1 })
      .limit(limit)
      .toArray();
    res.json(notifications);
  } catch (err) {
    console.error("❌ GET /api/notifications:", err.message);
    res.status(500).json({ error: err.message });
  }
});

router.post("/producer/start", async (req, res) => {
  try {
    const result = await startProducer(req.body);
    res.json(result);
  } catch (err) {
    console.error("❌ POST /api/producer/start:", err.message);
    res.status(500).json({ success: false, message: err.message });
  }
});

router.post("/producer/stop", async (req, res) => {
  try {
    const result = await stopProducer();
    res.json(result);
  } catch (err) {
    console.error("❌ POST /api/producer/stop:", err.message);
    res.status(500).json({ success: false, message: err.message });
  }
});

router.get("/producer/status", (req, res) => {
  res.json(getStatus());
});

router.delete("/data", async (req, res) => {
  try {
    const db = await getDb();
    await Promise.all([
      db.collection("positions").deleteMany({}),
      db.collection("notifications").deleteMany({}),
    ]);
    if (global.io) {
      global.io.emit("data_reset");
    }
    res.json({ success: true, message: "Données supprimées" });
  } catch (err) {
    console.error("❌ DELETE /api/data:", err.message);
    res.status(500).json({ success: false, message: err.message });
  }
});

module.exports = router;
