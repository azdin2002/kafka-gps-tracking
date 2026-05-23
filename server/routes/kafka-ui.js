// server/routes/kafka-ui.js
// Proxy optionnel vers Kafka UI (si iframe bloqué, utiliser le lien direct)
const express = require("express");
const { createProxyMiddleware } = require("http-proxy-middleware");

const router = express.Router();

const kafkaUiProxy = createProxyMiddleware({
  target: "http://localhost:8082",
  changeOrigin: true,
  pathRewrite: { "^/kafka-proxy": "" },
  onError: (err, req, res) => {
    console.error("❌ Proxy Kafka UI:", err.message);
    res.status(502).json({
      error: "Kafka UI indisponible",
      hint: "Lancez docker-compose up -d et ouvrez http://localhost:8082",
    });
  },
});

router.use("/", kafkaUiProxy);

module.exports = router;
