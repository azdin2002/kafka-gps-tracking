// server/index.js
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const cors = require("cors");
const path = require("path");
const apiRoutes = require("./routes/api");
const kafkaUiRoutes = require("./routes/kafka-ui");
const { startConsumers } = require("./services/consumer-manager");
const { getDb } = require("../config/mongo");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: ["http://localhost:5000", "http://localhost:8082"],
    methods: ["GET", "POST"],
  },
});

global.io = io;

app.use(
  cors({
    origin: ["http://localhost:5000", "http://localhost:8082"],
  })
);
app.use(express.json());
app.use(express.static(path.join(__dirname, "../public")));
app.use("/api", apiRoutes);
app.use("/kafka-proxy", kafkaUiRoutes);

io.on("connection", (socket) => {
  console.log("🔌 Client connecté:", socket.id);
  socket.on("disconnect", () => {
    console.log("🔌 Client déconnecté:", socket.id);
  });
});

const PORT = process.env.PORT || 5000;

async function bootstrap() {
  try {
    await getDb();
  } catch (err) {
    console.error("❌ MongoDB indisponible au démarrage:", err.message);
    console.error("   Lancez: docker-compose up -d");
  }

  server.listen(PORT, async () => {
    console.log(`🚀 Serveur démarré sur http://localhost:${PORT}`);
    console.log(`📊 Kafka UI disponible sur http://localhost:8082`);
    await startConsumers();
  });
}

process.on("SIGINT", async () => {
  console.log("\n⛔ Arrêt du serveur...");
  const { stopConsumers } = require("./services/consumer-manager");
  const { stopProducer } = require("./services/producer-manager");
  const { closeDb } = require("../config/mongo");
  await stopProducer();
  await stopConsumers();
  await closeDb();
  process.exit(0);
});

bootstrap().catch((err) => {
  console.error("❌ Erreur démarrage serveur:", err.message);
  process.exit(1);
});
