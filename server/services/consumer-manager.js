// server/services/consumer-manager.js
const kafka = require("../../config/kafka");
const { getDb } = require("../../config/mongo");

const TOPIC = "location_topic";
const MAX_RETRIES = 5;

let trackingConsumer = null;
let notificationConsumer = null;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function retryOperation(fn, label) {
  let delay = 1000;
  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      return await fn();
    } catch (err) {
      console.error(
        `Erreur ${label} — tentative ${attempt}/${MAX_RETRIES}:`,
        err.message
      );
      if (attempt === MAX_RETRIES) throw err;
      await sleep(delay);
      delay *= 2;
    }
  }
}

async function runTrackingConsumer() {
  trackingConsumer = kafka.createConsumer("tracking-group-web");
  await trackingConsumer.connect();
  await trackingConsumer.subscribe({ topic: TOPIC, fromBeginning: false });

  await trackingConsumer.run({
    eachMessage: async ({ message, partition }) => {
      try {
        const data = JSON.parse(message.value.toString());
        const db = await getDb();
        const result = await db.collection("positions").insertOne({
          livreur_id: data.livreur_id,
          nom: data.nom,
          latitude: data.latitude,
          longitude: data.longitude,
          timestamp: new Date(data.timestamp),
          vitesse_kmh: data.vitesse_kmh,
          statut: data.statut,
          distance_client_m: data.distance_client_m,
          saved_at: new Date(),
          kafka_partition: partition,
          kafka_offset: message.offset,
        });

        if (global.io) {
          global.io.emit("new_position", {
            ...data,
            _id: result.insertedId,
          });
        }
      } catch (err) {
        console.error("Erreur tracking message:", err.message);
      }
    },
  });
}

async function runNotificationConsumer() {
  notificationConsumer = kafka.createConsumer("notification-group-web");
  await notificationConsumer.connect();
  await notificationConsumer.subscribe({ topic: TOPIC, fromBeginning: false });

  await notificationConsumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());

        if (data.statut !== "approche" && data.statut !== "arrive") return;

        const db = await getDb();
        const notification = {
          type: data.statut,
          livreur_id: data.livreur_id,
          nom: data.nom,
          message:
            data.statut === "arrive"
              ? `${data.nom} a livré le colis !`
              : `${data.nom} approche ! Distance: ${data.distance_client_m}m`,
          distance_metres: data.distance_client_m,
          latitude: data.latitude,
          longitude: data.longitude,
          timestamp: new Date(data.timestamp),
          saved_at: new Date(),
        };

        await db.collection("notifications").insertOne(notification);

        if (global.io) {
          global.io.emit("new_notification", notification);
        }
      } catch (err) {
        console.error("Erreur notification message:", err.message);
      }
    },
  });
}

async function startConsumers() {
  try {
    await retryOperation(async () => {
      await runTrackingConsumer();
      await runNotificationConsumer();
    }, "Démarrage consumers Kafka");
    console.log("Consumers démarrés et en écoute (groupes *-web)");
  } catch (err) {
    console.error(
      "Impossible de démarrer les consumers:",
      err.message,
      "\n   Vérifiez Kafka: docker-compose up -d && npm run admin"
    );
  }
}

async function stopConsumers() {
  if (trackingConsumer) {
    await trackingConsumer.disconnect();
    trackingConsumer = null;
  }
  if (notificationConsumer) {
    await notificationConsumer.disconnect();
    notificationConsumer = null;
  }
}

module.exports = { startConsumers, stopConsumers };
