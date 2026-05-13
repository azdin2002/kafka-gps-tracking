// src/tracking-consumer.js
// Consumer 1 : Reçoit toutes les positions GPS et les sauvegarde dans MongoDB
// Affiche un suivi en temps réel dans le terminal

const kafka = require("../config/kafka");
const { connectMongo, getDb, closeMongo } = require("../config/mongo");
const chalk = require("chalk");

const TOPIC = "location_topic";
const GROUP_ID = "tracking-group"; // Groupe indépendant du notification-consumer

async function demarrerTracking() {
  // Connexion MongoDB d'abord
  await connectMongo();

  const consumer = kafka.consumer({ groupId: GROUP_ID });

  try {
    await consumer.connect();
    console.log(chalk.green("✅ Tracking Consumer connecté à Kafka"));
    console.log(chalk.blue(`📡 Écoute du topic: ${TOPIC}`));
    console.log(chalk.blue(`👥 Groupe: ${GROUP_ID}`));
    console.log(chalk.gray("─".repeat(60)));

    // Souscription au topic depuis le début
    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          // Parsing du message JSON
          const data = JSON.parse(message.value.toString());

          // ── Sauvegarde dans MongoDB ─────────────────────────────────────
          const db = getDb();
          const collection = db.collection("positions");

          const document = {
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
          };

          const result = await collection.insertOne(document);

          // ── Affichage terminal ──────────────────────────────────────────
          const couleurStatut =
            data.statut === "arrive" ? chalk.green :
            data.statut === "approche" ? chalk.yellow :
            chalk.blue;

          console.log(
            chalk.gray(`[${new Date().toLocaleTimeString()}]`) +
            chalk.cyan(` [TRACKING] `) +
            chalk.white(`${data.nom} (${data.livreur_id})`) +
            ` | ` + chalk.magenta(`${data.latitude}, ${data.longitude}`) +
            ` | ` + couleurStatut(data.statut.toUpperCase()) +
            ` | ` + chalk.cyan(`${data.vitesse_kmh} km/h`) +
            ` | ` + chalk.gray(`💾 _id: ${result.insertedId.toString().slice(-6)}`)
          );

        } catch (err) {
          console.error(chalk.red("❌ Erreur traitement message:", err.message));
        }
      },
    });

  } catch (err) {
    console.error(chalk.red("❌ Erreur Tracking Consumer:", err.message));
    process.exit(1);
  }

  // Arrêt propre avec Ctrl+C
  process.on("SIGINT", async () => {
    console.log(chalk.yellow("\n⛔ Arrêt du tracking consumer..."));
    await consumer.disconnect();
    await closeMongo();
    process.exit(0);
  });
}

demarrerTracking();
