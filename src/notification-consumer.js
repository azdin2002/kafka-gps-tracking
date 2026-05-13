// src/notification-consumer.js
// Consumer 2 : Génère des alertes quand le livreur approche du client
// Sauvegarde les notifications importantes dans MongoDB

const kafka = require("../config/kafka");
const { connectMongo, getDb, closeMongo } = require("../config/mongo");
const chalk = require("chalk");

const TOPIC = "location_topic";
const GROUP_ID = "notification-group"; // IMPORTANT: groupe DIFFÉRENT du tracking

// Position du client (même que dans le producer)
const CLIENT = {
  latitude: 35.1850,
  longitude: -5.9480,
};

// ─── Calcul de distance (formule Haversine) ──────────────────────────────────
function calculerDistance(lat1, lon1, lat2, lon2) {
  const R = 6371000;
  const dLat = ((lat2 - lat1) * Math.PI) / 180;
  const dLon = ((lon2 - lon1) * Math.PI) / 180;
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos((lat1 * Math.PI) / 180) *
      Math.cos((lat2 * Math.PI) / 180) *
      Math.sin(dLon / 2) *
      Math.sin(dLon / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return Math.round(R * c);
}

async function demarrerNotifications() {
  // Connexion MongoDB d'abord
  await connectMongo();

  const consumer = kafka.consumer({ groupId: GROUP_ID });

  try {
    await consumer.connect();
    console.log(chalk.green("✅ Notification Consumer connecté à Kafka"));
    console.log(chalk.yellow(`🔔 Écoute des alertes sur: ${TOPIC}`));
    console.log(chalk.yellow(`👥 Groupe: ${GROUP_ID}`));
    console.log(chalk.gray("─".repeat(60)));
    console.log(chalk.gray("En attente d'événements importants...\n"));

    await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          const data = JSON.parse(message.value.toString());
          const db = getDb();
          const collection = db.collection("notifications");

          // Calculer la distance exacte en temps réel
          const distanceMetres = calculerDistance(
            data.latitude, data.longitude,
            CLIENT.latitude, CLIENT.longitude
          );

          // ── CAS 1 : Livreur en approche ────────────────────────────────
          if (data.statut === "approche") {
            const notifMessage = `${data.nom} approche de votre adresse ! Distance: ${distanceMetres}m`;

            // Affichage alerte dans le terminal
            console.log(
              chalk.yellow.bold(`\n🔔 NOTIFICATION`) +
              chalk.gray(` [${new Date().toLocaleTimeString()}]`)
            );
            console.log(chalk.yellow(`   👤 Livreur : ${data.nom} (${data.livreur_id})`));
            console.log(chalk.yellow(`   📍 Position: ${data.latitude}, ${data.longitude}`));
            console.log(chalk.yellow.bold(`   📏 Distance: ${distanceMetres} mètres`));
            console.log(chalk.yellow(`   ⚡ Vitesse : ${data.vitesse_kmh} km/h`));

            // Sauvegarde dans MongoDB
            await collection.insertOne({
              type: "approche",
              livreur_id: data.livreur_id,
              nom: data.nom,
              message: notifMessage,
              distance_metres: distanceMetres,
              latitude: data.latitude,
              longitude: data.longitude,
              timestamp: new Date(data.timestamp),
              saved_at: new Date(),
            });

            console.log(chalk.gray(`   💾 Notification sauvegardée dans MongoDB\n`));
          }

          // ── CAS 2 : Livreur arrivé ──────────────────────────────────────
          else if (data.statut === "arrive") {
            console.log(
              chalk.green.bold(`\n✅ LIVRAISON EFFECTUÉE`) +
              chalk.gray(` [${new Date().toLocaleTimeString()}]`)
            );
            console.log(chalk.green(`   👤 Livreur : ${data.nom} (${data.livreur_id})`));
            console.log(chalk.green(`   🎉 Le colis a été livré avec succès !`));

            // Sauvegarde dans MongoDB
            await collection.insertOne({
              type: "arrive",
              livreur_id: data.livreur_id,
              nom: data.nom,
              message: `${data.nom} a livré le colis avec succès`,
              distance_metres: 0,
              timestamp: new Date(data.timestamp),
              saved_at: new Date(),
            });

            console.log(chalk.gray(`   💾 Livraison sauvegardée dans MongoDB\n`));
          }

          // ── CAS 3 : En route → on ignore silencieusement ───────────────
          // (pas de log pour ne pas polluer le terminal)

        } catch (err) {
          console.error(chalk.red("❌ Erreur traitement notification:", err.message));
        }
      },
    });

  } catch (err) {
    console.error(chalk.red("❌ Erreur Notification Consumer:", err.message));
    process.exit(1);
  }

  // Arrêt propre avec Ctrl+C
  process.on("SIGINT", async () => {
    console.log(chalk.yellow("\n⛔ Arrêt du notification consumer..."));
    await consumer.disconnect();
    await closeMongo();
    process.exit(0);
  });
}

demarrerNotifications();
