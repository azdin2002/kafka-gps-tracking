// src/producer.js
// Simule un livreur GPS qui envoie sa position en temps réel
// Trajet : Larache centre → adresse du client

const kafka = require("../config/kafka");
const chalk = require("chalk");

// ─── Configuration du livreur (surcharge via variables d'environnement) ─────
const LIVREUR = {
  id: process.env.LIVREUR_ID || "LIV-042",
  nom: process.env.LIVREUR_NOM || "Youssef",
};

const INTERVALLE_MS = parseInt(process.env.INTERVALLE_MS, 10) || 2000;

// Position de départ : Larache, Maroc (centre-ville)
const DEPART = {
  latitude: 35.1796,
  longitude: -5.9537,
};

// Position du client (destination finale)
const CLIENT = {
  latitude: 35.1850,
  longitude: -5.9480,
};

const TOPIC = "location_topic";

// ─── Calcul de distance (formule Haversine) ──────────────────────────────────
function calculerDistance(lat1, lon1, lat2, lon2) {
  const R = 6371000; // Rayon de la Terre en mètres
  const dLat = ((lat2 - lat1) * Math.PI) / 180;
  const dLon = ((lon2 - lon1) * Math.PI) / 180;
  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos((lat1 * Math.PI) / 180) *
      Math.cos((lat2 * Math.PI) / 180) *
      Math.sin(dLon / 2) *
      Math.sin(dLon / 2);
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c; // Distance en mètres
}

// ─── Déterminer le statut selon la distance ──────────────────────────────────
function getStatut(distanceMetres) {
  if (distanceMetres < 10) return "arrive";
  if (distanceMetres < 100) return "approche";
  return "en_route";
}

// ─── Programme principal ─────────────────────────────────────────────────────
async function demarrerProducer() {
  const producer = kafka.producer();

  try {
    await producer.connect();
    console.log(chalk.green("✅ Producer connecté à Kafka"));
    console.log(chalk.cyan(`🚴 Livreur: ${LIVREUR.nom} (${LIVREUR.id})`));
    console.log(chalk.cyan(`📍 Départ : ${DEPART.latitude}, ${DEPART.longitude}`));
    console.log(chalk.cyan(`🏠 Client : ${CLIENT.latitude}, ${CLIENT.longitude}`));
    console.log(chalk.gray("─".repeat(60)));

    let latActuelle = DEPART.latitude;
    let lonActuelle = DEPART.longitude;
    let etape = 0;

    // Calculer le nombre total d'étapes pour le trajet
    const distanceTotale = calculerDistance(
      DEPART.latitude, DEPART.longitude,
      CLIENT.latitude, CLIENT.longitude
    );
    const NB_ETAPES = 40; // Nombre de messages avant d'arriver

    const interval = setInterval(async () => {
      etape++;

      // Progression vers la destination (interpolation linéaire)
      const progression = Math.min(etape / NB_ETAPES, 1);
      latActuelle = DEPART.latitude + (CLIENT.latitude - DEPART.latitude) * progression;
      lonActuelle = DEPART.longitude + (CLIENT.longitude - DEPART.longitude) * progression;

      // Ajouter un léger bruit GPS pour réalisme
      latActuelle += (Math.random() - 0.5) * 0.0001;
      lonActuelle += (Math.random() - 0.5) * 0.0001;

      const distanceRestante = calculerDistance(
        latActuelle, lonActuelle,
        CLIENT.latitude, CLIENT.longitude
      );

      const statut = getStatut(distanceRestante);
      const vitesse = Math.floor(Math.random() * 25) + 20; // Entre 20 et 45 km/h

      // Construction du message GPS
      const message = {
        livreur_id: LIVREUR.id,
        nom: LIVREUR.nom,
        latitude: parseFloat(latActuelle.toFixed(6)),
        longitude: parseFloat(lonActuelle.toFixed(6)),
        timestamp: new Date().toISOString(),
        vitesse_kmh: vitesse,
        statut: statut,
        distance_client_m: Math.round(distanceRestante),
      };

      // Envoi vers Kafka (clé = livreur_id pour garantir la même partition)
      await producer.send({
        topic: TOPIC,
        messages: [
          {
            key: LIVREUR.id,
            value: JSON.stringify(message),
          },
        ],
      });

      // Affichage terminal coloré
      const couleurStatut =
        statut === "arrive" ? chalk.green :
        statut === "approche" ? chalk.yellow :
        chalk.blue;

      console.log(
        chalk.gray(`[${new Date().toLocaleTimeString()}]`) +
        chalk.white(` 📤 Envoyé → `) +
        chalk.magenta(`${message.latitude}, ${message.longitude}`) +
        ` | ` + couleurStatut(`${statut.toUpperCase()}`) +
        ` | ` + chalk.cyan(`${vitesse} km/h`) +
        ` | ` + chalk.gray(`${Math.round(distanceRestante)}m restants`)
      );

      // Arrêt quand le livreur est arrivé
      if (statut === "arrive") {
        console.log(chalk.green.bold("\n🎉 Livreur arrivé ! Arrêt du producer."));
        clearInterval(interval);
        await producer.disconnect();
        process.exit(0);
      }
    }, INTERVALLE_MS);

    // Arrêt propre avec Ctrl+C
    process.on("SIGINT", async () => {
      console.log(chalk.yellow("\n⛔ Arrêt du producer..."));
      clearInterval(interval);
      await producer.disconnect();
      process.exit(0);
    });

  } catch (err) {
    console.error(chalk.red("❌ Erreur Producer:", err.message));
    process.exit(1);
  }
}

demarrerProducer();
