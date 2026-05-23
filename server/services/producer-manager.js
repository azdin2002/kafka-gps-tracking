// server/services/producer-manager.js
const kafka = require("../../config/kafka");

let producerInstance = null;
let isRunning = false;
let intervalId = null;

const DEFAULT_CONFIG = {
  livreur_id: "LIV-042",
  nom: "Youssef",
  vitesse_max: 50,
  intervalle_ms: 2000,
  lat_depart: 35.1796,
  lng_depart: -5.9537,
  lat_arrivee: 35.185,
  lng_arrivee: -5.948,
};

const TOPIC = "location_topic";

function calculerDistance(lat1, lon1, lat2, lon2) {
  const R = 6371000;
  const dLat = ((lat2 - lat1) * Math.PI) / 180;
  const dLon = ((lon2 - lon1) * Math.PI) / 180;
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos((lat1 * Math.PI) / 180) *
      Math.cos((lat2 * Math.PI) / 180) *
      Math.sin(dLon / 2) ** 2;
  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return R * c;
}

function getStatut(distanceMetres) {
  if (distanceMetres < 10) return "arrive";
  if (distanceMetres < 100) return "approche";
  return "en_route";
}

async function startProducer(config = {}) {
  if (isRunning) {
    return { success: false, message: "Producer déjà en cours" };
  }

  const cfg = { ...DEFAULT_CONFIG, ...config };
  const NB_ETAPES = 40;

  try {
    producerInstance = kafka.createProducer();
    await producerInstance.connect();
  } catch (err) {
    console.error("Erreur producer Kafka:", err.message);
    return { success: false, message: err.message };
  }

  isRunning = true;
  let lat = cfg.lat_depart;
  let lng = cfg.lng_depart;
  let etape = 0;

  intervalId = setInterval(async () => {
    try {
      etape++;
      const progression = Math.min(etape / NB_ETAPES, 1);
      lat = cfg.lat_depart + (cfg.lat_arrivee - cfg.lat_depart) * progression;
      lng = cfg.lng_depart + (cfg.lng_arrivee - cfg.lng_depart) * progression;
      lat += (Math.random() - 0.5) * 0.0001;
      lng += (Math.random() - 0.5) * 0.0001;

      const distanceRestante = calculerDistance(
        lat,
        lng,
        cfg.lat_arrivee,
        cfg.lng_arrivee
      );
      const statut = getStatut(distanceRestante);
      const vitesse = Math.round(
        20 + Math.random() * (cfg.vitesse_max - 20)
      );

      const message = {
        livreur_id: cfg.livreur_id,
        nom: cfg.nom,
        latitude: parseFloat(lat.toFixed(6)),
        longitude: parseFloat(lng.toFixed(6)),
        timestamp: new Date().toISOString(),
        vitesse_kmh: vitesse,
        statut,
        distance_client_m: Math.round(distanceRestante),
      };

      await producerInstance.send({
        topic: TOPIC,
        messages: [
          {
            key: cfg.livreur_id,
            value: JSON.stringify(message),
          },
        ],
      });

      if (global.io) {
        global.io.emit("producer_sent", message);
      }

      if (statut === "arrive") {
        await stopProducer();
        if (global.io) {
          global.io.emit("producer_status", {
            running: false,
            reason: "Livraison terminée",
          });
        }
      }
    } catch (err) {
      console.error("Erreur envoi producer:", err.message);
    }
  }, cfg.intervalle_ms);

  if (global.io) {
    global.io.emit("producer_status", { running: true });
  }

  return { success: true, message: "Producer démarré", config: cfg };
}

async function stopProducer() {
  if (!isRunning && !intervalId) {
    return { success: false, message: "Producer non démarré" };
  }

  if (intervalId) {
    clearInterval(intervalId);
    intervalId = null;
  }

  if (producerInstance) {
    try {
      await producerInstance.disconnect();
    } catch (err) {
      console.error("Erreur déconnexion producer:", err.message);
    }
    producerInstance = null;
  }

  isRunning = false;

  if (global.io) {
    global.io.emit("producer_status", { running: false });
  }

  return { success: true, message: "Producer arrêté" };
}

function getStatus() {
  return { running: isRunning };
}

module.exports = { startProducer, stopProducer, getStatus };
