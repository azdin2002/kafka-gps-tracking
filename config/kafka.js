// config/kafka.js
// Configuration centrale de la connexion Kafka

const { Kafka, logLevel } = require("kafkajs");

// Création de l'instance Kafka partagée par tous les services
const kafka = new Kafka({
  clientId: "gps-livraison",
  brokers: ["localhost:9092"],
  // On réduit les logs pour ne pas polluer le terminal pendant la démo
  logLevel: logLevel.ERROR,
  // Retry automatique si Kafka n'est pas encore prêt
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

module.exports = kafka;
