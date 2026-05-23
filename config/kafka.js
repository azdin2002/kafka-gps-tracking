// config/kafka.js
// Configuration centrale de la connexion Kafka

const { Kafka, logLevel } = require("kafkajs");

const kafka = new Kafka({
  clientId: "gps-livraison",
  brokers: [process.env.KAFKA_BROKER || "localhost:9093"],
  logLevel: logLevel.ERROR,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

function createConsumer(groupId) {
  return kafka.consumer({ groupId });
}

function createProducer() {
  return kafka.producer();
}

async function connectKafka() {
  return kafka;
}

kafka.createConsumer = createConsumer;
kafka.createProducer = createProducer;
kafka.connectKafka = connectKafka;

module.exports = kafka;
