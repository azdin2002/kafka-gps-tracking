// src/admin.js
// Script d'initialisation : crée le topic Kafka
// À exécuter UNE SEULE FOIS avant de lancer le système

const kafka = require("../config/kafka");

async function createTopics() {
  const admin = kafka.admin();

  try {
    console.log("Connexion à Kafka...");
    await admin.connect();
    console.log("Connecté à Kafka");

    const existingTopics = await admin.listTopics();

    if (existingTopics.includes("location_topic")) {
      console.log("Le topic 'location_topic' existe déjà");
    } else {
      await admin.createTopics({
        topics: [
          {
            topic: "location_topic",
            numPartitions: 3,
            replicationFactor: 1,
          },
        ],
      });
      console.log("Topic 'location_topic' créé avec succès");
      console.log("   - Partitions : 3");
      console.log("   - Replication Factor : 1");
    }

    const metadata = await admin.fetchTopicMetadata({ topics: ["location_topic"] });
    const topicInfo = metadata.topics[0];
    console.log("\nDétails du topic:");
    console.log(`   Nom       : ${topicInfo.name}`);
    console.log(`   Partitions: ${topicInfo.partitions.length}`);
  } catch (err) {
    console.error("Erreur:", err.message);
  } finally {
    await admin.disconnect();
    console.log("\nAdmin déconnecté. Vous pouvez maintenant lancer le système.");
  }
}

createTopics();
