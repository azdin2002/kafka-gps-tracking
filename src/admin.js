// src/admin.js
// Script d'initialisation : crée le topic Kafka
// À exécuter UNE SEULE FOIS avant de lancer le système

const kafka = require("../config/kafka");

async function createTopics() {
  const admin = kafka.admin();

  try {
    console.log("⏳ Connexion à Kafka...");
    await admin.connect();
    console.log("Connecté à Kafka");

    // Vérifier si le topic existe déjà
    const existingTopics = await admin.listTopics();

    if (existingTopics.includes("location_topic")) {
      console.log("Le topic 'location_topic' existe déjà");
    } else {
      // Créer le topic avec 3 partitions
      await admin.createTopics({
        topics: [
          {
            topic: "location_topic",
            numPartitions: 3,       // 3 partitions pour distribuer les livreurs
            replicationFactor: 1,   // 1 seul broker en dev
          },
        ],
      });
      console.log(" Topic 'location_topic' créé avec succès !");
      console.log("   - Partitions : 3");
      console.log("   - Replication Factor : 1");
    }

    // Afficher les détails du topic
    const metadata = await admin.fetchTopicMetadata({ topics: ["location_topic"] });
    const topicInfo = metadata.topics[0];
    console.log(`\n📋 Détails du topic:`);
    console.log(`   Nom       : ${topicInfo.name}`);
    console.log(`   Partitions: ${topicInfo.partitions.length}`);

  } catch (err) {
    console.error("❌ Erreur:", err.message);
  } finally {
    await admin.disconnect();
    console.log("\n Admin déconnecté. Vous pouvez maintenant lancer le système.");
  }
}

createTopics();
