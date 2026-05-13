// config/mongo.js
// Configuration centrale de la connexion MongoDB

const { MongoClient } = require("mongodb");

const URI = "mongodb://admin:admin123@localhost:27017/gps_livraison?authSource=admin";
const DB_NAME = "gps_livraison";

let client = null;
let db = null;

// Connexion à MongoDB
async function connectMongo() {
  try {
    client = new MongoClient(URI);
    await client.connect();
    db = client.db(DB_NAME);
    console.log(`✅ MongoDB connecté — base de données: ${DB_NAME}`);
    return db;
  } catch (err) {
    console.error("❌ Erreur connexion MongoDB:", err.message);
    process.exit(1);
  }
}

// Retourne l'instance de la base de données
function getDb() {
  if (!db) {
    throw new Error("MongoDB non connecté. Appelez connectMongo() d'abord.");
  }
  return db;
}

// Fermeture propre de la connexion
async function closeMongo() {
  if (client) {
    await client.close();
    console.log("🔌 MongoDB déconnecté");
  }
}

module.exports = { connectMongo, getDb, closeMongo };
