// config/mongo.js
// Configuration centrale de la connexion MongoDB

const { MongoClient } = require("mongodb");

const MONGO_URI =
  process.env.MONGO_URI || "mongodb://localhost:27018";
const DB_NAME = "gps_livraison";

let client = null;
let db = null;

async function getDb() {
  if (db) return db;
  try {
    client = new MongoClient(MONGO_URI);
    await client.connect();
    db = client.db(DB_NAME);
    console.log(`✅ MongoDB connecté — base: ${DB_NAME}`);
    return db;
  } catch (err) {
    console.error("❌ Erreur connexion MongoDB:", err.message);
    throw err;
  }
}

/** Alias pour les scripts CLI existants */
async function connectMongo() {
  return getDb();
}

async function closeMongo() {
  await closeDb();
}

async function closeDb() {
  if (client) {
    await client.close();
    client = null;
    db = null;
    console.log("🔌 MongoDB déconnecté");
  }
}

module.exports = { getDb, connectMongo, closeMongo, closeDb };
