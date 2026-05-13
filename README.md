# 🚴 Système de Suivi GPS en Temps Réel
## Apache Kafka + MongoDB + Node.js

> Projet d'exposé — Master DevOps & Cloud Computing  
> Faculté Polydisciplinaire de Larache  
> Module : Base de Données NoSQL

---

## 📋 Description

Ce projet simule un système de suivi GPS en temps réel, similaire à **Glovo** ou **Uber Eats**.  
Un livreur envoie sa position GPS via **Apache Kafka**, deux services la reçoivent simultanément,
et toutes les données sont persistées dans **MongoDB**.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────┐
│                                                         │
│   GPS Producer          Apache Kafka                   │
│   (livreur.js)    ───►  Topic: location_topic          │
│                         3 partitions                    │
│                              │                          │
│                    ┌─────────┴──────────┐               │
│                    ▼                    ▼               │
│          Tracking Consumer    Notification Consumer     │
│          (tracking-consumer)  (notification-consumer)   │
│                    │                    │               │
│                    ▼                    ▼               │
│              MongoDB                MongoDB             │
│           collection:            collection:            │
│            positions            notifications           │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

### Flux de données

1. Le **Producer** simule un livreur qui se déplace de Larache vers un client
2. Chaque position GPS est publiée dans le **topic Kafka** `location_topic`
3. Le **Tracking Consumer** reçoit toutes les positions → les sauvegarde dans MongoDB
4. Le **Notification Consumer** reçoit les mêmes positions → génère des alertes si le livreur approche

---

## 📦 Prérequis

| Outil | Version | Vérification |
|-------|---------|-------------|
| Node.js | >= 16.x | `node --version` |
| Docker Desktop | >= 4.x | `docker --version` |
| npm | >= 8.x | `npm --version` |

---

## 🚀 Installation & Démarrage

### Étape 1 — Cloner et installer les dépendances

```bash
# Cloner le projet
git clone https://github.com/azdin2002/kafka-gps-tracking.git
cd kafka-gps-livraison

# Installer les packages Node.js
npm install
```

### Étape 2 — Lancer Kafka et MongoDB avec Docker

```bash
# Démarrer tous les services en arrière-plan
docker-compose up -d

# Vérifier que les conteneurs sont bien lancés
docker ps
```

Vous devez voir 3 conteneurs actifs :
- `zookeeper` — coordination du cluster Kafka
- `kafka` — le broker de messages
- `mongodb` — la base de données

⏳ **Attendre 15-20 secondes** que Kafka démarre complètement avant de continuer.

### Étape 3 — Créer le topic Kafka (une seule fois)

```bash
npm run admin
```

Résultat attendu :
```
⏳ Connexion à Kafka...
✅ Connecté à Kafka
🎉 Topic 'location_topic' créé avec succès !
   - Partitions : 3
   - Replication Factor : 1
```

### Étape 4 — Lancer la démonstration (4 terminaux)

Ouvrez **4 terminaux** dans le dossier du projet :

**Terminal 1 — Tracking Consumer** (lancer en premier)
```bash
npm run tracking
```

**Terminal 2 — Notification Consumer** (lancer en deuxième)
```bash
npm run notification
```

**Terminal 3 — Producer GPS** (lancer en dernier)
```bash
npm run producer
```

**Terminal 4 — Dashboard MongoDB** (après la démo)
```bash
npm run dashboard
```

---

## 💻 Exemple de sortie terminal

### Terminal Producer
```
✅ Producer connecté à Kafka
🚴 Livreur: Youssef (LIV-042)
📍 Départ : 35.1796, -5.9537
🏠 Client : 35.185, -5.948
────────────────────────────────────────────────────────────
[14:32:05] 📤 Envoyé → 35.179623, -5.953645 | EN_ROUTE   | 32 km/h | 524m restants
[14:32:07] 📤 Envoyé → 35.180156, -5.953102 | EN_ROUTE   | 28 km/h | 468m restants
[14:32:09] 📤 Envoyé → 35.181203, -5.952341 | EN_ROUTE   | 41 km/h | 390m restants
...
[14:33:45] 📤 Envoyé → 35.184312, -5.948723 | APPROCHE   | 25 km/h | 87m restants
[14:33:51] 📤 Envoyé → 35.184891, -5.948156 | ARRIVE     | 22 km/h | 4m restants
🎉 Livreur arrivé ! Arrêt du producer.
```

### Terminal Tracking Consumer
```
✅ Tracking Consumer connecté à Kafka
📡 Écoute du topic: location_topic
👥 Groupe: tracking-group
────────────────────────────────────────────────────────────
[14:32:05] [TRACKING] Youssef (LIV-042) | 35.179623, -5.953645 | EN_ROUTE | 32 km/h | 💾 _id: a3f9c2
[14:32:07] [TRACKING] Youssef (LIV-042) | 35.180156, -5.953102 | EN_ROUTE | 28 km/h | 💾 _id: b7d1e4
```

### Terminal Notification Consumer
```
✅ Notification Consumer connecté à Kafka
🔔 Écoute des alertes sur: location_topic
👥 Groupe: notification-group
────────────────────────────────────────────────────────────
En attente d'événements importants...

🔔 NOTIFICATION [14:33:45]
   👤 Livreur : Youssef (LIV-042)
   📍 Position: 35.184312, -5.948723
   📏 Distance: 87 mètres
   ⚡ Vitesse : 25 km/h
   💾 Notification sauvegardée dans MongoDB

✅ LIVRAISON EFFECTUÉE [14:33:51]
   👤 Livreur : Youssef (LIV-042)
   🎉 Le colis a été livré avec succès !
   💾 Livraison sauvegardée dans MongoDB
```

### Terminal Dashboard
```
════════════════════════════════════════════════════════════
   📊 DASHBOARD — Suivi GPS Livraison
════════════════════════════════════════════════════════════

✅ MongoDB connecté — base de données: gps_livraison

📈 Statistiques générales:
   Positions enregistrées : 42
   Notifications générées : 8
   Livraisons complétées  : 1

📍 Dernière position connue:
   Livreur    : Youssef (LIV-042)
   Latitude   : 35.184891
   Longitude  : -5.948156
   Statut     : arrive
   Vitesse    : 22 km/h
   Horodatage : 01/06/2025 14:33:51
```

---

## 🗃️ Structure MongoDB

### Collection `positions`
```json
{
  "_id": "ObjectId(...)",
  "livreur_id": "LIV-042",
  "nom": "Youssef",
  "latitude": 35.179623,
  "longitude": -5.953645,
  "timestamp": "2025-06-01T14:32:05.000Z",
  "vitesse_kmh": 32,
  "statut": "en_route",
  "distance_client_m": 524,
  "saved_at": "2025-06-01T14:32:05.123Z",
  "kafka_partition": 1,
  "kafka_offset": "0"
}
```

### Collection `notifications`
```json
{
  "_id": "ObjectId(...)",
  "type": "approche",
  "livreur_id": "LIV-042",
  "nom": "Youssef",
  "message": "Youssef approche de votre adresse ! Distance: 87m",
  "distance_metres": 87,
  "timestamp": "2025-06-01T14:33:45.000Z",
  "saved_at": "2025-06-01T14:33:45.456Z"
}
```

---

## 📁 Structure du projet

```
kafka-gps-livraison/
│
├── docker-compose.yml          # Kafka + Zookeeper + MongoDB
├── package.json                # Dépendances et scripts npm
│
├── config/
│   ├── kafka.js                # Configuration client Kafka
│   └── mongo.js                # Configuration client MongoDB
│
└── src/
    ├── admin.js                # Créer le topic Kafka
    ├── producer.js             # Simulateur GPS livreur
    ├── tracking-consumer.js    # Consumer 1 — suivi + MongoDB
    ├── notification-consumer.js # Consumer 2 — alertes + MongoDB
    └── dashboard.js            # Statistiques MongoDB
```

---

## 🧹 Arrêt et nettoyage

```bash
# Arrêter les consumers : Ctrl+C dans chaque terminal

# Arrêter les conteneurs Docker
docker-compose down

# Supprimer aussi les volumes (efface MongoDB)
docker-compose down -v
```

---

## 🔍 Concepts Kafka illustrés

| Concept | Où c'est visible dans le projet |
|---------|--------------------------------|
| **Topic** | `location_topic` — canal de communication |
| **Producer** | `producer.js` — le livreur envoie les positions |
| **Consumer** | `tracking-consumer.js` + `notification-consumer.js` |
| **Consumer Group** | `tracking-group` ≠ `notification-group` → reçoivent les 2 tous les messages |
| **Partition** | 3 partitions, clé = `livreur_id` → même livreur = même partition |
| **Offset** | Sauvegardé dans MongoDB (`kafka_offset`) |
| **Pub/Sub** | 1 producer, 2 consumers indépendants |

---

## 📚 Dépendances

```json
{
  "kafkajs": "^2.2.4",    // Client Kafka pour Node.js
  "mongodb": "^6.3.0",   // Driver MongoDB natif
  "chalk": "^4.1.2"      // Logs colorés terminal (CommonJS compatible)
}
```

---

*Master DevOps & Cloud Computing — FP Larache — 2025-2026*
