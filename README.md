# Suivi GPS Livraison en temps réel

Projet académique — Master DevOps et Cloud Computing  
Faculté Polydisciplinaire de Larache  
Module : Bases de données NoSQL / Architecture distribuée  

**Auteur :** [Votre nom]  
**Année universitaire :** 2025-2026  

---

## 1. Contexte et objectif

Ce projet met en place une application de suivi de livraison inspirée des plateformes de livraison à la demande (type livreur indépendant). Un livreur simulé envoie régulièrement sa position GPS. Les messages transitent par **Apache Kafka**, sont traités par deux consommateurs distincts, puis stockés dans **MongoDB**. Une interface web permet de visualiser le flux en direct lors de la soutenance.

Objectifs pédagogiques :

- Comprendre le modèle producteur / consommateur Kafka
- Utiliser plusieurs consumer groups sur un même topic
- Persister des flux temps réel dans MongoDB
- Exposer les données via une API REST et WebSocket (Socket.IO)

---

## 2. Architecture

```
  [Simulateur GPS]  -->  Topic: location_topic (3 partitions)
                              |
              +---------------+---------------+
              |                               |
    [Tracking Consumer]            [Notification Consumer]
              |                               |
       collection: positions        collection: notifications
              |                               |
              +---------------+---------------+
                              |
                    [Dashboard web :5000]
                    Express + Socket.IO
```

### Scénario métier

1. Le producteur simule un trajet de Larache vers une adresse client.
2. Chaque message contient : coordonnées, vitesse, statut (`en_route`, `approche`, `arrive`), distance au client.
3. Le consumer de suivi enregistre toutes les positions.
4. Le consumer de notifications ne réagit qu’aux statuts `approche` et `arrive`.
5. Le serveur web relaie les événements vers le navigateur en temps réel.

---

## 3. Stack technique

| Composant        | Technologie                          |
|------------------|--------------------------------------|
| Messagerie       | Apache Kafka 7.4 (KafkaJS)           |
| Base de données  | MongoDB 7.0                            |
| Backend          | Node.js, Express, Socket.IO          |
| Frontend         | HTML, CSS, JavaScript (sans framework) |
| Conteneurs       | Docker Compose                       |
| Outil Kafka      | Kafka UI (Provectus), port 8082      |

---

## 4. Prérequis

- Node.js 16 ou supérieur
- npm 8 ou supérieur
- Docker Desktop (Windows / macOS / Linux)

Vérification :

```bash
node --version
npm --version
docker --version
```

---

## 5. Ports utilisés (projet GPS)

Ce projet utilise des ports dédiés pour pouvoir tourner en parallèle d’un autre projet Kafka sur la même machine :

| Service        | Port hôte | URL / connexion              |
|----------------|-----------|------------------------------|
| Dashboard web  | 5000      | http://localhost:5000        |
| Kafka (client) | 9093      | localhost:9093               |
| MongoDB        | 27018     | mongodb://localhost:27018    |
| Kafka UI       | 8082      | http://localhost:8082        |

Conteneurs Docker : `zookeeper-gps`, `kafka-gps`, `mongodb-gps`, `kafka-ui-gps`.

---

## 6. Installation

```bash
cd kafka-gps-project
npm install
```

---

## 7. Démarrage pour la démonstration (recommandé)

### 7.1 Infrastructure Docker

```bash
docker-compose up -d
docker ps
```

Attendre environ 20 secondes que Kafka soit prêt.

### 7.2 Création du topic (une fois)

```bash
npm run admin
```

Le topic `location_topic` est créé avec 3 partitions et une factor de réplication à 1.

### 7.3 Lancement du tableau de bord

```bash
npm start
```

Ouvrir le navigateur : **http://localhost:5000**

### 7.4 Déroulé de la soutenance

1. Vérifier que l’indicateur affiche « Hors ligne ».
2. Onglet **Positions en temps réel** : liste vide au départ.
3. Cliquer sur **Démarrer la simulation** (panneau gauche).
4. Observer l’indicateur **En direct**, les compteurs et les cartes qui s’ajoutent.
5. Passer à **Alertes et statuts** quand le livreur entre en phase d’approche puis de livraison.
6. Consulter **Journal d’émission** pour les messages bruts envoyés à Kafka.
7. Optionnel : ouvrir Kafka UI sur http://localhost:8082 pour montrer le topic et les consumer groups.

### 7.5 Réinitialiser les données

Bouton **Effacer l’historique** : vide les collections MongoDB `positions` et `notifications`.

---

## 8. Mode ligne de commande (optionnel)

Le projet conserve les scripts d’origine pour une démo terminal sans interface web.

**Important :** ne pas lancer en même temps `npm start` et les consumers CLI, car le serveur web démarre déjà ses propres consumers.

| Commande              | Rôle                                      |
|-----------------------|-------------------------------------------|
| `npm run admin`       | Créer le topic Kafka                      |
| `npm run producer`    | Simuler le livreur (terminal)             |
| `npm run tracking`    | Consumer suivi + MongoDB                  |
| `npm run notification`| Consumer alertes + MongoDB                |
| `npm run dashboard`   | Statistiques MongoDB dans le terminal     |
| `npm run dev`         | Serveur web avec rechargement (nodemon)   |

Exemple avec 3 terminaux :

```bash
# Terminal 1
npm run tracking

# Terminal 2
npm run notification

# Terminal 3
npm run producer
```

---

## 9. Structure du projet

```
kafka-gps-project/
├── docker-compose.yml
├── package.json
├── README.md
├── config/
│   ├── kafka.js              # Connexion Kafka (port 9093)
│   └── mongo.js              # Connexion MongoDB (port 27018)
├── server/
│   ├── index.js              # Serveur Express + Socket.IO
│   ├── routes/
│   │   ├── api.js            # API REST
│   │   └── kafka-ui.js       # Proxy optionnel Kafka UI
│   └── services/
│       ├── consumer-manager.js
│       └── producer-manager.js
├── public/
│   ├── index.html            # Interface tableau de bord
│   ├── style.css             # Thème sombre (présentation)
│   └── app.js                # Client temps réel
└── src/
    ├── admin.js
    ├── producer.js
    ├── tracking-consumer.js
    ├── notification-consumer.js
    └── dashboard.js
```

---

## 10. API REST

| Méthode | Route                  | Description                    |
|---------|------------------------|--------------------------------|
| GET     | /api/stats             | Compteurs globaux              |
| GET     | /api/positions         | Dernières positions (`?limit`) |
| GET     | /api/notifications     | Dernières alertes (`?limit`)   |
| POST    | /api/producer/start    | Démarrer la simulation         |
| POST    | /api/producer/stop     | Arrêter la simulation          |
| GET     | /api/producer/status   | État du producteur             |
| DELETE  | /api/data              | Vider les collections          |

Événements WebSocket : `new_position`, `new_notification`, `producer_sent`, `producer_status`.

---

## 11. Modèle de données MongoDB

Base : `gps_livraison`

### Collection `positions`

```json
{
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
  "kafka_offset": "42"
}
```

### Collection `notifications`

```json
{
  "type": "approche",
  "livreur_id": "LIV-042",
  "nom": "Youssef",
  "message": "Youssef approche ! Distance: 87m",
  "distance_metres": 87,
  "timestamp": "2025-06-01T14:33:45.000Z",
  "saved_at": "2025-06-01T14:33:45.456Z"
}
```

---

## 12. Concepts Kafka illustrés

| Concept          | Implémentation dans le projet                          |
|------------------|--------------------------------------------------------|
| Topic            | `location_topic`                                       |
| Partitions       | 3 partitions, clé = `livreur_id`                       |
| Producer         | `producer.js` ou service `producer-manager.js`           |
| Consumer         | Tracking + notification (groupes distincts)              |
| Consumer group   | Chaque groupe reçoit une copie de tous les messages    |
| Offset           | Stocké dans MongoDB (`kafka_offset`)                   |
| Pub/Sub          | Un producteur, plusieurs consumers indépendants          |

---

## 13. Variables d'environnement

| Variable      | Défaut                      | Usage                    |
|---------------|-----------------------------|--------------------------|
| PORT          | 5000                        | Port du serveur web      |
| KAFKA_BROKER  | localhost:9093              | Broker Kafka             |
| MONGO_URI     | mongodb://localhost:27018   | Connexion MongoDB        |

Exemple Windows PowerShell :

```powershell
$env:KAFKA_BROKER="localhost:9093"
$env:MONGO_URI="mongodb://localhost:27018"
npm start
```

---

## 14. Interface web

L’interface utilise un thème sombre sobre, adapté à une projection en salle de cours :

- Pas d’icônes décoratives : texte et pastilles de statut uniquement
- Couleurs de statut distinctes : bleu (en route), ambre (en approche), vert (livré)
- Mise à jour temps réel via Socket.IO

Couleurs affichées :

| Statut Kafka   | Libellé interface   | Couleur (aperçu)   |
|----------------|---------------------|--------------------|
| en_route       | En route            | Bleu               |
| approche       | En approche         | Ambre              |
| arrive         | Livré               | Vert               |

---

## 15. Dépannage

**Kafka non disponible au démarrage du serveur**

- Vérifier `docker ps` (conteneur `kafka-gps` actif)
- Relancer `npm run admin` puis `npm start`

**Aucune position dans l’interface**

- Cliquer sur « Démarrer la simulation »
- Vérifier la console du serveur (consumers démarrés)

**Conflit de ports**

- Ce projet utilise 9093, 27018, 5000, 8082
- Un autre projet Kafka peut utiliser 9092 et 27017 en parallèle

**Arrêt complet**

```bash
docker-compose down
```

Pour supprimer aussi les volumes MongoDB :

```bash
docker-compose down -v
```

---

## 16. Dépendances principales

- kafkajs — client Kafka
- mongodb — driver MongoDB
- express — serveur HTTP
- socket.io — WebSocket temps réel
- chalk — logs terminal (scripts CLI)

---

## 17. Références

- Documentation Apache Kafka : https://kafka.apache.org/documentation/
- KafkaJS : https://kafka.js.org/
- MongoDB Node Driver : https://www.mongodb.com/docs/drivers/node/

---

*Projet réalisé dans le cadre du Master DevOps et Cloud Computing — FP Larache.*
