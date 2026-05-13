// src/dashboard.js
// Tableau de bord : affiche les statistiques depuis MongoDB
// Exécutez après la démo pour voir ce qui a été stocké

const { connectMongo, getDb, closeMongo } = require("../config/mongo");
const chalk = require("chalk");

async function afficherDashboard() {
  console.log(chalk.cyan.bold("\n" + "═".repeat(60)));
  console.log(chalk.cyan.bold("  DASHBOARD — Suivi GPS Livraison"));
  console.log(chalk.cyan.bold("═".repeat(60) + "\n"));

  await connectMongo();
  const db = getDb();

  try {
    // ── 1. Statistiques générales ───────────────────────────────────────────
    const nbPositions = await db.collection("positions").countDocuments();
    const nbNotifications = await db.collection("notifications").countDocuments();
    const nbArrivees = await db.collection("notifications").countDocuments({ type: "arrive" });

    console.log(chalk.white.bold(" Statistiques générales:"));
    console.log(`   Positions enregistrées : ${chalk.cyan(nbPositions)}`);
    console.log(`   Notifications générées : ${chalk.yellow(nbNotifications)}`);
    console.log(`   Livraisons complétées  : ${chalk.green(nbArrivees)}`);

    // ── 2. Dernière position connue ─────────────────────────────────────────
    const dernierePosition = await db
      .collection("positions")
      .findOne({}, { sort: { saved_at: -1 } });

    if (dernierePosition) {
      console.log(chalk.white.bold("\n Dernière position connue:"));
      console.log(`   Livreur    : ${chalk.magenta(dernierePosition.nom)} (${dernierePosition.livreur_id})`);
      console.log(`   Latitude   : ${chalk.cyan(dernierePosition.latitude)}`);
      console.log(`   Longitude  : ${chalk.cyan(dernierePosition.longitude)}`);
      console.log(`   Statut     : ${chalk.yellow(dernierePosition.statut)}`);
      console.log(`   Vitesse    : ${chalk.cyan(dernierePosition.vitesse_kmh)} km/h`);
      console.log(`   Horodatage : ${chalk.gray(new Date(dernierePosition.timestamp).toLocaleString())}`);
    }

    // ── 3. Historique des 5 dernières positions ─────────────────────────────
    const historique = await db
      .collection("positions")
      .find({})
      .sort({ saved_at: -1 })
      .limit(5)
      .toArray();

    if (historique.length > 0) {
      console.log(chalk.white.bold("\n 5 dernières positions:"));
      console.log(
        chalk.gray("  Heure       | Latitude   | Longitude  | Statut    | Vitesse")
      );
      console.log(chalk.gray("  " + "─".repeat(58)));

      historique.forEach((pos) => {
        const heure = new Date(pos.timestamp).toLocaleTimeString();
        const couleur =
          pos.statut === "arrive" ? chalk.green :
          pos.statut === "approche" ? chalk.yellow :
          chalk.blue;

        console.log(
          `  ${chalk.gray(heure)} | ` +
          `${chalk.cyan(pos.latitude.toString().padEnd(10))} | ` +
          `${chalk.cyan(pos.longitude.toString().padEnd(10))} | ` +
          couleur(pos.statut.padEnd(9)) + ` | ` +
          `${chalk.cyan(pos.vitesse_kmh)} km/h`
        );
      });
    }

    // ── 4. Dernières notifications ──────────────────────────────────────────
    const dernieresNotifs = await db
      .collection("notifications")
      .find({})
      .sort({ saved_at: -1 })
      .limit(3)
      .toArray();

    if (dernieresNotifs.length > 0) {
      console.log(chalk.white.bold("\n🔔 Dernières notifications:"));
      dernieresNotifs.forEach((notif) => {
        const icone = notif.type === "arrive" ? "✅" : "🔔";
        console.log(
          `   ${icone} ${chalk.yellow(notif.message)}` +
          chalk.gray(` — ${new Date(notif.saved_at).toLocaleTimeString()}`)
        );
      });
    }

  } catch (err) {
    console.error(chalk.red("❌ Erreur dashboard:", err.message));
  } finally {
    console.log(chalk.cyan.bold("\n" + "═".repeat(60) + "\n"));
    await closeMongo();
  }
}

afficherDashboard();
