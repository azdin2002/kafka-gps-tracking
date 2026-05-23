// public/app.js
const socket = io();

const STATUS_LABELS = {
  en_route: "En route",
  approche: "En approche",
  arrive: "Livré",
};

const STATUS_TAG_CLASS = {
  en_route: "status-tag--route",
  approche: "status-tag--approach",
  arrive: "status-tag--done",
};

const NOTIF_LABELS = {
  approche: "Approche client",
  arrive: "Livraison effectuée",
};

document.getElementById("btn-start").addEventListener("click", startSimulation);
document.getElementById("btn-stop").addEventListener("click", stopSimulation);
document.getElementById("btn-reset").addEventListener("click", resetData);

document.querySelectorAll(".tab").forEach((tab) => {
  tab.addEventListener("click", () => switchTab(tab));
});

document.getElementById("cfg-intervalle").addEventListener("input", (e) => {
  const sec = e.target.value / 1000;
  document.getElementById("val-intervalle").textContent =
    sec === 1 ? "1 s" : `${sec} s`;
});

document.getElementById("cfg-vitesse").addEventListener("input", (e) => {
  document.getElementById("val-vitesse").textContent =
    `${e.target.value} km/h`;
});

socket.on("new_position", (data) => {
  updateStats();
  addPositionCard(data);
});

socket.on("new_notification", (data) => {
  updateStats();
  addNotificationCard(data);
});

socket.on("producer_sent", (data) => {
  addProducerLog(data);
});

socket.on("producer_status", (data) => {
  updateStreamStatus(data.running);
  updateProducerButtons(data.running);
});

socket.on("data_reset", () => {
  clearLists();
  loadInitialData();
});

async function loadInitialData() {
  try {
    const [stats, positions, notifications, producerStatus] = await Promise.all([
      fetch("/api/stats").then((r) => r.json()),
      fetch("/api/positions?limit=20").then((r) => r.json()),
      fetch("/api/notifications?limit=10").then((r) => r.json()),
      fetch("/api/producer/status").then((r) => r.json()),
    ]);

    updateStatsDisplay(stats);
    updateStreamStatus(producerStatus.running);
    updateProducerButtons(producerStatus.running);

    renderPositions(positions);
    renderNotifications(notifications);
  } catch (err) {
    console.error("Erreur lors du chargement:", err);
  }
}

function renderPositions(positions) {
  const list = document.getElementById("positions-list");
  list.innerHTML = "";
  if (!positions.length) {
    list.innerHTML =
      '<p class="empty-state">Aucune position enregistrée. Démarrez la simulation pour alimenter le flux.</p>';
    return;
  }
  positions.forEach((p) => addPositionCard(p, false));
}

function renderNotifications(notifications) {
  const list = document.getElementById("notifications-list");
  list.innerHTML = "";
  if (!notifications.length) {
    list.innerHTML =
      '<p class="empty-state">Aucune alerte pour le moment.</p>';
    return;
  }
  notifications.forEach((n) => addNotificationCard(n, false));
}

async function startSimulation() {
  const config = {
    nom: document.getElementById("cfg-nom").value.trim(),
    livreur_id: document.getElementById("cfg-id").value.trim(),
    vitesse_max: parseInt(document.getElementById("cfg-vitesse").value, 10),
    intervalle_ms: parseInt(document.getElementById("cfg-intervalle").value, 10),
  };

  const res = await fetch("/api/producer/start", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(config),
  });
  const data = await res.json();
  if (data.success) {
    updateProducerButtons(true);
    updateStreamStatus(true);
  } else {
    alert(data.message || "Impossible de démarrer la simulation.");
  }
}

async function stopSimulation() {
  await fetch("/api/producer/stop", { method: "POST" });
  updateProducerButtons(false);
  updateStreamStatus(false);
}

async function resetData() {
  if (!confirm("Confirmer la suppression de tout l'historique en base ?")) return;
  await fetch("/api/data", { method: "DELETE" });
  clearLists();
  document.getElementById("producer-log").innerHTML = "";
  loadInitialData();
}

function clearLists() {
  document.getElementById("positions-list").innerHTML = "";
  document.getElementById("notifications-list").innerHTML = "";
}

function switchTab(tab) {
  document.querySelectorAll(".tab").forEach((t) => {
    t.classList.remove("active");
    t.setAttribute("aria-selected", "false");
  });
  document.querySelectorAll(".tab-panel").forEach((p) => {
    p.classList.add("hidden");
    p.classList.remove("active");
  });

  tab.classList.add("active");
  tab.setAttribute("aria-selected", "true");
  const panel = document.getElementById(`tab-${tab.dataset.tab}`);
  panel.classList.remove("hidden");
  panel.classList.add("active");
}

function addPositionCard(data, animate = true) {
  const list = document.getElementById("positions-list");
  const empty = list.querySelector(".empty-state");
  if (empty) empty.remove();

  const statut = data.statut || "";
  const tagClass = STATUS_TAG_CLASS[statut] || "status-tag--default";
  const label = STATUS_LABELS[statut] || statut;

  const card = document.createElement("article");
  card.className = `record-card${animate ? " is-new" : ""}`;
  card.dataset.status = statut;
  card.innerHTML = `
    <div class="record-header">
      <span class="record-title">${escapeHtml(data.nom)}<span class="record-id"> · ${escapeHtml(data.livreur_id)}</span></span>
      <span class="status-tag ${tagClass}">${escapeHtml(label)}</span>
    </div>
    <p class="record-meta">
      ${formatTime(data.timestamp)}
      &nbsp;·&nbsp; ${Number(data.latitude).toFixed(6)}, ${Number(data.longitude).toFixed(6)}
      &nbsp;·&nbsp; ${data.vitesse_kmh} km/h
      &nbsp;·&nbsp; ${data.distance_client_m} m du client
    </p>
  `;

  list.insertBefore(card, list.firstChild);
  trimList(list, 50);
}

function addNotificationCard(data, animate = true) {
  const list = document.getElementById("notifications-list");
  const empty = list.querySelector(".empty-state");
  if (empty) empty.remove();

  const type = data.type || "";
  const tagClass =
    type === "arrive" ? "status-tag--done" : type === "approche" ? "status-tag--approach" : "status-tag--default";
  const label = NOTIF_LABELS[type] || type;

  const card = document.createElement("article");
  card.className = `record-card notification-card${animate ? " is-new" : ""}`;
  card.dataset.notif = type;
  card.innerHTML = `
    <div class="record-header">
      <span class="record-title">${escapeHtml(data.nom)}<span class="record-id"> · ${escapeHtml(data.livreur_id)}</span></span>
      <span class="status-tag ${tagClass}">${escapeHtml(label)}</span>
    </div>
    <p class="record-message">${escapeHtml(data.message)}</p>
    <p class="record-meta">${formatTime(data.timestamp)}</p>
  `;

  list.insertBefore(card, list.firstChild);
  trimList(list, 30);
}

function addProducerLog(data) {
  const log = document.getElementById("producer-log");
  const entry = document.createElement("div");
  entry.className = "log-entry";
  entry.innerHTML = `<span class="log-time">${formatTime(new Date())}</span><span class="log-payload">${escapeHtml(JSON.stringify(data))}</span>`;
  log.insertBefore(entry, log.firstChild);
  trimList(log, 100);
}

function updateProducerButtons(running) {
  document.getElementById("btn-start").disabled = running;
  document.getElementById("btn-stop").disabled = !running;
}

function updateStreamStatus(running) {
  const el = document.getElementById("stream-status");
  el.dataset.state = running ? "online" : "offline";
  el.querySelector(".status-text").textContent = running ? "En direct" : "Hors ligne";
}

function updateStats() {
  fetch("/api/stats")
    .then((r) => r.json())
    .then(updateStatsDisplay)
    .catch(console.error);
}

function updateStatsDisplay(stats) {
  document.getElementById("stat-positions").textContent = stats.positions ?? 0;
  document.getElementById("stat-notifications").textContent = stats.notifications ?? 0;
  document.getElementById("stat-livraisons").textContent = stats.livraisons ?? 0;
}

function formatTime(ts) {
  if (!ts) return "-";
  return new Date(ts).toLocaleTimeString("fr-FR", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

function trimList(el, max) {
  while (el.children.length > max) el.removeChild(el.lastChild);
}

function escapeHtml(str) {
  if (str == null) return "";
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

loadInitialData();
