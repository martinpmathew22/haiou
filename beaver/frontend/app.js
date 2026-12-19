const publishForm = document.getElementById("publish-form");
const messageInput = document.getElementById("message-input");
const brokerSelect = document.getElementById("broker-select");
const publishBtn = document.getElementById("publish-btn");
const publishFeedback = document.getElementById("publish-feedback");

const fetchBtn = document.getElementById("fetch-btn");
const autoRefreshCheckbox = document.getElementById("auto-refresh");
const backendHostEl = document.getElementById("backend-host");
const lastUpdatedEl = document.getElementById("last-updated");

const kafkaListEl = document.getElementById("kafka-list");
const rabbitListEl = document.getElementById("rabbit-list");

const healthDot = document.getElementById("health-dot");
const healthText = document.getElementById("health-text");

let pollTimer = null;

function renderList(listEl, items, emptyText) {
  listEl.innerHTML = "";
  if (!Array.isArray(items) || items.length === 0) {
    const li = document.createElement("li");
    li.className = "empty";
    li.textContent = emptyText;
    listEl.appendChild(li);
    return;
  }

  items.forEach((msg, idx) => {
    const li = document.createElement("li");
    li.textContent = `#${idx + 1}  ${msg}`;
    listEl.appendChild(li);
  });
}

async function checkHealth() {
  try {
    const res = await fetch("/healthz");
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    healthDot.className = "dot ok";
    healthText.textContent = `Connected (${data.host || "healthy"})`;
  } catch (err) {
    healthDot.className = "dot err";
    healthText.textContent = "Backend unreachable";
  }
}

async function fetchEvents() {
  try {
    const res = await fetch("/api/data");
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();

    backendHostEl.textContent = data.host || "unknown";
    lastUpdatedEl.textContent = new Date().toLocaleTimeString();

    renderList(kafkaListEl, data.recent_messages, "No Kafka messages in Redis.");
    renderList(rabbitListEl, data.rabbit_messages, "No RabbitMQ messages in Redis.");
  } catch (err) {
    publishFeedback.className = "feedback error";
    publishFeedback.textContent = `Fetch error: ${err.message}`;
  }
}

publishForm.addEventListener("submit", async (e) => {
  e.preventDefault();
  const message = messageInput.value.trim();
  const broker = brokerSelect.value;
  if (!message) return;

  publishBtn.disabled = true;
  publishFeedback.className = "feedback";
  publishFeedback.textContent = "Publishing...";

  try {
    const res = await fetch("/api/publish", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ message, broker }),
    });

    if (!res.ok) {
      const errText = await res.text();
      throw new Error(errText || `HTTP ${res.status}`);
    }

    publishFeedback.className = "feedback success";
    publishFeedback.textContent = `Published "${message}" to ${broker}.`;
    messageInput.value = "";

    // Short delay so async consumers commit to Redis before reading back
    setTimeout(fetchEvents, 350);
  } catch (err) {
    publishFeedback.className = "feedback error";
    publishFeedback.textContent = `Publish failed: ${err.message}`;
  } finally {
    publishBtn.disabled = false;
  }
});

fetchBtn.addEventListener("click", () => {
  checkHealth();
  fetchEvents();
});

function setupAutoRefresh() {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  if (autoRefreshCheckbox.checked) {
    pollTimer = setInterval(() => {
      checkHealth();
      fetchEvents();
    }, 3000);
  }
}

autoRefreshCheckbox.addEventListener("change", setupAutoRefresh);

// Initial load
checkHealth();
fetchEvents();
setupAutoRefresh();