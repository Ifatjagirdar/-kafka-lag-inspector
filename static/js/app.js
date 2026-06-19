// =============================================================================
// static/js/app.js — Kafka Lag Inspector frontend
//
// This file handles everything the user sees after the HTML loads:
//   1. Polls /api/metrics every 5 seconds
//   2. Renders topics table, consumer group cards, metric cards
//   3. Draws the lag history sparkline (Chart.js) when a topic is clicked
//   4. Shows demo data when the broker is unreachable
//
// No framework, no build step — plain ES2020+ JavaScript.
// =============================================================================

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

// How often to poll the backend for fresh metrics (milliseconds)
const POLL_INTERVAL_MS = 5000;

// Lag above this number is "warning" — amber color
const LAG_WARN_THRESHOLD = 100;

// Lag above this number is "critical" — red color
const LAG_CRIT_THRESHOLD = 1000;

// ---------------------------------------------------------------------------
// Module-level state
// ---------------------------------------------------------------------------

// The Chart.js instance for the lag history sparkline.
// Kept in module scope so we can update it (not recreate it) on each click.
let lagChart = null;

// The currently selected topic row — used to highlight the selected row
// and to know which history URL to fetch when the chart is clicked.
let selectedTopic = null;
let selectedGroup = null;

// Cache of the last successful metrics response — used for sorting
// without re-fetching from the server.
let lastMetrics = null;

// Timer ID for the poll interval — stored so we can cancel it on errors
let pollTimer = null;

// ---------------------------------------------------------------------------
// DOM element references — cached at startup to avoid repeated getElementById
// ---------------------------------------------------------------------------

const dom = {
  statusDot:     document.getElementById("status-dot"),
  connBadge:     document.getElementById("conn-badge"),
  warnBadge:     document.getElementById("warn-badge"),
  lastPolled:    document.getElementById("last-polled"),
  btnRefresh:    document.getElementById("btn-refresh"),
  topicTbody:    document.getElementById("topic-tbody"),
  groupGrid:     document.getElementById("group-grid"),
  chartSubtitle: document.getElementById("chart-subtitle"),
  topicSort:     document.getElementById("topic-sort"),
  demoBanner:    document.getElementById("demo-banner"),
  demoBroker:    document.getElementById("demo-broker"),
  btnDemo:       document.getElementById("btn-demo"),
  mTopics:       document.getElementById("m-topics"),
  mTopicsSub:    document.getElementById("m-topics-sub"),
  mGroups:       document.getElementById("m-groups"),
  mGroupsSub:    document.getElementById("m-groups-sub"),
  mLag:          document.getElementById("m-lag"),
  mMps:          document.getElementById("m-mps"),
  lagChartCanvas: document.getElementById("lag-chart"),
};

// ---------------------------------------------------------------------------
// Bootstrap — initialize chart and start polling when the page loads
// ---------------------------------------------------------------------------

document.addEventListener("DOMContentLoaded", () => {
  // Initialize an empty Chart.js instance — data is loaded on topic click
  initChart();

  // Wire up the manual refresh button
  dom.btnRefresh.addEventListener("click", () => {
    poll();  // immediate poll
  });

  // Wire up the topic sort dropdown — re-renders the table with new sort order
  dom.topicSort.addEventListener("change", () => {
    if (lastMetrics) {
      renderTopics(lastMetrics.topics);
    }
  });

  // Wire up the "Load demo data" button in the disconnected banner
  dom.btnDemo.addEventListener("click", () => {
    dom.demoBanner.style.display = "none";
    renderAll(DEMO_DATA);
  });

  // Start polling immediately, then repeat every POLL_INTERVAL_MS
  poll();
  pollTimer = setInterval(poll, POLL_INTERVAL_MS);
});

// ---------------------------------------------------------------------------
// Polling — fetch fresh metrics from the backend
// ---------------------------------------------------------------------------

async function poll() {
  try {
    // fetch() returns a Promise — await pauses until the response arrives
    const response = await fetch("/api/metrics");

    // response.json() parses the JSON body into a JavaScript object
    const data = await response.json();

    if (data.connected) {
      // Success path — update the entire dashboard with fresh data
      lastMetrics = data;
      renderAll(data);
      setConnected(true, data);
    } else {
      // Backend reached but Kafka is disconnected
      setConnected(false, data);
      showDemoBanner(data.broker || "unknown");
    }

  } catch (err) {
    // Network error — couldn't even reach the Flask backend
    console.error("Poll failed:", err);
    setConnected(false, {});
  }
}

// ---------------------------------------------------------------------------
// Connection state — updates the header badge and status dot
// ---------------------------------------------------------------------------

function setConnected(isConnected, data) {
  if (isConnected) {
    // Green dot with pulse animation
    dom.statusDot.className = "status-dot connected";

    // Green "connected" badge
    dom.connBadge.textContent = "connected";
    dom.connBadge.className = "badge";

    // Show or hide warning count badge
    const warnCount = data.summary?.warning_count || 0;
    if (warnCount > 0) {
      dom.warnBadge.style.display = "inline-block";
      dom.warnBadge.textContent = `${warnCount} warning${warnCount !== 1 ? "s" : ""}`;
    } else {
      dom.warnBadge.style.display = "none";
    }

    // Update "last polled" timestamp
    const now = new Date();
    dom.lastPolled.textContent =
      `polled ${now.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" })}`;

  } else {
    // Red dot, no animation
    dom.statusDot.className = "status-dot disconnected";
    dom.connBadge.textContent = "disconnected";
    dom.connBadge.className = "badge disconnected";
    dom.warnBadge.style.display = "none";
    dom.lastPolled.textContent = "—";
  }
}

function showDemoBanner(broker) {
  dom.demoBroker.textContent = broker;
  dom.demoBanner.style.display = "flex";
}

// ---------------------------------------------------------------------------
// Render — update the entire dashboard DOM with new data
// ---------------------------------------------------------------------------

function renderAll(data) {
  renderSummaryCards(data.summary || {});
  renderTopics(data.topics || []);
  renderConsumerGroups(data.consumer_groups || []);
}

// ---- Summary metric cards ----

function renderSummaryCards(summary) {
  // Total topics
  dom.mTopics.textContent = summary.total_topics ?? "—";
  dom.mTopicsSub.textContent = `${summary.warning_count ?? 0} with warnings`;

  // Consumer groups
  dom.mGroups.textContent = summary.total_consumer_groups ?? "—";
  dom.mGroupsSub.textContent = "active groups";

  // Total lag — color changes based on severity
  const lag = summary.total_lag ?? 0;
  dom.mLag.textContent = lag.toLocaleString();  // format with commas: 1,284
  dom.mLag.className = "metric-val " + (
    lag === 0      ? "" :
    lag < LAG_WARN_THRESHOLD ? "" :
    lag < LAG_CRIT_THRESHOLD ? "warn" : "crit"
  );

  // Messages per second
  dom.mMps.textContent = (summary.messages_per_sec ?? 0).toLocaleString();
}

// ---- Topics table ----

function renderTopics(topics) {
  if (!topics || topics.length === 0) {
    dom.topicTbody.innerHTML =
      `<tr><td colspan="6" class="loading-row">No topics found</td></tr>`;
    return;
  }

  // Sort topics based on the dropdown selection
  const sortKey = dom.topicSort.value;
  const sorted = [...topics].sort((a, b) => {
    if (sortKey === "lag")    return b.lag - a.lag;
    if (sortKey === "mps")    return b.messages_per_sec - a.messages_per_sec;
    if (sortKey === "status") return statusOrder(a.status) - statusOrder(b.status);
    return a.name.localeCompare(b.name);  // default: alphabetical by name
  });

  // Max lag across all topics — used to scale the lag bars to 0-100%
  // A bar filled to 100% = the highest-lag topic on the page
  const maxLag = Math.max(...topics.map(t => t.lag), 1);

  // Build the table rows as an HTML string — faster than creating DOM nodes one by one
  const rows = sorted.map(topic => {
    const lagPct = Math.min(Math.round((topic.lag / maxLag) * 100), 100);

    // Choose bar color based on lag severity
    const barClass =
      topic.lag === 0      ? "ok" :
      topic.lag < LAG_WARN_THRESHOLD ? "ok" :
      topic.lag < LAG_CRIT_THRESHOLD ? "warn" : "crit";

    // Status pill class maps to CSS class
    const pillClass =
      topic.status === "healthy"  ? "pill-ok" :
      topic.status === "lagging"  ? "pill-warn" :
      topic.status === "critical" ? "pill-crit" : "pill-idle";

    // DLT badge appears next to the topic name for dead-letter topics
    const dltBadge = topic.is_dlt
      ? `<span class="dlt-tag">DLT</span>`
      : "";

    // Mark the currently selected row so the user knows which sparkline is showing
    const isSelected = topic.name === selectedTopic ? "selected" : "";

    return `
      <tr class="${isSelected}" data-topic="${escapeHtml(topic.name)}">
        <td>
          <span class="topic-name">${escapeHtml(topic.name)}</span>
          ${dltBadge}
        </td>
        <td>${topic.partition_count}</td>
        <td>${topic.replication_factor}</td>
        <td>${topic.messages_per_sec.toFixed(1)}</td>
        <td>
          <div class="lag-bar-wrap">
            <div class="lag-bar-bg">
              <div class="lag-bar-fill ${barClass}" style="width:${lagPct}%"></div>
            </div>
            <span class="lag-num">${topic.lag.toLocaleString()}</span>
          </div>
        </td>
        <td><span class="status-pill ${pillClass}">${topic.status}</span></td>
      </tr>
    `;
  }).join("");

  dom.topicTbody.innerHTML = rows;

  // Wire up click handlers on each row — clicking loads the lag history chart
  dom.topicTbody.querySelectorAll("tr").forEach(row => {
    row.addEventListener("click", () => {
      const topicName = row.dataset.topic;
      onTopicRowClick(topicName);
    });
  });
}

function statusOrder(status) {
  // Returns a number so we can sort: critical first, then lagging, then healthy
  return { critical: 0, lagging: 1, healthy: 2, idle: 3 }[status] ?? 99;
}

// ---- Consumer group cards ----

function renderConsumerGroups(groups) {
  if (!groups || groups.length === 0) {
    dom.groupGrid.innerHTML =
      `<div class="loading-row">No consumer groups found</div>`;
    return;
  }

  const cards = groups.map(group => {
    // Build the per-topic rows inside each card
    const topicRows = (group.topics || []).map(t => `
      <div class="group-card-row">
        <span class="row-label">${escapeHtml(t.topic)}</span>
        <span class="row-val">${t.lag.toLocaleString()} lag</span>
      </div>
    `).join("");

    const cardClass = group.status === "lagging" ? "lagging" :
                      group.status === "idle"    ? "idle"    : "healthy";

    const pillClass = group.status === "lagging" ? "pill-warn" :
                      group.status === "idle"    ? "pill-idle" : "pill-ok";

    return `
      <div class="group-card ${cardClass}">
        <div class="group-card-header">
          <span class="group-name" title="${escapeHtml(group.group_id)}">
            ${escapeHtml(group.group_id)}
          </span>
          <span class="status-pill ${pillClass}">
            lag: ${group.total_lag.toLocaleString()}
          </span>
        </div>
        ${topicRows}
        <div class="group-card-row">
          <span class="row-label">Status</span>
          <span class="row-val">${group.status}</span>
        </div>
      </div>
    `;
  }).join("");

  dom.groupGrid.innerHTML = cards;
}

// ---------------------------------------------------------------------------
// Topic row click — load lag history chart for the selected topic
// ---------------------------------------------------------------------------

async function onTopicRowClick(topicName) {
  // Find which consumer group consumes this topic (first match)
  // so we can fetch the right history URL
  const groupForTopic = findGroupForTopic(topicName);

  if (!groupForTopic) {
    // No consumer group found for this topic — show placeholder chart
    dom.chartSubtitle.textContent =
      `${topicName} — no consumer group found`;
    return;
  }

  // Update selected state for row highlighting
  selectedTopic = topicName;
  selectedGroup = groupForTopic;

  // Re-render topics to apply the "selected" CSS class to this row
  if (lastMetrics) {
    renderTopics(lastMetrics.topics);
  }

  // Update chart subtitle
  dom.chartSubtitle.textContent =
    `${topicName}  ·  group: ${groupForTopic}  ·  last 30 readings`;

  // Fetch lag history from the backend
  try {
    const res = await fetch(
      `/api/history/${encodeURIComponent(topicName)}/${encodeURIComponent(groupForTopic)}`
    );
    const data = await res.json();
    updateChart(data.history || []);
  } catch (err) {
    console.error("Failed to load lag history:", err);
  }
}

function findGroupForTopic(topicName) {
  if (!lastMetrics || !lastMetrics.consumer_groups) return null;
  for (const group of lastMetrics.consumer_groups) {
    const found = (group.topics || []).find(t => t.topic === topicName);
    if (found) return group.group_id;
  }
  return null;
}

// ---------------------------------------------------------------------------
// Chart.js — lag history sparkline
// ---------------------------------------------------------------------------

function initChart() {
  // Create an empty Chart.js line chart — data is loaded on topic click
  const ctx = dom.lagChartCanvas.getContext("2d");

  lagChart = new Chart(ctx, {
    type: "line",
    data: {
      labels: [],    // x-axis: timestamps — filled in by updateChart()
      datasets: [{
        label: "Consumer lag",
        data: [],    // y-axis: lag values — filled in by updateChart()
        borderColor: "#1D9E75",         // green line (healthy default)
        backgroundColor: "rgba(29,158,117,0.08)", // subtle fill under the line
        borderWidth: 2,
        pointRadius: 2,                 // small dots at each data point
        pointHoverRadius: 4,            // larger on hover
        tension: 0.3,                   // slight curve (not jagged)
        fill: true,                     // fill area under the line
      }]
    },
    options: {
      responsive: true,
      maintainAspectRatio: true,
      // Smooth transition when data updates — looks polished
      animation: { duration: 400 },
      plugins: {
        legend: { display: false },     // no legend — the subtitle explains the data
        tooltip: {
          // Custom tooltip format: "Lag: 712 messages"
          callbacks: {
            label: (ctx) => `Lag: ${ctx.parsed.y.toLocaleString()} messages`,
          }
        }
      },
      scales: {
        x: {
          grid: { display: false },     // hide vertical grid lines
          ticks: {
            font: { size: 10 },
            color: "#9ca3af",
            // Show only every 5th label to avoid crowding
            maxTicksLimit: 6,
          }
        },
        y: {
          beginAtZero: true,
          grid: { color: "#f0f0f0" },   // very subtle horizontal grid lines
          ticks: {
            font: { size: 10 },
            color: "#9ca3af",
            // Format numbers with commas: 1,284
            callback: (val) => val.toLocaleString(),
          }
        }
      }
    }
  });
}

function updateChart(history) {
  if (!lagChart) return;

  // Extract labels (timestamps) and data (lag values) from history array
  const labels = history.map(h => {
    // Format "2024-01-01T12:00:00Z" → "12:00:05"
    const d = new Date(h.ts);
    return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  });

  const values = history.map(h => h.lag);

  // Determine line color based on current lag level
  const currentLag = values[values.length - 1] || 0;
  const lineColor =
    currentLag === 0      ? "#1D9E75" :   // green: no lag
    currentLag < LAG_WARN_THRESHOLD ? "#1D9E75" :  // green: acceptable lag
    currentLag < LAG_CRIT_THRESHOLD ? "#EF9F27" :  // amber: warning
                                       "#E24B4A";  // red: critical

  // Update the chart dataset in place — Chart.js handles the re-render
  lagChart.data.labels = labels;
  lagChart.data.datasets[0].data = values;
  lagChart.data.datasets[0].borderColor = lineColor;
  lagChart.data.datasets[0].backgroundColor = lineColor + "14"; // 14 = 8% opacity in hex

  // If history is empty (no data yet), show a placeholder label
  if (history.length === 0) {
    dom.chartSubtitle.textContent += " — no history yet (data accumulates over time)";
  }

  // Trigger Chart.js to re-render with the new data
  lagChart.update();
}

// ---------------------------------------------------------------------------
// Utility helpers
// ---------------------------------------------------------------------------

// Escape HTML special characters to prevent XSS when inserting user data into the DOM.
// Kafka topic names and group IDs come from the cluster — they could contain < > & etc.
function escapeHtml(str) {
  return String(str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

// ---------------------------------------------------------------------------
// Demo data — shown when the broker is unreachable
// Lets recruiters/interviewers see the full dashboard without running Kafka.
// The data mirrors what a real Kafka cluster would return.
// ---------------------------------------------------------------------------

const DEMO_DATA = {
  connected: true,
  broker: "localhost:9092 (demo mode)",
  polled_at: new Date().toISOString(),
  summary: {
    total_topics: 5,
    total_consumer_groups: 4,
    total_lag: 1284,
    messages_per_sec: 342.0,
    warning_count: 2,
  },
  topics: [
    { name: "user-events",       partition_count: 3, replication_factor: 1, messages_per_sec: 142.0, lag: 42,  is_dlt: false, status: "healthy" },
    { name: "order-events",      partition_count: 6, replication_factor: 1, messages_per_sec: 87.0,  lag: 712, is_dlt: false, status: "lagging" },
    { name: "resume-requests",   partition_count: 3, replication_factor: 1, messages_per_sec: 23.0,  lag: 8,   is_dlt: false, status: "healthy" },
    { name: "resume-results",    partition_count: 3, replication_factor: 1, messages_per_sec: 19.0,  lag: 0,   is_dlt: false, status: "healthy" },
    { name: "order-events.DLT",  partition_count: 1, replication_factor: 1, messages_per_sec: 2.0,   lag: 522, is_dlt: true,  status: "critical" },
  ],
  consumer_groups: [
    {
      group_id: "order-processor",
      total_lag: 712,
      status: "lagging",
      topics: [
        { topic: "order-events", lag: 712, committed_offset: 9288, log_end_offset: 10000, partition_count: 6 },
      ],
    },
    {
      group_id: "user-event-handler",
      total_lag: 42,
      status: "healthy",
      topics: [
        { topic: "user-events", lag: 42, committed_offset: 14958, log_end_offset: 15000, partition_count: 3 },
      ],
    },
    {
      group_id: "resume-consumer",
      total_lag: 8,
      status: "healthy",
      topics: [
        { topic: "resume-requests", lag: 8, committed_offset: 3992, log_end_offset: 4000, partition_count: 3 },
      ],
    },
    {
      group_id: "analytics-consumer",
      total_lag: 0,
      status: "healthy",
      topics: [
        { topic: "resume-results", lag: 0, committed_offset: 2100, log_end_offset: 2100, partition_count: 3 },
      ],
    },
  ],
};
