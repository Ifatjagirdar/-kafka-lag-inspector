# =============================================================================
# app.py — Flask backend for Kafka Lag Inspector
#
# Built by Ifat Jagirdar — github.com/ifat-jagirdar
#
# This file is the entry point for the web server. It exposes three API routes:
#   GET /              → serves the dashboard HTML page
#   GET /api/metrics   → returns live Kafka metrics as JSON (polled by the UI)
#   GET /api/history   → returns lag history for the sparkline chart
#
# The frontend polls /api/metrics every 5 seconds and updates the DOM in place
# without a full page reload — giving the "live dashboard" feel.
# =============================================================================

import os                          # reading environment variables for config
import logging                     # structured application logging
from datetime import datetime      # for timestamps in API responses
from flask import Flask, jsonify, render_template  # web framework
from kafka_client import KafkaMetricsClient        # our Kafka wrapper (kafka_client.py)

# ---------------------------------------------------------------------------
# Application setup
# ---------------------------------------------------------------------------

# Configure logging — INFO level shows connection events and errors
# In production you would use structlog (JSON) but for a demo app stdlib is fine
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("kafka-lag-inspector")

# Create the Flask application
# __name__ tells Flask where to find templates/ and static/ directories
app = Flask(__name__)

# ---------------------------------------------------------------------------
# Kafka client — single shared instance for the lifetime of the process
# ---------------------------------------------------------------------------

# Read Kafka broker address from environment variable.
# Default to localhost:9092 for local development with docker-compose.
# In production / Kubernetes, set KAFKA_BOOTSTRAP_SERVERS in the pod spec.
KAFKA_BOOTSTRAP_SERVERS = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)

# Create the metrics client — connects to Kafka on first use (lazy connection)
kafka_client = KafkaMetricsClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)

log.info(f"Kafka Lag Inspector starting — broker: {KAFKA_BOOTSTRAP_SERVERS}")

# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    """
    Serve the dashboard HTML page.

    Flask looks for index.html in the templates/ directory.
    We pass the broker address so the UI can display it in the header.
    """
    return render_template(
        "index.html",
        broker=KAFKA_BOOTSTRAP_SERVERS,
    )


@app.route("/api/metrics")
def metrics():
    """
    Return live Kafka metrics as JSON.

    Called by the frontend every 5 seconds via fetch().
    Returns a JSON object with:
      - connected (bool)      : whether we can reach the broker
      - broker (str)          : broker address for display
      - topics (list)         : per-topic metadata and lag
      - consumer_groups (list): per-group lag breakdown
      - summary (dict)        : aggregate stats for the top metric cards
      - polled_at (str)       : ISO timestamp of when data was fetched

    The frontend replaces the entire dashboard state on each successful poll.
    On error (broker unreachable), returns connected=false so the UI shows
    a "disconnected" badge instead of stale data.
    """
    try:
        # Fetch all metrics from Kafka via the AdminClient
        data = kafka_client.get_all_metrics()

        # Add metadata the frontend needs
        data["broker"] = KAFKA_BOOTSTRAP_SERVERS
        data["polled_at"] = datetime.utcnow().isoformat() + "Z"
        data["connected"] = True

        return jsonify(data)

    except Exception as e:
        # Log the error but return a valid JSON response so the frontend
        # can show "disconnected" state rather than a broken page
        log.error(f"Failed to fetch Kafka metrics: {e}")
        return jsonify({
            "connected": False,
            "broker": KAFKA_BOOTSTRAP_SERVERS,
            "error": str(e),
            "polled_at": datetime.utcnow().isoformat() + "Z",
            "topics": [],
            "consumer_groups": [],
            "summary": {
                "total_topics": 0,
                "total_consumer_groups": 0,
                "total_lag": 0,
                "messages_per_sec": 0,
            },
        })


@app.route("/api/history/<topic>/<group>")
def lag_history(topic: str, group: str):
    """
    Return lag history for a specific topic + consumer group combination.

    Used by the sparkline chart when the user clicks on a topic row.
    Returns the last 30 data points stored in the in-memory history buffer
    maintained by KafkaMetricsClient.

    Args:
        topic: Kafka topic name (URL path segment)
        group: Consumer group ID (URL path segment)
    """
    history = kafka_client.get_lag_history(topic=topic, group=group)
    return jsonify({
        "topic": topic,
        "group": group,
        "history": history,  # list of {"lag": int, "ts": str} dicts
    })


@app.route("/api/health")
def health():
    """
    Kubernetes liveness probe endpoint.

    Returns HTTP 200 if the Flask process is running.
    Does NOT check Kafka connectivity — that is a readiness concern.
    Kubernetes calls this endpoint periodically; if it returns non-200,
    the pod is restarted.
    """
    return jsonify({"status": "ok", "service": "kafka-lag-inspector"})


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    # Run the development server.
    # In production, use: gunicorn -w 1 -b 0.0.0.0:5000 app:app
    # We use 1 worker (not the default multi-threaded) because the Kafka
    # AdminClient is not thread-safe for concurrent calls.
    app.run(
        host="0.0.0.0",   # listen on all interfaces so Docker port mapping works
        port=5000,
        debug=os.environ.get("FLASK_DEBUG", "false").lower() == "true",
    )
