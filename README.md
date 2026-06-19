# kafka-lag-inspector

> A real-time web dashboard for monitoring Kafka consumer lag, topic health, and dead-letter topic alerts.

Built by [Ifat Jagirdar](https://github.com/ifat-jagirdar) · Mumbai, India · Machine Learning Engineer & Platform Engineer

---

## What it does

kafka-lag-inspector polls your Kafka cluster every 5 seconds and displays:

- **Consumer lag per topic and group** — with color-coded severity bars (green → amber → red)
- **Dead-letter topic (DLT) alerts** — topics ending in `.DLT` with messages trigger a critical badge
- **Lag history sparkline** — click any topic row to see lag trend over the last 2.5 minutes
- **Throughput** — messages/sec estimated from offset deltas between polls
- **Consumer group breakdown** — committed offset vs log-end-offset per partition

No JMX agent, no Prometheus scraper, no Grafana setup needed. Just Python + a browser.

---

## Run in 60 seconds

**Option 1 — Docker Compose (recommended, includes Kafka)**

```bash
git clone https://github.com/ifat-jagirdar/kafka-lag-inspector
cd kafka-lag-inspector
docker-compose up -d
open http://localhost:5000
```

Starts Zookeeper, Kafka, and the dashboard together. Kafka is available at `localhost:9092`.

**Option 2 — Connect to your existing Kafka**

```bash
git clone https://github.com/ifat-jagirdar/kafka-lag-inspector
cd kafka-lag-inspector
pip install -r requirements.txt

export KAFKA_BOOTSTRAP_SERVERS=your-kafka-host:9092
python app.py
# → open http://localhost:5000
```

**Option 3 — Demo mode (no Kafka needed)**

Open `http://localhost:5000` when Kafka is unreachable. The page shows a banner with a "Load demo data" button — clicking it renders a fully functional dashboard with simulated data. Useful for screenshots and demos.

---

## How lag is calculated

```
lag = log_end_offset − committed_offset   (per partition)
```

- `log_end_offset` — the offset of the next message that WILL be written (total messages ever produced to the partition)
- `committed_offset` — the last offset the consumer GROUP confirmed processing
- `lag` — how many messages the consumer is **behind** the producer

Lag is summed across all partitions for a (topic, consumer-group) pair. A lag of 0 means the consumer is fully caught up.

This is the same formula used by `kafka-consumer-groups.sh --describe`.

---

## Architecture

```
Browser (vanilla JS + Chart.js)
    │  fetch /api/metrics every 5s
    ▼
Flask app (app.py)
    │  calls get_all_metrics()
    ▼
KafkaMetricsClient (kafka_client.py)
    │  AdminClient.list_consumer_groups()
    │  AdminClient.list_consumer_group_offsets()
    │  KafkaConsumer.end_offsets()
    ▼
Kafka broker (localhost:9092)
```

No database — lag history is kept in an in-memory rolling buffer (last 30 readings per topic/group).

---

## Configuration

| Environment variable      | Default         | Description                                         |
|---------------------------|-----------------|-----------------------------------------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address(es)                           |
| `LAG_WARN_THRESHOLD`      | `100`           | Lag above this marks topic as "lagging"            |
| `FLASK_DEBUG`             | `false`         | Set `true` for hot-reload during development       |

---

## Project structure

```
kafka-lag-inspector/
├── app.py              # Flask server — routes: /, /api/metrics, /api/history, /api/health
├── kafka_client.py     # AdminClient wrapper — lag calculation, history buffer, throughput
├── templates/
│   └── index.html      # Dashboard HTML — structure only, JS populates the data
├── static/
│   ├── css/style.css   # All styles — semantic color system (green/amber/red for lag severity)
│   └── js/app.js       # Frontend — polling, DOM updates, Chart.js sparkline, demo mode
├── requirements.txt    # flask, kafka-python, gunicorn
├── Dockerfile          # Single-stage Python 3.11 slim image
└── docker-compose.yml  # Zookeeper + Kafka + dashboard in one command
```

---

## What an interviewer will see

When you demo this in an interview:

1. `docker-compose up -d` — one command, everything starts
2. Open `localhost:5000` — live dashboard showing real Kafka metrics
3. **"How does lag calculation work?"** → point to `kafka_client.py` line 150: `lag = end_offset - committed_offset`
4. **"What happens to failed messages?"** → show the `.DLT` badge — dead-letter topics are auto-detected
5. **"How does the frontend update without refreshing?"** → `fetch()` loop in `app.js`, DOM updated in place every 5 seconds
6. **"How would you scale this?"** → replace in-memory history buffer with Redis, add Prometheus `/metrics` endpoint, deploy behind ingress

---

## About

This project demonstrates the Kafka observability patterns described in the platform engineering JD I applied to:
- Consumer lag monitoring (`list_consumer_group_offsets` + `end_offsets`)
- Dead-letter topic alerting (`.DLT` naming convention detection)
- Structured metrics API for downstream tooling
- Production-ready Docker packaging

Built in one day. All comments explain *why*, not just *what*.
