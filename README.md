# Real-Time Order Analytics Dashboard

A production-ready real-time analytics system built with **Kafka**, **ksqlDB**, **FastAPI**, and a vanilla-JS dashboard.  
Data flows from a Kafka producer through ksqlDB materialized views into a FastAPI backend that serves both HTTP polling and Server-Sent Events (SSE) endpoints, all protected by JWT authentication.

## Architecture

```
Producer ──► Kafka ──► ksqlDB ──► FastAPI ──► Browser Dashboard
                                    │
                                    ├──► PostgreSQL (historical snapshots)
                                    └──► Prometheus metrics (/metrics)
```

**Key components:**

| Service | Purpose |
|---------|---------|
| **Producer** (`backend/producer.py`) | Generates random order events and publishes to the `order_created` Kafka topic |
| **Kafka + Zookeeper** | Distributed message broker |
| **ksqlDB** | Real-time SQL aggregations over Kafka streams (global, per-category, per-region, 1-min windows) |
| **FastAPI** (`backend/main.py`) | REST & SSE API with JWT auth, circuit breaker, structured logging, Prometheus metrics |
| **PostgreSQL** | Stores periodic metric snapshots for historical queries |
| **Frontend** (`frontend/`) | Tailwind CSS dashboard with Chart.js, SSE/polling toggle, dark mode |

## Features

- **Dual update modes** — toggle between HTTP polling and SSE in the dashboard
- **JWT authentication** — login page with token-based access to all data endpoints
- **Circuit breaker & retries** — resilient ksqlDB queries with automatic back-off
- **Structured JSON logging** — every request logged with method, path, status, and latency
- **Prometheus metrics** — request counts, durations, active SSE connections, query errors
- **Historical persistence** — metric snapshots saved to PostgreSQL every 60 seconds
- **Anomaly alerting** — configurable thresholds with optional Slack notifications
- **Dark/light theme** — persisted in localStorage

## Prerequisites

- Docker & Docker Compose v2.0+
- 8 GB RAM, 10 GB free disk space

## Quick Start

```bash
# 1. Clone the repository
git clone <repo-url> && cd realtime-dashboard

# 2. Copy the environment file
cp .env.example .env

# 3. Start all services
docker compose up --build

# 4. Open the dashboard
open http://localhost:8000/login.html
```

First startup may take 1–2 minutes while ksqlDB initialises.

## Demo Credentials

| Username | Password | Role |
|----------|----------|------|
| `admin` | `admin123` | admin |
| `viewer` | `viewer123` | viewer |

## API Endpoints

### Public

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/auth/login` | Exchange credentials for a JWT |
| `GET` | `/health` | System health check |
| `GET` | `/metrics` | Prometheus metrics |

### Protected (require `Authorization: Bearer <token>`)

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/stats` | Global order aggregates |
| `GET` | `/stats/detailed` | Global + category + region breakdown |
| `GET` | `/stats/timeseries` | 1-minute windowed stats |
| `GET` | `/stats/historical?days=7` | Historical snapshots from PostgreSQL |
| `GET` | `/stats/stream` | SSE stream of global stats |
| `GET` | `/stats/stream/detailed` | SSE stream of detailed stats |
| `GET` | `/alerts` | Recent anomaly alerts |

SSE endpoints also accept `?token=<jwt>` for `EventSource` compatibility.

## Project Structure

```
realtime-dashboard/
├── backend/
│   ├── main.py              # FastAPI app (lifespan, routes, SSE, middleware)
│   ├── producer.py           # Kafka order event producer
│   ├── auth.py               # JWT creation and verification
│   ├── database.py           # SQLAlchemy engine and persistence helpers
│   ├── models.py             # ORM models (OrderMetric, CategoryMetric, RegionMetric)
│   ├── alerts.py             # Anomaly detection and Slack alerting
│   ├── logging_config.py     # Structured logging and Prometheus metrics
│   └── utils/
│       └── resilience.py     # Circuit breaker, retries, timeout decorator
├── frontend/
│   ├── index.html            # Analytics dashboard
│   └── login.html            # Login page
├── docker-compose.yaml       # Service orchestration
├── Dockerfile                # Python app image
├── init.sql                  # PostgreSQL schema
├── pyproject.toml            # Python dependencies (uv)
└── .env.example              # Environment variable template
```

## Observability

- **Kafka UI** — [http://localhost:8080](http://localhost:8080)
- **Prometheus metrics** — [http://localhost:8000/metrics](http://localhost:8000/metrics)
- **Health check** — [http://localhost:8000/health](http://localhost:8000/health)

## Stopping Services

```bash
docker compose down            # stop containers
docker compose down -v         # stop and remove volumes
```

## Environment Variables

See [`.env.example`](.env.example) for all configurable values including `SECRET_KEY`, `DATABASE_URL`, `KSQL_URL`, `SLACK_WEBHOOK_URL`, and `LOG_LEVEL`.

## License

MIT
