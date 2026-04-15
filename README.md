# Chronous

A distributed task scheduler inspired by Slack's architecture. Jobs flow through an HTTP gateway → Kafka → Redis → Worker, with Consul providing distributed locking to prevent duplicate processing.

## Architecture

```
Client
  │
  ▼
nginx  ──── rate limiting (10 req/s) + TLS termination
  │
  ▼
kafkagate  ──── HTTP API, publishes jobs to Kafka (KRaft mode, no Zookeeper)
  │
  ▼
Kafka topic: "task"
  │
  ▼
jqrelay  ──── Kafka consumer, deduplicates via Consul distributed lock, pushes to Redis
  │
  ▼
Redis  ──── task_queue → processing_queue (LMOVE, reliable delivery)
  │
  ▼
worker  ──── pops from Redis and processes jobs
```

ANOTHER ALTERNATE TO KAFKA : https://medium.com/@ArkProtocol1/forget-kafka-this-lightweight-go-queue-handled-2m-messages-per-second-e30e00ac1c9b

### Services

| Service | What it does |
|---|---|
| `kafkagate` | HTTP server. Accepts `POST /job`, hashes the payload for a job ID, publishes to Kafka |
| `jqrelay` | Kafka consumer group. Acquires a Consul lock before consuming — only one replica processes at a time. Pushes to Redis |
| `worker` | Polls Redis with `LMOVE` (safe reliable queue pattern) and processes tasks |
| `kafka` | KRaft mode (no Zookeeper). Bitnami image |
| `redis` | Reliable queue + duplicate guard. Snapshots enabled |
| `consul` | Distributed lock manager. Prevents duplicate job processing across `jqrelay` replicas |
| `nginx` | Reverse proxy. Rate limiting, TLS termination, Grafana at `/grafana/` |

### Observability (LGTP Stack)

| Service | Role |
|---|---|
| `otel-collector` | Receives traces/metrics from all Go services via OTLP gRPC |
| `prometheus` | Scrapes metrics from otel-collector |
| `loki` | Log aggregation |
| `tempo` | Distributed tracing backend |
| `promtail` | Ships Docker container logs to Loki |
| `grafana` | Dashboards for all of the above. Available at `/grafana/` |

All Go services are instrumented with OpenTelemetry — traces, metrics, and structured logs (`slog`) flow through automatically.

---

## Running Locally (Dev)

Uses `docker-compose.yaml` — no observability stack, no resource limits, simpler setup.

```bash
docker compose up
```

> Some services (`jqrelay`, `kafkagate`) will restart a few times until Kafka and Consul are ready. That's normal.

### Sending a test job

`kafkagate` listens on port `8000`:

```bash
curl -X POST http://localhost:8000/job \
  -H "Content-Type: application/json" \
  -d '{"jobType": "test", "payload": "hello world"}'
```

Watch the logs — the job should flow: Kafka → Redis → Worker.

```bash
docker compose logs -f
```

---

## Production Deploy (AWS EC2)

Uses `docker-compose.prod.yaml` with all configuration pulled from `.env`. Resource limits are set per-service so it can fit on a `t3a.small` (2GB RAM).

### 1. Provision the server

Run the setup script on a fresh Ubuntu EC2 instance. It installs Docker, creates a `deploy` user, sets up swap (critical for Kafka on small instances), and deploys the stack.

```bash
ssh -i your-key.pem ubuntu@YOUR_EC2_IP 'bash -s' < deploy/setup.sh
```

Before running, update the GitHub repo URL in `setup.sh` to point to your fork/repo.

### 2. Configure environment

Copy `.env.example` to `.env` and adjust as needed:

```bash
cp .env.example .env
```

Key things to change for prod:
- `GRAFANA_ADMIN_PASSWORD` — change this from `admin`
- `PROMETHEUS_RETENTION` / `LOKI_RETENTION` — adjust based on disk space

### 3. Deploy the stack

```bash
docker compose -f docker-compose.prod.yaml --env-file .env up -d --build
```

### 4. TLS (optional)

nginx ships with TLS blocks commented out. After pointing a domain at your EC2 IP, run:

```bash
bash deploy/ssl-setup.sh YOUR_DOMAIN
```

Then uncomment the HTTPS server block in `deploy/nginx.conf` and comment out the HTTP-only block.

### Exposed endpoints (prod)

| Endpoint | What |
|---|---|
| `POST /job` | Submit a job |
| `GET /health` | nginx health check |
| `/grafana/` | Grafana dashboards |

---

## Configuration Reference

All configuration lives in `.env`. See `.env.example` for all available variables with descriptions.

```bash
# copy and edit before deploying
cp .env.example .env
```

---

## Project Structure

```
.
├── kafkagate/          # HTTP gateway service (Go)
├── jqrelay/            # Kafka → Redis relay service (Go)
├── worker/             # Job processor service (Go)
├── deploy/             # All infra/deploy config
│   ├── setup.sh            # EC2 first-time provisioning script
│   ├── ssl-setup.sh        # Certbot TLS setup
│   ├── nginx.conf          # nginx reverse proxy config
│   ├── otel-collector-config.yaml
│   ├── prometheus.yml
│   ├── loki-config.yaml
│   ├── tempo-config.yaml
│   ├── promtail-config.yaml
│   └── grafana-datasources.yaml
├── Dockerfile              # Shared multi-stage Go builder
├── docker-compose.yaml     # Local dev (no observability)
├── docker-compose.prod.yaml # Production (full LGTP stack)
└── .env.example            # Config template — copy to .env
```
