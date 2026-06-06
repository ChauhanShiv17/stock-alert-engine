# Real-Time Stock Market Alert Engine

A production-ready portfolio project demonstrating a real-time stock alert architecture for fintech systems. The engine ingests market ticks from Finnhub, evaluates trading rules in memory, publishes alerts through Redis, and exposes a FastAPI dashboard with WebSocket streaming.

Architecture:

```
Finnhub WS
    |
    v
Ingestor (ingestor/ingestor.py)
    |
    v
Redis Pub/Sub (ticks, alerts)
    |
    v
Rule Engine (engine/rule_engine.py)
    |
    v
PostgreSQL alerts + Redis metrics
    |
    v
FastAPI API (api/main.py)
    |
    +-- REST endpoints
    +-- WebSocket /ws/alerts
    |
    v
Browser dashboard (frontend/index.html)
```

## Prerequisites

- Python 3.11+
- Docker
- `gh` CLI if pushing to GitHub from terminal

## Setup

1. Clone the repository.
2. Copy `.env.example` to `.env` and add your `FINNHUB_TOKEN`.
3. Start Redis and PostgreSQL:
   ```bash
   docker-compose up -d
   ```
4. Initialize the database schema:
   ```bash
   psql postgresql://user:pass@localhost/alertengine -f db/schema.sql
   ```
5. Install Python dependencies:
   ```bash
   pip install -r requirements.txt
   ```
6. Run each component in a separate terminal:
   - `python ingestor/ingestor.py`
   - `python engine/rule_engine.py`
   - `uvicorn api.main:app --reload --port 8000`
7. Open `frontend/index.html` in your browser.

## Example curl commands

Create a rule:
```bash
curl -X POST http://localhost:8000/rules \
  -H "Content-Type: application/json" \
  -d '{"symbol":"AAPL","condition":"price_above","threshold":170.0}'
```

List rules:
```bash
curl http://localhost:8000/rules
```

Delete a rule:
```bash
curl -X DELETE http://localhost:8000/rules/1
```

Fetch recent alerts:
```bash
curl http://localhost:8000/alerts?limit=20
```

Get runtime metrics:
```bash
curl http://localhost:8000/metrics
```

## Performance

- Rules are loaded into memory and evaluated per tick without querying the database for each event.
- Redis Pub/Sub provides low-latency fan-out for market ticks and alert distribution.
- The rule engine tracks latency per tick and computes P99 every 500 ticks.
- Alerts are stored in PostgreSQL to preserve event history and allow querying from the API.
