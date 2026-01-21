# ShyftOff Data Pipeline

A dockerized ETL pipeline that transforms agent event data into 30-minute interval productive hours using Apache Airflow and PostgreSQL.

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Docker Compose Network                      │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────┐    ┌────────────────────────────────────────┐  │
│  │  PostgreSQL │    │           Apache Airflow               │  │
│  │             │◄───│  ┌───────────┐  ┌───────────────────┐  │  │
│  │  - shyftoff │    │  │ webserver │  │ scheduler/worker  │  │  │
│  │  - airflow  │    │  │   :8080   │  │                   │  │  │
│  └─────────────┘    │  └───────────┘  └───────────────────┘  │  │
│        ▲            └────────────────────────────────────────┘  │
│        │                           │                            │
│  ┌─────┴──────┐           ┌────────┴────────┐                   │
│  │   Volume   │           │    Notifier     │                   │
│  │  /data/    │           │     :5000       │                   │
│  │  CSV files │           │  (alert stubs)  │                   │
│  └────────────┘           └─────────────────┘                   │
│                                                                 │
│  ┌─────────────┐  (optional: --profile simulator)               │
│  │  Simulator  │                                                │
│  │  test data  │                                                │
│  └─────────────┘                                                │
└─────────────────────────────────────────────────────────────────┘
```

## Quick Start

### 1. Prerequisites

- Docker & Docker Compose
- The source CSV file (`shyftoff_events.csv`)

### 2. Setup

```bash
# Clone/navigate to the pipeline directory
cd pipeline

# Copy and configure environment
cp .env.example .env
# Edit .env with your preferred settings

# Generate a Fernet key for Airflow
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Add the output to FERNET_KEY in .env

# Place your CSV file in the data directory
cp /path/to/shyftoff_events.csv ./data/
```

### 3. Start the Pipeline

```bash
# Start all services
docker-compose up -d

# Wait for initialization (check logs)
docker-compose logs -f airflow-init

# Once init completes, access Airflow UI
# URL: http://localhost:8080
# Username: admin
# Password: admin
```

### 4. Run the ETL

1. Open Airflow UI at http://localhost:8080
2. Find the `shyftoff_etl` DAG
3. Toggle it ON or trigger manually
4. Monitor progress in the DAG view

### 5. View Results

```bash
# Connect to PostgreSQL
docker compose exec postgres psql -U shyftoff -d shyftoff

# Query productive hours
SELECT * FROM prod.vw_productive_hours LIMIT 20;

# Check for any alerts
SELECT * FROM prod.alert_log ORDER BY notified_at DESC;
```

## DAGs

### shyftoff_etl (Hourly)

Performs the full ETL:
1. **load_csv** - Loads CSV into `raw.events` (TRUNCATE + COPY)
2. **transform_productive_hours** - Calculates 30-min intervals
3. **validate_results** - Runs data quality checks

### shyftoff_alerting (Every 30 min)

Monitors for data gaps:
1. **check_data_gaps** - Queries for missing intervals
2. **log_alerts** - Records alerts to database
3. **send_notification** - Calls notifier service

## Database Schema

```
shyftoff database
├── raw.events              # Raw CSV data
├── staging.* (temp)        # Transformation workspace
├── prod.productive_hours   # Final output
├── prod.alert_log          # Alert history
└── simulator.events        # Test data (isolated)
```

## Simulator (Optional)

For testing with generated data:

```bash
# Start with simulator profile
docker-compose --profile simulator up -d

# View simulated events
docker-compose exec postgres psql -U shyftoff -d shyftoff \
  -c "SELECT * FROM simulator.events ORDER BY done_on DESC LIMIT 10;"

# Include simulated data in ETL
# Set in Airflow UI: Admin > Variables > include_simulated = true

# Cleanup simulated data
docker-compose exec postgres psql -U shyftoff -d shyftoff \
  -c "TRUNCATE simulator.events;"
```

## Notifier Service

The notifier provides stub implementations for:
- **Slack** - See `notifier/src/integrations/slack_stub.py`
- **Email** - See `notifier/src/integrations/email_stub.py`

Each stub file contains detailed setup instructions.

Test the notifier:
```bash
curl -X POST http://localhost:5000/test
curl http://localhost:5000/health
```

## Configuration

### Environment Variables (.env)

| Variable | Description | Default |
|----------|-------------|---------|
| `POSTGRES_USER` | Database user | shyftoff |
| `POSTGRES_PASSWORD` | Database password | (required) |
| `FERNET_KEY` | Airflow encryption key | (required) |
| `INCLUDE_SIMULATED` | Include simulator data | false |
| `SLACK_WEBHOOK_URL` | Slack webhook (optional) | |
| `SMTP_HOST` | Email server (optional) | |

### Airflow Variables

Set in UI: Admin > Variables

| Variable | Description |
|----------|-------------|
| `include_simulated` | "true" to include simulator.events |

## Useful Commands

```bash
# View logs
docker-compose logs -f airflow-scheduler
docker-compose logs -f postgres

# Restart a service
docker-compose restart airflow-scheduler

# Shell into containers
docker-compose exec postgres bash
docker-compose exec airflow-webserver bash

# Stop everything
docker-compose down

# Stop and remove volumes (DELETES DATA)
docker-compose down -v
```

## Troubleshooting

### Airflow UI not loading
```bash
docker-compose logs airflow-webserver
# Ensure airflow-init completed successfully
```

### CSV not loading
- Verify file exists at `./data/shyftoff_events.csv`
- Check file permissions
- Review Airflow task logs for the `load_csv` task

### Database connection errors
```bash
docker-compose exec postgres pg_isready -U shyftoff
docker-compose logs postgres
```

---

## Future Improvements (TODO)

- [ ] **Incremental Loading**: Currently does full refresh. Research:
  - Change Data Capture (CDC) patterns
  - Watermark-based incremental loads
  - Potential time-series database migration (TimescaleDB, InfluxDB)

- [ ] **CSV Ingestion Pipeline**: Design proper file handling:
  - File detection/watching
  - Archive processed files
  - Handle multiple files
  - S3/cloud storage integration

- [ ] **Production Hardening**:
  - Proper secrets management (Vault, AWS Secrets Manager)
  - Monitoring/metrics (Prometheus, Grafana)
  - Log aggregation (ELK, CloudWatch)
  - Horizontal scaling (CeleryExecutor, Kubernetes)

---

## License

Internal use only.
