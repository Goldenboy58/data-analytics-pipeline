# Data Analytics Pipeline

A data pipeline that ingests CSV sales data, processes it with Python, stores results in PostgreSQL, and visualizes them in Grafana — all running on Kubernetes.

## Architecture

```
sales.csv → Kafka Producer → Kafka Topic → Processor → PostgreSQL → Grafana
```

## Stack

- **Kafka** — message broker for data ingestion
- **Zookeeper** — Kafka coordination
- **Python** — data processing (producer + processor)
- **PostgreSQL** — data storage with persistent volume
- **Grafana** — data visualization

## Project Structure

```
data-analytics-pipeline/
├── producer/               # Kafka producer - reads CSV and sends to Kafka
│   ├── producer.py
│   ├── requirements.txt
│   └── Dockerfile
├── spark-processor/        # Kafka consumer - processes and saves to PostgreSQL
│   ├── processor.py
│   ├── requirements.txt
│   └── Dockerfile
├── sample-data/
│   └── sales.csv           # Sample sales data
├── grafana/
│   ├── datasource.yaml     # PostgreSQL datasource config
│   ├── dashboard.json      # Sales dashboard
│   └── dashboard-provider.yaml
├── k8s-manifests/
│   ├── zookeeper.yaml
│   ├── kafka.yaml
│   ├── postgresql.yaml
│   ├── grafana.yaml
│   └── pipeline.yaml       # Producer job + Processor deployment
└── build-and-push.sh
```

## Getting Started

### 1. Build and push Docker images

```bash
chmod +x build-and-push.sh
./build-and-push.sh
```

### 2. Deploy to Kubernetes

```bash
# Deploy Zookeeper first
kubectl apply -f k8s-manifests/zookeeper.yaml

# Deploy Kafka (waits for Zookeeper)
kubectl apply -f k8s-manifests/kafka.yaml

# Deploy PostgreSQL
kubectl apply -f k8s-manifests/postgresql.yaml

# Deploy Grafana
kubectl apply -f k8s-manifests/grafana.yaml

# Deploy Producer and Processor
kubectl apply -f k8s-manifests/pipeline.yaml
```

### 3. Verify everything is running

```bash
kubectl get pods
kubectl get services
```

### 4. Access Grafana

Open your browser at: **http://localhost:30090**

- Username: `admin`
- Password: `admin123`

## Pipeline Flow

1. **Producer** reads `sales.csv` and sends each row as a JSON message to Kafka topic `sales`
2. **Processor** consumes messages from Kafka, aggregates by product/region/date, and saves to PostgreSQL
3. **Grafana** queries PostgreSQL and displays dashboards

## Grafana Dashboards

- Total Revenue by Product (bar chart)
- Revenue by Region (pie chart)
- Daily Revenue Trend (time series)
- Revenue by Category (stat panel)

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BROKER` | `kafka-service:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `sales` | Kafka topic name |
| `CSV_FILE` | `/data/sales.csv` | Path to CSV file |
| `PG_HOST` | `postgresql-service` | PostgreSQL host |
| `PG_DB` | `analytics` | PostgreSQL database |
| `PG_USER` | `admin` | PostgreSQL user |
| `PG_PASSWORD` | `admin123` | PostgreSQL password |

## Skills Practiced

- Stateful workloads (Kafka, PostgreSQL with PersistentVolumeClaims)
- Persistent volumes
- Monitoring and visualization with Grafana
- Microservice architecture
- Kubernetes Jobs and Deployments
