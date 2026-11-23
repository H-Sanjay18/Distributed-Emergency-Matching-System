# Emergency Resource Matching System

A distributed emergency request and resource matching backend built with Python, FastAPI, RabbitMQ, and sharded SQLite storage, deployable with Docker Compose or Kubernetes.

## Components

- **`request_service/`** – REST API for requests, resources, status updates, and synchronous `/match/{id}` proxying; publishes new requests to RabbitMQ.
- **`matching_service/`** – RabbitMQ consumer and background reconciler that matches requests to the nearest available resource using atomic compare-and-set (CAS).
- **`coordinator/`** – Single coordinator handling `md5(key) mod 3` sharding, node heartbeats, synchronous replication, version-aware reads with read-repair, CAS, and two-way recovery sync.
- **`storage/`** – SQLite-backed versioned key-value nodes (3 shards × 2 replicas) with last-write-wins merges and read gating during sync.
- **`ui/`** – Web dashboard served via NGINX for managing requests, resources, and cluster state.
- **RabbitMQ** – Direct exchange (`emergency`) with work (`requests.match`), delayed retry (`requests.match.retry`), and dead-letter (`requests.match.dlq`) queues.

## API Overview

| Method | Path | Description |
|---|---|---|
| `POST` | `/requests` | Create a request and queue it for matching |
| `GET` | `/requests` | List requests (optional `?status=&type=`) |
| `GET` | `/requests/{id}` | Get a request by UUID |
| `PUT` | `/requests/{id}/status` | Update request status (`IN_PROGRESS`, `COMPLETED`, `CANCELLED`, `PENDING`) |
| `POST` | `/resources` | Register a resource |
| `GET` | `/resources` | List resources (optional `?status=&type=`) |
| `GET` | `/resources/{id}` | Get a resource by UUID |
| `PUT` | `/resources/{id}/status` | Update resource status (`AVAILABLE`, `UNAVAILABLE`) |
| `POST` | `/match/{requestId}` | Trigger synchronous matching |
| `GET` | `/admin/nodes`, `/admin/shards`, `/admin/route/{key}` | Cluster topology and routing inspection |

## Setup, Run, and Test

### Setup (local Python environment)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
```

### Run with Docker Compose

```bash
docker compose up --build -d
```

Endpoints once running:
- API: `http://localhost:8080`
- UI: `http://localhost:3000`
- RabbitMQ Management: `http://localhost:15672` (`emergency` / `emergency123`)

Scale matching workers or run demos:

```bash
docker compose up -d --scale matching-service=3
BASE=http://localhost:8080 python3 scripts/demo.py basic
BASE=http://localhost:8080 python3 scripts/demo.py burst 30
scripts/demo_failure_compose.sh
```

Stop the stack:

```bash
docker compose down
```

### Run on Kubernetes

```bash
minikube start
scripts/build_images.sh minikube   # or: scripts/build_images.sh kind
scripts/k8s_deploy.sh

# Port-forward API and UI
kubectl -n emergency port-forward svc/request-service 8080:80 &
kubectl -n emergency port-forward svc/ui 3000:80 &

# Run failure, recovery, and scaling demo
scripts/demo_failure_k8s.sh
```

### Test

```bash
# Unit tests (no running stack required)
pytest tests/test_unit.py

# Integration tests (requires running Docker Compose or Kubernetes stack on :8080)
BASE=http://localhost:8080 pytest tests/test_integration.py
```
