# Free Cloud Hosting & VS Code Guide

## 1. Free Platform Options for Running the Stack

| Platform | Can run ALL containers (3 Postgres + RabbitMQ + MinIO + Redis + Streamlit)? | Cost / Free Tier | Public Preview Link? |
| --- | --- | --- | --- |
| **GitHub Codespaces** *(Recommended)* | **Yes** — `.devcontainer/devcontainer.json` enables Docker-in-Docker and forwards `8501`, `15672`, `9001`, `5433–5435` | 60 core-hrs/month free on personal GitHub accounts | Yes (temporary forwarded port URL; set port `8501` visibility to Public) |
| **Render (`render.yaml`)** | **No** — runs the **Streamlit dashboard + synthetic SQLite demo** only | Free web service (sleeps on inactivity) | Yes (permanent `*.onrender.com` URL) |
| **Streamlit Community Cloud** | **No** — dashboard + SQLite demo only | Free for public repos | Yes (permanent `*.streamlit.app` URL) |

> **Important:** No single free PaaS runs 3 persistent PostgreSQL instances + RabbitMQ + MinIO + Redis + Streamlit 24/7 indefinitely. **GitHub Codespaces** is the best free way to boot the full Docker Compose topology with zero local Docker setup.

### Run on GitHub Codespaces (Full Stack)
1. Push this repo to `https://github.com/JCmamoa/multi-db-ml-platform` (when you are ready).
2. On GitHub, click **Code → Codespaces → Create codespace on main**.
3. Wait for `postCreateCommand` to install deps and run `make demo` (auto-configured in `.devcontainer/devcontainer.json`).
4. In the Codespaces terminal, start all containers:
   ```bash
   docker compose up -d --build
   docker compose ps
   ```
5. Open the **Ports** tab in VS Code/Codespaces, right-click port `8501` → **Port Visibility → Public** to share a live preview URL.

### Run on Render (Public Dashboard Demo Only)
1. Push this repo to GitHub.
2. In Render, choose **New → Blueprint** and select this repository (`render.yaml` is already included).
3. Render builds the synthetic demo (`python -m processing.run_demo`) and serves `dashboard/app.py` at a public `*.onrender.com` URL.

---

## 2. Open and Run in VS Code (Local)

```bash
# Open the repository in VS Code
code /home/work/multi-db-ml-platform
```

Inside the VS Code terminal:
```bash
# 1. Create/activate virtual environment and install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# 2. Run the full end-to-end synthetic demo (3 isolated SQLite DBs)
make demo

# 3. Verify Docker Compose config, lint, and all tests
make ci

# 4. Launch Streamlit dashboard locally (http://localhost:8501)
make dashboard
```

Pre-configured VS Code tasks (`.vscode/tasks.json`) are available via **Terminal → Run Task…**:
- `MDMP: Run Local Demo (3 Isolated SQLite DBs)`
- `MDMP: Launch Streamlit Dashboard`
- `MDMP: Run Full Local CI (compose + ruff + pytest)`
- `MDMP: Start Full Docker Compose Stack`
- `MDMP: Stop Docker Compose Stack`

---

## 3. Production Wiring Status & Remaining Items

| Component | Status | Notes |
| --- | --- | --- |
| **PostgreSQL (`psycopg` v3) adapter** | **Implemented & unit-tested** | `ThreeDBStore` (`processing/storage.py`) supports `STORAGE_BACKEND=postgres` with `translate_sql_for_postgres()`, `ON CONFLICT DO NOTHING`, `NOW()`, `PostgresConnWrapper`, and `infra/sql/001..003` initialization. Verify against live Postgres 16 containers on Docker/Codespaces. |
| **RabbitMQ (`pika`) publisher & DLQ** | **Implemented & unit-tested** | `RabbitMQPublisher` (`processing/integrations.py`) publishes persistent JSON events to `pipeline.events` and routes malformed rows to `pipeline.dlx` → `pipeline.dlq`. |
| **MinIO / S3 (`boto3`) client** | **Implemented & unit-tested** | `ObjectStorageClient` (`processing/integrations.py`) uploads `.xlsx`, Parquet/`csv.gz` snapshots, and sidecar manifests, lists objects, and generates presigned URLs. |
| **Redis (`redis-py`) cache** | **Implemented & unit-tested** | `RedisCacheClient` (`processing/integrations.py`) caches manifests and active-promoted metadata for `dashboard/app.py` with TTL and prefix invalidation. |
| **Live Kaggle / HTTPS connectors** | **Implemented & unit-tested** | `ingestion/connectors.py` + `ingestion/cli.py` provide streaming HTTPS CSV fetch with SHA-256 verification, authenticated Kaggle CLI download with Zip Slip protection, and credential validation. |
| **Live multi-container verification & public URL** | **Needs Docker host / GitHub push** | Run `docker compose up -d --build` in GitHub Codespaces (`.devcontainer/`) or locally to smoke-test live containers and expose a public port `8501` URL. |
