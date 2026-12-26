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

## 3. Honest Checklist: What Is Still Missing for Production

| Gap | Current State | What Needs to Be Added |
| --- | --- | --- |
| **PostgreSQL runtime driver wiring** | `infra/sql/001..003` DDL, partitions, triggers, and `pg_isready` healthchecks are ready; Python workers currently execute against 3 isolated SQLite files (`ThreeDBStore`) for guaranteed zero-infra reliability. | Add a `psycopg` adapter in `processing/storage.py` (translating `?` → `%s` and SQLite trigger/date functions) and verify live against Postgres 16 containers. |
| **RabbitMQ live client** | Broker, `pipeline.dlx`, and `pipeline.dlq` are configured in `infra/rabbitmq/definitions.json`. | Add a `pika` publisher/consumer in `ingestion/` and `exporters/` (currently DLQ events write to `raw_dlq_events` + JSONL). |
| **MinIO S3 live client** | MinIO container + `minio_init` bucket creation are configured. | Add a `boto3` S3 uploader in `exporters/` and `ml/` (currently artifacts save to `runtime_data/`). |
| **Redis live caching** | Redis container with AOF persistence is configured. | Add `redis-py` session/query caching in `dashboard/app.py`. |
| **Live Kaggle / IBM source downloads** | Deterministic synthetic fixtures (`ingestion/make_fixtures.py`) mimic Kaggle, IBM, and open-gov schemas. | Add authenticated `kaggle` CLI/API and HTTPS connectors under `ingestion/` behind `.env` credentials. |
| **Public live URL** | Configs included (`.devcontainer/`, `render.yaml`). | Push to GitHub and launch Codespaces or connect Render/Streamlit Cloud to generate your live URL. |
