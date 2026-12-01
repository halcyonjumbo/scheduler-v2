# scheduler-v2

Airflow 3 (CeleryExecutor) running on Docker Compose: api-server (UI),
scheduler, dag-processor, Celery workers, Redis and a local Postgres 16
metadata DB. Everything needed to run it on a new host is in this repo;
host-specific values and secrets live in a gitignored `.env`.

```
.
├── dags/                 # your DAGs (mounted into every Airflow container)
├── plugins/              # Airflow plugins (mounted)
├── config/               # generated airflow.cfg (gitignored)
├── logs/                 # task logs (gitignored)
├── requirements.txt      # extra pip packages, baked into the image
├── Dockerfile            # apache/airflow + requirements.txt
├── docker-compose.yaml
├── .env.example          # template for .env
└── scripts/init-env.sh   # creates .env with generated secrets
```

## Deploy on a host

Requirements: Docker Engine with the compose plugin, Python 3 (used only by
`init-env.sh`), at least 2 vCPU / 4 GB RAM.

```bash
git clone <repo-url> scheduler-v2 && cd scheduler-v2
scripts/init-env.sh                 # or: scripts/init-env.sh 172.20.5.170
docker compose build
docker compose up -d
docker compose ps                   # wait until everything is (healthy)
```

`init-env.sh` prints the UI URL and the `admin` password. The password is also
stored in `.env` (`_AIRFLOW_WWW_USER_PASSWORD`).

Moving without git: `git archive --format=zip -o scheduler-v2.zip HEAD`
gives a zip with no `.env`, logs or other local state. Copy it over, unzip, and
follow the steps above.

> Keep `.env` per host. The Fernet key encrypts connection passwords in the
> metadata DB, so regenerating it on an existing install makes stored
> connections unreadable.

## Local development

For IDE import resolution (and parsing DAGs locally), create the venv once:

```bash
python3.12 -m venv .venv --prompt scheduler-v2
.venv/bin/pip install -r requirements-dev.txt \
  -c https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt
```

Keep the Airflow version in `requirements-dev.txt` and the constraints URL in
sync with `AIRFLOW_IMAGE_NAME`.

## Adding DAGs

1. Put the DAG file in `dags/` (subfolders are fine).
2. If it needs extra Python packages, add them (pinned) to `requirements.txt`,
   then `docker compose build && docker compose up -d`.
3. On the host, `git pull`. New or changed DAG files are picked up by the
   dag-processor within ~2 minutes without a restart.
4. New DAGs start **paused**. Unpause them in the UI.

Airflow 3 differences from Airflow 2 DAGs:

- Import authoring APIs from `airflow.sdk` (`DAG`, `dag`, `task`, `Variable`,
  `TaskGroup`, ...). Operators come from providers, e.g.
  `airflow.providers.standard.operators.python.PythonOperator`.
- `execution_date` is removed; use `logical_date` / `data_interval_start`.
- Tasks can't open sessions to the Airflow metadata DB directly. Use the
  Task SDK, e.g. `Variable.get`, connections and XCom.

If the same DAG also exists on another Airflow server, pause it there, or it
will run twice.

## Capacity tuning

All of these are set in `.env` and applied with `docker compose up -d`:

| Variable | Default | Meaning |
|---|---|---|
| `AIRFLOW_WORKER_REPLICAS` | 2 | Number of Celery worker containers |
| `AIRFLOW__CELERY__WORKER_CONCURRENCY` | 3 | Tasks per worker at once |
| `AIRFLOW__CORE__PARALLELISM` | 6 | Max running tasks overall; keep = replicas × concurrency |
| `AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG` | 6 | Max running tasks per DAG |
| `AIRFLOW_WORKER_MEM_LIMIT` | 1g | RAM cap per worker container |
| `AIRFLOW_HOST_PORT` | 8090 | UI port on the host |

Rough sizing: each worker with concurrency 3 needs ~0.5–1 GB, and the control
plane (api-server, scheduler, dag-processor, Postgres, Redis) ~1.2 GB. On a
4 GB host, stay at 2 × 3.

## Optional services

```bash
docker compose --profile triggerer up -d   # needed for deferrable operators/sensors
docker compose --profile flower up -d      # Celery monitoring UI on FLOWER_HOST_PORT (5556)
```

## Day-to-day commands

```bash
docker compose ps
docker compose logs -f airflow-scheduler
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags trigger <dag_id>
docker compose down          # stop (keeps the Postgres volume)
docker compose down -v       # stop and DELETE the metadata DB
```

Upgrading Airflow: change `AIRFLOW_IMAGE_NAME` in `.env`, then
`docker compose build && docker compose up -d`. `airflow-init` runs the DB
migration automatically.
