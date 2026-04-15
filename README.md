# Xybernetex Tick Ingestor

Continuously polls OVH Object Storage for new worker tick JSON files and ingests them into PostgreSQL for analytics and observability.

## Setup

```bash
python3.11 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # fill in credentials
```

## Run Migration

Run once against the main Xybernetex Postgres database:

```bash
psql $DATABASE_URL -f migration.sql
# or via python if no psql client:
python3 -c "
import asyncio, asyncpg, os
from dotenv import load_dotenv
load_dotenv()
async def main():
    conn = await asyncpg.connect(os.environ['DATABASE_URL'])
    sql = open('migration.sql').read()
    await conn.execute(sql)
    await conn.close()
    print('Migration complete.')
asyncio.run(main())
"
```

## Run

```bash
python tick_ingestor.py
```

## Tables

| Table | Purpose |
|---|---|
| `tick_logs` | One row per step tick — full RL telemetry, LLM prompt/response, state signals |
| `tick_artifacts` | One row per step where an artifact was produced |
| `tick_ingest_log` | Tracks every S3 key processed — prevents double-ingestion |

## Deploy

SFTP to `/opt/xybernetex/tick-ingestor` on its own box. Install the systemd unit from the deploy repo.
