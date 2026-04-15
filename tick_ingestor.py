"""
tick_ingestor.py — Xybernetex Tick Ingestor

Continuously polls OVH Object Storage for new tick JSON files,
parses them, and inserts into PostgreSQL tick_logs / tick_artifacts tables.

Tables:
  tick_logs        — one row per step tick (full telemetry)
  tick_artifacts   — one row per step where an artifact was produced
  tick_ingest_log  — tracks every s3_key processed (prevents double-ingestion)
"""

import asyncio
import json
import logging
import os
import sys
from datetime import datetime, timezone

import asyncpg
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("tick_ingestor")

# ── Config ────────────────────────────────────────────────────────────────────

DATABASE_URL   = os.environ["DATABASE_URL"]
S3_ENDPOINT    = os.environ["S3_ENDPOINT"]
S3_ACCESS_KEY  = os.environ["S3_ACCESS_KEY"]
S3_SECRET_KEY  = os.environ["S3_SECRET_KEY"]
S3_BUCKET      = os.environ.get("S3_BUCKET", "xybernetex-runs")
S3_REGION      = os.environ.get("S3_REGION", "us-east-1")
POLL_INTERVAL  = int(os.environ.get("POLL_INTERVAL_SECONDS", "30"))

# ── S3 client ─────────────────────────────────────────────────────────────────

def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
    )

# ── Database helpers ──────────────────────────────────────────────────────────

async def get_user_id(conn, run_id: str):
    """Look up user_id via run_id → agent_runs → agents."""
    row = await conn.fetchrow(
        """
        SELECT a.user_id
        FROM agent_runs ar
        JOIN agents a ON a.id = ar.agent_id
        WHERE ar.run_id = $1
        LIMIT 1
        """,
        run_id,
    )
    return str(row["user_id"]) if row else None


async def already_ingested(conn, s3_key: str) -> bool:
    row = await conn.fetchrow(
        "SELECT 1 FROM tick_ingest_log WHERE s3_key = $1", s3_key
    )
    return row is not None


async def mark_ingested(conn, s3_key: str, status: str = "ok", error: str = None):
    await conn.execute(
        """
        INSERT INTO tick_ingest_log (s3_key, status, error_message, ingested_at)
        VALUES ($1, $2, $3, now())
        ON CONFLICT (s3_key) DO NOTHING
        """,
        s3_key, status, error,
    )


async def insert_tick_log(conn, s3_key: str, run_id: str, user_id, data: dict):
    action    = data.get("action", {})
    reward    = data.get("reward", {})
    llm       = data.get("llm", {})
    exec_res  = data.get("exec_result", {})
    aspects   = data.get("aspects", {})

    state_vector = data.get("state_vector")

    await conn.execute(
        """
        INSERT INTO tick_logs (
            s3_key, run_id, user_id, step, tick_timestamp,
            action_index, action_name,
            state_signals, state_vector, logits,
            reward_step, reward_cumulative, reward_label,
            done,
            llm_prompt, llm_response,
            cognitive_stream,
            aspects_before, aspects_after,
            exec_success, exec_returncode, exec_stdout, exec_stderr,
            tick_type, ingested_at
        ) VALUES (
            $1, $2, $3, $4, $5,
            $6, $7,
            $8, $9, $10,
            $11, $12, $13,
            $14,
            $15, $16,
            $17,
            $18, $19,
            $20, $21, $22, $23,
            $24, now()
        )
        ON CONFLICT (run_id, step) DO NOTHING
        """,
        s3_key,
        run_id,
        user_id,
        data.get("step"),
        _parse_ts(data.get("timestamp")),
        action.get("index"),
        action.get("name"),
        json.dumps(data.get("state_signals", {})),
        json.dumps(state_vector) if state_vector is not None else None,
        json.dumps(data.get("logits", [])),
        reward.get("step"),
        reward.get("cumulative"),
        reward.get("label"),
        data.get("done", False),
        llm.get("prompt"),
        llm.get("response"),
        json.dumps(data.get("cognitive_stream", [])),
        json.dumps(aspects.get("before", [])),
        json.dumps(aspects.get("after", [])),
        exec_res.get("success", False),
        exec_res.get("returncode"),
        exec_res.get("stdout", ""),
        exec_res.get("stderr", ""),
        data.get("tick_type", "step"),
    )


async def insert_tick_artifact(conn, s3_key: str, run_id: str, user_id, data: dict):
    artifact = data.get("artifact", {})
    if not artifact.get("type"):
        return  # no artifact this step

    await conn.execute(
        """
        INSERT INTO tick_artifacts (
            s3_key, run_id, user_id, step, tick_timestamp,
            artifact_type, artifact_title, content_preview, file_path,
            ingested_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, now())
        ON CONFLICT (run_id, step) DO NOTHING
        """,
        s3_key,
        run_id,
        user_id,
        data.get("step"),
        _parse_ts(data.get("timestamp")),
        artifact.get("type"),
        artifact.get("title"),
        artifact.get("content_preview"),
        artifact.get("file_path"),
    )


async def insert_summary(conn, s3_key: str, run_id: str, user_id, data: dict):
    """Store summary tick as a tick_log row with tick_type='summary'."""
    await conn.execute(
        """
        INSERT INTO tick_logs (
            s3_key, run_id, user_id, step, tick_timestamp,
            action_index, action_name,
            state_signals, logits,
            reward_step, reward_cumulative, reward_label,
            done, llm_prompt, llm_response,
            cognitive_stream, aspects_before, aspects_after,
            exec_success, exec_returncode, exec_stdout, exec_stderr,
            tick_type, ingested_at
        ) VALUES (
            $1, $2, $3, NULL, now(),
            NULL, NULL,
            '{}', '[]',
            NULL, NULL, NULL,
            NULL, NULL, NULL,
            '[]', '[]', '[]',
            NULL, NULL, NULL, NULL,
            'summary', now()
        )
        ON CONFLICT DO NOTHING
        """,
        s3_key, run_id, user_id,
    )


# ── Processing ────────────────────────────────────────────────────────────────

def _parse_ts(ts_str):
    if not ts_str:
        return None
    try:
        return datetime.fromisoformat(ts_str)
    except Exception:
        return None


async def process_key(conn, s3, s3_key: str):
    if not s3_key.endswith(".json"):
        return

    if await already_ingested(conn, s3_key):
        return

    log.info(f"Ingesting {s3_key}")

    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=s3_key)
        data = json.loads(obj["Body"].read())
    except ClientError as e:
        log.error(f"S3 fetch failed for {s3_key}: {e}")
        await mark_ingested(conn, s3_key, status="error", error=str(e))
        return
    except json.JSONDecodeError as e:
        log.error(f"JSON parse failed for {s3_key}: {e}")
        await mark_ingested(conn, s3_key, status="error", error=str(e))
        return

    run_id    = data.get("run_id", "")
    tick_type = data.get("tick_type", "step")
    user_id   = await get_user_id(conn, run_id)

    if user_id is None:
        log.warning(f"No user_id found for run_id={run_id} — storing with null user_id")

    try:
        async with conn.transaction():
            if tick_type == "summary":
                await insert_summary(conn, s3_key, run_id, user_id, data)
            else:
                await insert_tick_log(conn, s3_key, run_id, user_id, data)
                await insert_tick_artifact(conn, s3_key, run_id, user_id, data)

            await mark_ingested(conn, s3_key, status="ok")

        log.info(f"  ✓ {s3_key} (run={run_id}, user={user_id}, type={tick_type})")

    except Exception as e:
        log.error(f"DB insert failed for {s3_key}: {e}")
        await mark_ingested(conn, s3_key, status="error", error=str(e))


async def poll_once(pool, s3):
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=S3_BUCKET)

    async with pool.acquire() as conn:
        for page in pages:
            for obj in page.get("Contents", []):
                await process_key(conn, s3, obj["Key"])


# ── Main loop ─────────────────────────────────────────────────────────────────

async def main():
    log.info("Tick ingestor starting...")
    log.info(f"Bucket: {S3_BUCKET} | Poll interval: {POLL_INTERVAL}s")

    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    s3   = make_s3_client()

    log.info("Connected to database and S3.")

    while True:
        try:
            await poll_once(pool, s3)
        except Exception as e:
            log.error(f"Poll error: {e}")

        await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    asyncio.run(main())
