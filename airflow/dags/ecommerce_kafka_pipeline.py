from datetime import datetime, timedelta, timezone
from pathlib import Path
import subprocess
import sys
import hashlib

from airflow.sdk import DAG, Param, task, get_current_context

ROOT = Path("/opt/project")

with DAG(
    dag_id="ecommerce_kafka_pipeline",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "execution_timeout": timedelta(minutes=10),
    },
    params={
        "project_run_id": Param(
            "store_v1",
            type="string",
            pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$",
        ),
        "batch_id": Param(
            "kafka_airflow_001",
            type="string",
            pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$",
        ),
    },
    tags=["ecommerce", "kafka", "synthetic-transactions"],
) as dag:

    @task
    def prepare_batch():
        params = get_current_context()["params"]
        run_id = params["project_run_id"]
        batch_id = params["batch_id"]
        seed = int(
    hashlib.sha256(
        f"{run_id}:{batch_id}".encode("utf-8")
    ).hexdigest()[:8],
    16,
)
        folder = (
            ROOT / "data/raw/incremental_runs"
            / run_id / batch_id
        )

        if not folder.exists():
            subprocess.run(
                [
                    sys.executable,
                    str(ROOT / "src/generate/generate_incremental_batch.py"),
                    "--run-id", run_id,
                    "--batch-id", batch_id,
                    "--customers", "100",
                    "--orders", "400",
                    "--items", "1000",
                    "--seed", str(seed),
                ],
                cwd=ROOT,
                check=True,
            )

        return {"run_id": run_id, "batch_id": batch_id}

    @task
    def publish_to_kafka(batch):
        subprocess.run(
            [
                sys.executable,
                str(ROOT / "src/orchestration/kafka_stream.py"),
                "--broker", "kafka:29092",
                "publish",
                "--run-id", batch["run_id"],
                "--batch-id", batch["batch_id"],
            ],
            cwd=ROOT,
            check=True,
        )

    publish_to_kafka(prepare_batch())