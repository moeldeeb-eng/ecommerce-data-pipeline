# Kafka incremental stream

The original Airflow DAG still runs the file-based incremental path. Kafka adds
a second entry point into the same validation, Pandas transformation, store
loader, warehouse builder and reconciliation checks. It does not replace
PostgreSQL or change the Power BI connection.

```text
Prepared synthetic micro-batch → Kafka → continuous Python consumer
  → Validate → Pandas transform → PostgreSQL store + warehouse
  → Reconcile facts/revenue → commit Kafka offset
```

Each message contains the full compressed batch (manifest, customer, order,
item, payment, and catalog snapshot files). The Kafka key is the project run
ID. This demo uses one partition and one consumer. It streams **micro-batches**,
not individual order events or changes captured from PostgreSQL. The existing
watermark controls the valid event-time window and the Kafka offset tracks
message progress. The existing database batch ledger prevents duplicate
inserts if Kafka delivers a batch again. Kafka and PostgreSQL do not share a
transaction: the consumer can replay after an interruption, including after
the store commits but before warehouse verification succeeds.

## Run in Windows PowerShell

Copy the files in this patch into the repository used by your running store.
Use the original working project folder with its existing `.env`, and keep
PostgreSQL running on its current port. Verify that `store_v1` is already loaded.
Airflow can stay running; do not trigger its incremental or recovery DAG for
the same store while creating or processing the Kafka batch.

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.kafka.txt
docker compose -p ecommerce-stream -f compose.kafka.yaml up -d --wait
docker compose -p ecommerce-stream -f compose.kafka.yaml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic ecommerce.incremental.v1 --partitions 1 --replication-factor 1
```

Terminal A, from the same folder: leave the consumer running.

```powershell
.\.venv\Scripts\python.exe src/orchestration/kafka_stream.py consume
```

Terminal B: use a fresh ID. These commands append synthetic events to your
chosen run. Use a separate loaded test run instead of `store_v1` if you do not
want the dashboard numbers to change.

```powershell
.\.venv\Scripts\python.exe src/generate/generate_incremental_batch.py --run-id store_v1 --batch-id kafka_demo_001 --customers 100 --orders 400 --items 1000
.\.venv\Scripts\python.exe src/orchestration/kafka_stream.py publish --run-id store_v1 --batch-id kafka_demo_001
```

Wait for `offset_committed` in Terminal A before generating another new
batch for the same run. The current generator prepares IDs and dates from the
last committed store state, so two batches prepared before the first is loaded
can conflict. A prepared batch remains immutable. To retry delivery or
demonstrate idempotency, repeat **only** the publish command with the same ID.
Expect `already_loaded`, `already_built`, and a new Kafka offset committed
with zero additional facts. For standard Power BI Import, refresh the report
after the consumer finishes.

Verify the ledger and warehouse for the selected run, from the project used
to start PostgreSQL:

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -c "SELECT batch_id, counts_after, watermark_after FROM store.incremental_batches WHERE run_id = 'store_v1' AND batch_id = 'kafka_demo_001';"
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -c "SELECT COUNT(*) AS fact_rows FROM warehouse.fact_sales WHERE run_id = 'store_v1';"
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_kafka_stream_contract.py" -v
```

The first successful demo adds 1,000 fact rows to the pre-demo count. If
processing fails, inspect the consumer exception and fix the cause before
restarting the same consumer group. The failing offset remains uncommitted;
this version stops on an invalid message and does not have a dead-letter
queue. Payloads are capped at 900,000 compressed bytes, so use small
batches. This broker is a local, single-node development service on loopback.
To stop it, use `docker compose -p ecommerce-stream -f compose.kafka.yaml stop`.
