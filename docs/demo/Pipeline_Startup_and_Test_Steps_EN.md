# E-Commerce Pipeline: Startup and End-to-End Test Steps

Execution instructions only. No Git upload steps or presenter script.

## Before starting

- Use the existing configured Windows submission project, its virtual environment, local configuration, immutable baseline data and Docker volumes.
- Use Terminal A for commands and SQL, Terminal B for consumer logs, and Airflow and Power BI for their UI steps.
- Run one command at a time. Continue only after checking the expected result.
- Each new demo batch adds business data. Replaying the same batch should add zero business rows.
- Do not regenerate the baseline, initialize existing databases or delete volumes during the demonstration.
- This is a runbook based on the project code and recorded evidence. Its expected results must be checked on the project machine; they are not a claim that a new run has already succeeded.


## Step 1 — Open Docker Desktop and the project folder

**Action**

Start Docker Desktop and wait until its engine is running. Open PowerShell Terminal A.

**Command**

```powershell
Set-Location "D:\Courses\Data Engineering\Grad_Project\E-Commerce\Documentation\ecommerce_submission\ecommerce-data-pipeline"
Get-Location
docker version
.\.venv\Scripts\python.exe --version
```

**Expected Result**

The current directory is the submission project folder. Docker displays both Client and Server information. The project virtual environment starts Python successfully.

**Continue When**

Do not continue while Docker reports that it cannot connect to its engine. Use the submission folder throughout this procedure.

## Step 2 — Check the required project files

**Action**

Run the checks in Terminal A.

**Command**

```powershell
Test-Path .\compose.yaml
Test-Path .\compose.airflow.yaml
Test-Path .\compose.kafka.yaml
Test-Path .\compose.consumer.yaml
Test-Path .\airflow\dags\ecommerce_kafka_pipeline.py
Test-Path .\data\raw\synthetic_runs\store_v1\catalog_snapshot.csv
```

**Expected Result**

Every command returns True. The existing baseline snapshot is available.

**Continue When**

Restore missing project files before the demonstration. Do not regenerate store_v1 or replace its immutable snapshot to bypass an error.

## Step 3 — Start PostgreSQL and Airflow

**Action**

Start the prepared stack and inspect its services.

**Command**

```powershell
.\.venv\Scripts\python.exe scripts/airflow_stack.py up
.\.venv\Scripts\python.exe scripts/airflow_stack.py ps
```

**Expected Result**

The project PostgreSQL, Airflow metadata PostgreSQL, API server, scheduler and DAG processor are running. Services with health checks report healthy.

**Continue When**

This procedure uses an already configured project. Build and init are not routine startup commands for this demonstration.

## Step 4 — Check Airflow DAG imports

**Action**

Run the import check after the services are ready.

**Command**

```powershell
.\.venv\Scripts\python.exe scripts/airflow_stack.py import-errors
```

**Expected Result**

No data found appears when there are no DAG import errors. Informational plugin setup messages alone are not import failures.

**Continue When**

If import errors appear, inspect them and fix the affected DAG before triggering a run.

## Step 5 — Start Kafka and the Docker consumer

**Action**

Start both Kafka Compose files together.

**Command**

```powershell
docker compose -p ecommerce-stream -f compose.kafka.yaml -f compose.consumer.yaml up -d --wait
docker compose -p ecommerce-stream -f compose.kafka.yaml -f compose.consumer.yaml ps -a
```

**Expected Result**

kafka and kafka-consumer are running. Kafka reports healthy. The consumer also reports healthy if its current service definition includes a health check.

**Continue When**

Stop any manually started kafka_stream.py consume process in its own terminal. Keep the Docker consumer as the active consumer for the demonstration.

## Step 6 — Verify Kafka connectivity and the topic

**Action**

Test connectivity from inside the Airflow scheduler, then describe the topic.

**Command**

```powershell
docker exec ecommerce-data-pipeline-airflow-scheduler-1 python -c "from confluent_kafka.admin import AdminClient; a=AdminClient({'bootstrap.servers':'kafka:29092'}); m=a.list_topics(timeout=15); print('Topic exists:', 'ecommerce.incremental.v1' in m.topics)"
docker compose -p ecommerce-stream -f compose.kafka.yaml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic ecommerce.incremental.v1
```

**Expected Result**

The first command prints Topic exists: True. The description shows ecommerce.incremental.v1 with one partition and a valid leader and ISR.

**Continue When**

Inside Docker, use kafka:29092. From Windows, use 127.0.0.1:9092. If the topic is missing, create it with the optional command below and repeat this step. Do not delete an existing topic or reset offsets.

**Only if the topic does not exist:**

```powershell
docker compose -p ecommerce-stream -f compose.kafka.yaml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic ecommerce.incremental.v1 --partitions 1 --replication-factor 1
```

## Step 7 — Check mounts and open Airflow

**Action**

Confirm that the scheduler reads the submission folder. Then open the existing Airflow interface.

**Command**

```powershell
docker inspect ecommerce-data-pipeline-airflow-scheduler-1 --format '{{range .Mounts}}{{println .Source "->" .Destination}}{{end}}'
Start-Process "http://localhost:8080"
```

**Expected Result**

The src, sql, data and airflow/dags mounts point to Documentation\ecommerce_submission\ecommerce-data-pipeline. Airflow opens and the project DAGs are visible after sign-in.

**Continue When**

A mount pointing to the old project folder must be corrected before the demo. Use your existing credentials; do not display passwords.

## Step 8 — Inspect the saved Amazon extraction inputs

**Action**

Inspect the frozen catalog and source folders. This step reads existing files.

**Command**

```powershell
Get-Content .\data\reference\catalog_final\catalog_final_summary.json
Get-Content .\data\raw\synthetic_runs\store_v1\catalog_snapshot.csv -TotalCount 3
Get-ChildItem .\data\raw\amazon_batches -Directory | Select-Object -First 5 Name
```

**Expected Result**

The reference summary records 1,638 catalog products: 1,623 included, 4 held and 11 excluded. The snapshot contains product attributes, and saved extraction batch folders are listed.

**Continue When**

Amazon supplies observed product metadata. Customers, orders, payments and sale prices are simulated. This inspection does not scrape Amazon or change the database. Live extraction is an isolated optional test in Step 20.

## Step 9 — Record the initial database counts and watermark

**Action**

Run the queries in Terminal A. Save the output as Baseline A.

**Command**

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT (SELECT COUNT(*) FROM store.products WHERE run_id='store_v1') AS products, (SELECT COUNT(*) FROM store.customers WHERE run_id='store_v1') AS customers, (SELECT COUNT(*) FROM store.orders WHERE run_id='store_v1') AS orders, (SELECT COUNT(*) FROM store.order_items WHERE run_id='store_v1') AS order_items, (SELECT COUNT(*) FROM store.payments WHERE run_id='store_v1') AS payments, COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS warehouse_orders, COALESCE(SUM(realized_net_amount),0) AS realized_revenue_egp FROM warehouse.fact_sales WHERE run_id='store_v1';"
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT last_ordered_at_utc, cumulative_counts FROM store.pipeline_state WHERE run_id='store_v1';"
```

**Expected Result**

store.order_items equals fact_rows, and store.orders equals warehouse_orders in the reconciled state. The query also reports realized item revenue and the committed event-time watermark.

**Continue When**

Use the actual output, not memorized totals. The last recorded state was 103,600 customers, 414,400 orders and 1,036,000 lines, but later demo runs may have increased these values. Resolve an existing source/warehouse mismatch before adding another batch.

## Step 10 — Run the read-only connection and quality DAG

**Action**

In Airflow: open ecommerce_connection_check, select Trigger, set project_run_id to store_v1, and trigger one run. Open that specific run.

**Expected Result**

check_connection, read_source_counts, read_warehouse_counts and verify_counts_and_revenue succeed. The final log reports passed and read_only: true, with reconciled source and warehouse results.

**Continue When**

Wait for this run to finish. This check reads business data and does not load a batch.

## Step 11 — Create fresh demo batch IDs

**Action**

Create two distinct IDs in Terminal A. Keep this terminal open so the variables remain available.

**Command**

```powershell
$demoStamp = Get-Date -Format "yyyyMMdd_HHmmss"
$batchDemoId = "instructor_batch_$demoStamp"
$kafkaBatchId = "instructor_kafka_$demoStamp"
$batchDemoId
$kafkaBatchId
```

**Expected Result**

Two different timestamp-based IDs are printed: one for the direct batch test and one for the Kafka test.

**Continue When**

When entering an ID into the Airflow form, paste its printed value. Do not type the variable name $batchDemoId or $kafkaBatchId into the form.

## Step 12 — Prepare and run the direct batch pipeline

**Action**

Generate a small immutable batch. After generation succeeds, open ecommerce_incremental_pipeline in Airflow. Trigger it with project_run_id = store_v1 and batch_id = the printed value of $batchDemoId.

**Command**

```powershell
.\.venv\Scripts\python.exe src/generate/generate_incremental_batch.py --run-id store_v1 --batch-id "$batchDemoId" --customers 100 --orders 400 --items 1000
$batchDemoId
```

**Expected Result**

Generation reports passed and database_modified: false. After the DAG runs, extract, validate, transform, load and quality_check all succeed. Compared with Baseline A: customers +100, orders +400, order_items +1000, payments +400, fact_rows +1000 and warehouse_orders +400.

**Continue When**

Rerun the Step 9 counts query after quality_check succeeds. Do not prepare the Kafka batch until this direct batch is fully processed. Pre-generation fixes the demo size; the incremental generator defaults to a larger batch if you leave generation to the direct DAG.

## Step 13 — Watch the Docker consumer logs

**Action**

Open PowerShell Terminal B in the same project folder and keep log following active.

**Command**

```powershell
Set-Location "D:\Courses\Data Engineering\Grad_Project\E-Commerce\Documentation\ecommerce_submission\ecommerce-data-pipeline"
docker compose -p ecommerce-stream -f compose.kafka.yaml -f compose.consumer.yaml logs --since 2m --tail 100 -f kafka-consumer
```

**Expected Result**

The terminal follows consumer output. Listening by itself is normal before a new message arrives.

**Continue When**

Keep Terminal A for generation and SQL. Ctrl+C in this log-follow command stops viewing logs; it does not stop the Docker consumer service.

## Step 14 — Record a new baseline and verify the Kafka ID

**Action**

In Terminal A, record Baseline B after the direct batch completes. Check that the Kafka ID is unused.

**Command**

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT (SELECT COUNT(*) FROM store.products WHERE run_id='store_v1') AS products, (SELECT COUNT(*) FROM store.customers WHERE run_id='store_v1') AS customers, (SELECT COUNT(*) FROM store.orders WHERE run_id='store_v1') AS orders, (SELECT COUNT(*) FROM store.order_items WHERE run_id='store_v1') AS order_items, (SELECT COUNT(*) FROM store.payments WHERE run_id='store_v1') AS payments, COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS warehouse_orders, COALESCE(SUM(realized_net_amount),0) AS realized_revenue_egp FROM warehouse.fact_sales WHERE run_id='store_v1';"
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT batch_id FROM store.incremental_batches WHERE run_id='store_v1' AND batch_id='$kafkaBatchId';"
Test-Path ".\data\raw\incremental_runs\store_v1\$kafkaBatchId"
$kafkaBatchId
```

**Expected Result**

The ledger query for this Kafka ID returns 0 rows. Test-Path returns False. Baseline B includes the direct batch already processed in Step 12.

**Continue When**

If the ID or local folder already exists, choose a fresh ID and check again. Measure Kafka additions against Baseline B, not against the earlier Baseline A.

## Step 15 — Prepare and trigger the Kafka batch

**Action**

Generate the small batch in Terminal A. Then open ecommerce_kafka_pipeline in Airflow and trigger once with project_run_id = store_v1 and batch_id = the printed $kafkaBatchId value.

**Command**

```powershell
.\.venv\Scripts\python.exe src/generate/generate_incremental_batch.py --run-id store_v1 --batch-id "$kafkaBatchId" --customers 100 --orders 400 --items 1000
$kafkaBatchId
```

**Expected Result**

The generator reports passed and database_modified: false. Airflow runs prepare_batch and publish_to_kafka. The prepared files are reused without regeneration. Both publishing tasks succeed.

**Continue When**

The current Kafka DAG accepts project_run_id and batch_id. Its default generated batch is also 100/400/1000. Do not change the prepared files, seed or identity after preparation. A green publishing DAG alone does not prove database processing.

## Step 16 — Wait for the consumer to complete processing

**Action**

Watch Terminal B until the output for this exact batch reaches offset_committed.

**Expected Result**

Validation passes, Pandas fact candidates are prepared, source loading and warehouse building succeed, and quality checks pass. New rows include customers 100, orders 400, order_items 1000, payments 400 and fact_sales 1000. Invalid counts are zero, revenue_reconciled is true, and the final record contains the correct batch ID with status offset_committed.

**Continue When**

Do not expect a fixed offset number. Source loading and warehouse building use separate transactions. If processing fails between them, diagnose and resume the same batch instead of generating another identity.

## Step 17 — Verify Kafka additions and replay the same batch

**Action**

In Terminal A, compare current totals with Baseline B and inspect the ledger. Then republish the exact same batch and wait for its new offset to be committed before checking totals again.

**Command**

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT (SELECT COUNT(*) FROM store.products WHERE run_id='store_v1') AS products, (SELECT COUNT(*) FROM store.customers WHERE run_id='store_v1') AS customers, (SELECT COUNT(*) FROM store.orders WHERE run_id='store_v1') AS orders, (SELECT COUNT(*) FROM store.order_items WHERE run_id='store_v1') AS order_items, (SELECT COUNT(*) FROM store.payments WHERE run_id='store_v1') AS payments, COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS warehouse_orders, COALESCE(SUM(realized_net_amount),0) AS realized_revenue_egp FROM warehouse.fact_sales WHERE run_id='store_v1';"
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -x -c "SELECT batch_id, counts_before, counts_after, watermark_before, watermark_after FROM store.incremental_batches WHERE run_id='store_v1' AND batch_id='$kafkaBatchId';"
.\.venv\Scripts\python.exe src/orchestration/kafka_stream.py publish --run-id store_v1 --batch-id "$kafkaBatchId"
```

**Expected Result**

First load: +100 customers, +400 orders, +1000 lines and +400 payments, with one ledger row. Replay: source status already_loaded, warehouse status already_built, every rows_added value zero, and a new committed Kafka offset. Totals and the watermark remain unchanged by replay.

**Continue When**

After the replay offset is committed, rerun the Step 9 counts query. Do not run the generator or choose a new batch ID for the replay. One new batch and its replay must have the same identity and content.

## Step 18 — Run the recovery DAG and offline tests

**Action**

Keep all writers idle. In Airflow, trigger ecommerce_recovery_check with project_run_id = store_v1. After the recovery run finishes, execute the test command in Terminal A.

**Command**

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_*.py" -v
```

**Expected Result**

Recovery: snapshot_before succeeds; fail_once_then_retry is Up For Retry on attempt one and succeeds on attempt two after the configured delay; verify_recovery reports successful_attempt: 2, business_state_unchanged: true and verification_read_only: true. Offline tests finish with OK. The earlier recorded run contained 12 tests; use the count and timing actually printed now.

**Continue When**

Capture both the retry state and final success. Recovery is a read-only task retry test, not a reload or Kafka crash test. Offline tests do not replace the live integration checks.

## Step 19 — Refresh Power BI and test filters

**Action**

Open the existing PBIX. Clear unintended filters, select store_v1 if needed, and run Home > Refresh. Extend the Date slicer to include the latest loaded order date. Inspect Overview, the other implemented pages, and Model view.

**Command**

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT (SELECT MAX(ordered_at_utc) FROM store.orders WHERE run_id='store_v1') AS latest_order_utc, COUNT(DISTINCT order_id) AS completed_orders, SUM(realized_quantity) AS realized_units, SUM(realized_net_amount) AS realized_item_revenue_egp FROM warehouse.fact_sales WHERE run_id='store_v1' AND order_status='completed';"
```

**Expected Result**

The refreshed cards are consistent with SQL under the same filters and display rounding. Selecting Headsets changes the affected visuals; selecting a date range updates them again. The model retains one fact row per order line with dimension-to-fact filter propagation.

**Continue When**

Return filters to All after testing. Completed order counts differ from all orders. Purchasing customers may differ from registered customers. The fixed October 30 date in older screenshots may exclude newly generated batches. For exact decimal reconciliation, display measures without abbreviated units.

## Step 20 — Optionally test live Amazon extraction in isolation

**Action**

Run this only if you want to demonstrate collection itself. It is independent of the frozen store_v1 catalog. After a successful collection, copy the printed batch ID to clean that isolated batch.

**Command**

```powershell
.\.venv\Scripts\python.exe src/extract/collect_amazon_batch.py --query "computer mouse" --pages 1
$extractBatchId = Read-Host "Paste the completed Amazon batch ID"
.\.venv\Scripts\python.exe src/transform/clean_products.py --batch-id "$extractBatchId"
```

**Expected Result**

A visible Chrome window opens. Successful collection prints a product count and a new Batch CSV path with manifest status complete. Cleaning writes processed and rejected CSVs and a quality report where input_rows = clean_rows + rejected_rows. Collection and cleaning do not load this batch into the business database.

**Continue When**

Only run cleaning after collection succeeds. On a verification page, HTTP failure or empty result, stop and inspect saved evidence. Do not bypass verification, replace the baseline snapshot or load the new catalog into store_v1 during this demo.

## Step 21 — Perform the final health and reconciliation checks

**Action**

Rerun the counts query, inspect services, and optionally trigger ecommerce_connection_check again after every write is complete.

**Command**

```powershell
docker compose exec -T postgres psql -U ecommerce_user -d ecommerce -v ON_ERROR_STOP=1 -c "SELECT (SELECT COUNT(*) FROM store.products WHERE run_id='store_v1') AS products, (SELECT COUNT(*) FROM store.customers WHERE run_id='store_v1') AS customers, (SELECT COUNT(*) FROM store.orders WHERE run_id='store_v1') AS orders, (SELECT COUNT(*) FROM store.order_items WHERE run_id='store_v1') AS order_items, (SELECT COUNT(*) FROM store.payments WHERE run_id='store_v1') AS payments, COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS warehouse_orders, COALESCE(SUM(realized_net_amount),0) AS realized_revenue_egp FROM warehouse.fact_sales WHERE run_id='store_v1';"
docker compose -p ecommerce-stream -f compose.kafka.yaml -f compose.consumer.yaml ps -a
.\.venv\Scripts\python.exe scripts/airflow_stack.py ps
```

**Expected Result**

Services remain running. The final read-only quality run passes. Source and warehouse counts reconcile, and Power BI shows the refreshed state.

**Continue When**

Leave services running if the project must remain available. You may stop log following with Ctrl+C. Do not run down -v, delete containers or reset the database. Preserve screenshots of the successful runs and their actual totals.

## Completion checklist

- [ ] Docker, PostgreSQL, Airflow, Kafka and the consumer are running.
- [ ] DAG imports and Kafka connectivity passed.
- [ ] The read-only source/warehouse check passed.
- [ ] The direct batch completed and its row additions matched its size.
- [ ] The Kafka batch completed through quality verification and offset commit.
- [ ] Replaying that exact batch added zero business rows.
- [ ] The recovery task succeeded on its second attempt without business writes.
- [ ] Offline tests passed.
- [ ] Power BI refreshed and filter interactions worked.
- [ ] Optional isolated extraction was either completed or explicitly skipped.
- [ ] Final source and warehouse results reconcile, with services left running.

## If a step fails

Inspect the relevant traceback or service logs and keep the original batch identity and files intact. Do not generate another batch to hide a failure. If the source committed but the warehouse did not, fix the cause and resume the same batch. For a slow consumer, check the Docker service and any competing manual consumer before publishing again. For a stale dashboard, wait for processing, refresh, and check run, category and date filters.
