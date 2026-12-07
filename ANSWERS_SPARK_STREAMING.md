# Answers — Introduction to Spark Streaming (Ole Drenth)

Every number below was measured on the real setup: Kafka 3.9.0 (KRaft) and a Spark 3.5.3 standalone
cluster (1 master, 1 worker with 2 cores), all in Docker. The raw output is in [`results/`](results).
The topic `transactions` has **3 partitions** and the producer uses `user_id` as the key.

## Code

| File | What it does |
|---|---|
| [`spark_kafka_stream.py`](spark_kafka_stream.py) | The Spark app. All 10 TODOs are filled in and marked in the code. `--mode schema/raw/parsed/filter` and `--sink console/memory/file` cover Tasks 2–6. |
| [`utils/schema.py`](utils/schema.py) | Turns a CSV row into a JSON event, plus the matching Spark `StructType`. |
| [`kafka/producer.py`](kafka/producer.py) | Replays `data/transactions.csv` into Kafka as JSON. `--delay` controls the event rate. |
| [`kafka/consumer.py`](kafka/consumer.py) | A plain Kafka consumer for debugging. It prints partition@offset, key and value. |
| [`docker-compose.yml`](docker-compose.yml), [`Dockerfile`](Dockerfile) | Kafka + Spark master + Spark worker. The Kafka connector jars are built into the image. |
| [`scripts/`](scripts) | `spark.sh` (spark-submit to the cluster), `lab.sh` (Python in a container), `experiment_live.sh` (Spark + producer running at the same time), `local.sh` / `local_setup.sh` (local .venv) |

The pipeline in short ([`spark_kafka_stream.py`](spark_kafka_stream.py)):

```python
raw = spark.readStream.format("kafka").options(**{"kafka.bootstrap.servers": ..., "subscribe": "transactions",
                                                  "startingOffsets": "earliest"}).load()          # TODO 3/4
as_strings = raw.select(col("key").cast("string"), col("value").cast("string"), "partition", "offset")  # TODO 6
parsed = as_strings.select(from_json("value", spark_schema()).alias("e"), ...).select("e.*", ...)       # TODO 7
result = parsed.where(col("amount") > 300)                                                              # TODO 7 (Task 5)
query = result.writeStream.format("console" | "memory" | "json").trigger(processingTime="5 seconds").start()  # TODO 8
query.awaitTermination(...)  ->  query.stop(); spark.stop()                                             # TODO 9/10
```

A `StreamingQueryListener` prints one `[listener] batch=N inputRows=...` line for each micro-batch.
That makes the micro-batch model visible in every log.

---

## Task 1 — Start Kafka and Spark  → [`results/task1_setup.txt`](results/task1_setup.txt)

- `docker compose ps` shows 3 healthy containers: `kafka` (port 9092), `spark-master` (ports 8080/7077/4040)
  and `spark-worker` (port 8081).
- The Spark master's `/json/` endpoint reports `"status": "ALIVE"`, `"aliveworkers": 1`, 2 cores and 1024 MB.
- Kafka reports version 3.9.0, and `kafka-topics --describe` shows 3 partitions for `transactions`.
- **Two separate systems:** each runs in its own container with its own JVM (`docker top` shows one `java`
  process in each), its own ports and its own UI. Kafka stores data and Spark computes. The only thing
  that links them is the network address `kafka:19092`, which Spark's Kafka connector uses.

Before Spark ran, I checked the Kafka side by itself
([`producer_initial_load.txt`](results/producer_initial_load.txt), [`consumer_debug.txt`](results/consumer_debug.txt)).
200 events went in, and 200 came back out spread over the partitions as **108 / 12 / 80**. That split is
uneven because 11 user keys are hashed into 3 partitions.

## Task 2 — Create a Spark Streaming application  → [`results/task2_3_schema.txt`](results/task2_3_schema.txt)

The `SparkSession` is created the same way as in batch Spark. The difference is that the source is opened
with **`spark.readStream`** instead of `spark.read`. Observed differences:

- `raw.isStreaming = True` for the streaming DataFrame. The same topic read with `spark.read` gives `isStreaming=False`.
- A batch action on the streaming DataFrame fails:
  `AnalysisException: Queries with streaming sources must be executed with writeStream.start();`
  A streaming DataFrame is a *plan* for an unbounded table. Nothing runs until you start a query with a sink.
- The batch read of the same topic simply returns `count=200` and ends. The streaming query keeps running
  and waits for new data. It only stops if we stop it (`--run-seconds`) or if we use `trigger(availableNow=True)`,
  which processes what is there now and then stops.
- A streaming app needs extra parts that a batch job does not have: a trigger, a sink, a checkpoint and a
  loop that keeps the driver alive (`awaitTermination`). It also needs a clean `query.stop()` / `spark.stop()`
  on shutdown (TODO 9/10, which also handles SIGTERM and Ctrl-C).

## Task 3 — Read data from Kafka  → [`results/task2_3_schema.txt`](results/task2_3_schema.txt)

`printSchema()` on the streaming DataFrame:

```
 |-- key: binary          |-- topic: string       |-- offset: long
 |-- value: binary        |-- partition: integer  |-- timestamp: timestamp
                                                  |-- timestampType: integer
```

As the README predicted, `key` and `value` are **binary**. Shown raw, the key `102` is `[31 30 32]`, which is
just the ASCII bytes. The value is `[7B 22 74 72 ...]`, which is `{"tr...`. Kafka stores bytes and has no idea
that the payload is JSON. The schema is fixed by the Kafka source, so it is the same for every topic.

## Task 4 — Parse and inspect the stream  → [`task4a_raw_strings.txt`](results/task4a_raw_strings.txt), [`task4b_parsed.txt`](results/task4b_parsed.txt)

- **4a:** `cast("string")` on key/value gives readable rows, for example
  `102 | {"transaction_id":6,"user_id":102,"amount":474.14,...} | partition 0 | offset 0`.
  With `maxOffsetsPerTrigger=50` the 200-message backlog was read as **4 micro-batches of exactly 50 rows**.
  Spark split each batch across partitions in proportion to how much was waiting in each one.
  Batch 0 ended at offsets `{0:27, 1:3, 2:20}` and batch 3 at `{0:108, 1:12, 2:80}`.
- **4b:** `from_json(value, schema)` turns each message into typed columns: `transaction_id int`, `user_id int`,
  `amount double`, `event_time timestamp`. With a cap of 100 rows per batch, it took 2 batches of 100.
- Rows inside a batch come out **grouped by partition**, not in CSV order (partition 0 first: transaction_id 6, 8, 10, 12, …).
  Kafka only guarantees order inside a single partition.
- **First insight confirmed:** once the value is parsed, the DataFrame is just
  `transaction_id, user_id, amount, ...`. Every operation after that (`select`, `where`, `withColumn`) is plain
  DataFrame code, and none of it mentions Kafka.
- The first batch is always the slowest. `triggerExecution` was about 3.5 s for batch 0 and 160–230 ms for
  later batches. This is the startup cost (connecting to Kafka, starting executor tasks), paid once.

## Task 5 — Filter the stream  → [`results/task5_filter.txt`](results/task5_filter.txt)

To check correctness, I computed the expected results from the CSV with `awk` and compared them with Spark's output:

| Filter | Expected (awk) | Spark output |
|---|---|---|
| `amount > 300` (JSON parsed first) | 89 rows | **89 rows** |
| `amount > 300 AND user_id = 108` | 7 rows | **7 rows** (transaction_id 15, 16, 86, 87, 96, 175, 187) |
| keyword: raw `value` contains `"user_id":105` (no parsing) | 29 rows | **29 rows** |

- The filters are ordinary DataFrame code: `parsed.where(col("amount") > 300)` and `col("value").contains(...)`.
  This is the same code you would write for a batch job, which shows that **transformations are identical in
  streaming and batch**.
- The listener reports `inputRows=200` even when only 89 rows are written. The progress metrics count rows
  *read from the source*, not rows that pass the filter. The filter runs inside each micro-batch, on the executors.
- The keyword filter works without a schema, but it is fragile: `"user_id": 105` with a space would not match.
  Parsing first and then filtering on typed columns is more robust.

## Task 6 — Write streaming results

In all live experiments the query starts at the **latest** offset. The producer then sends 200 events about
0.1 s apart (≈ 9 events/s, 22–23 s in total) **while the query is running** (`scripts/experiment_live.sh`).

### Console sink, trigger every 5 s  → [`task6a_console_trigger5s.txt`](results/task6a_console_trigger5s.txt)

```
batch=0 inputRows=0      (query starts, nothing new yet)
batch=1 inputRows=44
batch=2 inputRows=46
batch=3 inputRows=45
batch=4 inputRows=45
batch=5 inputRows=20     -> 44+46+45+45+20 = 200
```

This is the **micro-batch model**. Every 5 s Spark asks Kafka "what is new since the last end offset?" and
processes that range as one small batch job. At about 9 events/s, that gives about 45 rows per batch.
Each batch took only 0.4–2.3 s, so Spark was idle most of each 5-second interval.

### Console sink, default trigger  → [`task6b_console_default_trigger.txt`](results/task6b_console_default_trigger.txt)

Without `trigger(...)`, the next batch starts as soon as the previous one finishes.
The same 200 events now arrived in **53 non-empty micro-batches of 1–15 rows**, taking about 420 ms each on average.
The trade-off is clear: smaller batches mean lower latency, but much more overhead per row.
A longer trigger means fewer, larger and more efficient batches, at the cost of a few seconds of latency.

### Memory sink  → [`task6c_memory_sink.txt`](results/task6c_memory_sink.txt)

The filtered stream (`amount > 300`) is written to an in-memory table `filter_memory`.
While the stream runs, the driver queries that table with plain SQL every 5 s:

```
[memory 16:19:17] rows=0   sum(amount)=None
[memory 16:19:22] rows=10  sum(amount)=3838.09
[memory 16:19:28] rows=33  sum(amount)=12929.81
[memory 16:19:33] rows=60  sum(amount)=23624.45
[memory 16:19:38] rows=75  sum(amount)=29814.82
[memory 16:19:44] rows=89  sum(amount)=34902.55   <- matches awk exactly (89 rows, 34902.55)
```

The table grows one micro-batch at a time. The memory sink keeps everything in the driver's RAM, so it is
only useful for debugging and small tests, not for production.

### File sink (JSON) + checkpoint  → [`task6d_file_sink.txt`](results/task6d_file_sink.txt)

- **Run 1 (live):** an empty batch 0 and then 5 data batches (30 + 40 + 44 + 45 + 41 = 200 rows) produced **16 `part-*.json` files**.
  Each data batch wrote **3 files, one per Kafka partition**, because each partition becomes one Spark task.
  The empty batch 0 wrote one 0-byte file. A batch read of the folder afterwards returns **200 rows**.
  So a streaming file sink creates many small files, and real pipelines usually compact them later.
- `_spark_metadata/0..5` is the sink's own commit log, with one entry per batch. It lets readers ignore
  half-written files.
- **Run 2:** restarted with the same checkpoint and no new data. Spark processed **no batch at all**, and the
  output stayed at 200 rows.
- **Run 3:** with the query stopped, 200 more events were produced. After a restart, Spark ran **one batch
  (batch 6) with exactly 200 input rows**. It continued from the checkpointed offsets
  (`{0:864, 1:96, 2:640}` in `checkpoints/parsed_file/offsets/6`). The output is now **400 lines with 0 duplicates**.
- One small warning appeared during this run: `Current batch is falling behind. The trigger interval is 5000 ms,
  but spent 5112 ms`. The first data batch took longer than the trigger interval, and Spark reports that
  instead of silently skipping a trigger.

---

## Reflection questions

Evidence for Q1: [`results/reflection_spark_vs_consumer.txt`](results/reflection_spark_vs_consumer.txt)

**1. How is Spark Streaming different from a Kafka consumer?**
A Kafka consumer (my `kafka/consumer.py`) is a loop that handles **one message at a time** in my own Python
code. It keeps its position **in Kafka**: after reading, `debug-group` showed committed offsets
`864 / 96 / 640` with lag 0. Spark Structured Streaming processes **micro-batches of offset ranges** as
DataFrame queries. Those queries are planned, optimized, and split into tasks on executors (3 tasks per batch
here, one per partition). Spark keeps its position **in its own checkpoint**, not in Kafka. Even after more than
10 Spark queries on the topic, `kafka-consumer-groups --list | grep -c spark` returned **0**. Because of the
checkpoint, a restart resumes exactly where it stopped (200 → 400 rows, 0 duplicates). Spark also provides
the parts you would otherwise write yourself: parsing, SQL, sinks, fault tolerance and scaling.

**2. What role does Kafka play in this pipeline?**
Kafka is the **durable, replayable buffer** between producers and processors. It stores the events as an
ordered log, split into partitions. It accepts data whether or not Spark is running: in run 3, events were
produced while the query was stopped and were picked up later. Many independent readers can read the same
data, and reading does not delete anything: after all experiments the end offsets still held all 1,600 messages.

**3. What role does Spark play?**
Spark is the **compute engine**. It reads offset ranges from Kafka, turns bytes into typed columns
(`from_json`), applies transformations (filters), and writes the results to a sink (console, memory table,
files). It decides batch boundaries (the trigger), runs the work in parallel on the worker, and tracks progress
for exactly-once output to the file sink.

**4. Why separate data storage (Kafka) from computation (Spark)?**
- **Independent failure and restart:** Spark was stopped and restarted several times and Kafka lost nothing.
  Spark resumed from its checkpoint.
- **Replay:** because Kafka keeps the data, the same 200 events could be re-read with
  `startingOffsets=earliest` for every experiment, and by a completely different program (the Python consumer).
- **Independent scaling:** Kafka scales with partitions and brokers, Spark with executors and cores.
  You can add compute without moving data, and the other way round.
- **Many consumers, one source of truth:** console, memory and file sinks, the Python debugger and the local
  .venv run all read the same topic without affecting each other.
- **Decoupled speed:** the producer wrote at about 9 events/s while Spark consumed in 5 s chunks. Neither side had to wait for the other.

---

## Also run from a local .venv  → [`results/local_venv_run.txt`](results/local_venv_run.txt)

The same code runs outside Docker against `localhost:9092`, using Python 3.9 and pyspark 3.5.3 in `local[2]` mode.
On this run Spark downloaded the connector through `spark.jars.packages`. By then the topic held 8 copies of the CSV
(1,600 messages), and the filter `amount > 300 AND user_id = 108` returned **56 rows = 7 × 8**, as expected.

## What I changed from the provided skeleton

- **`docker-compose.yml` was broken:** the `bitnami/spark:3.5` image no longer exists on Docker Hub
  (`docker manifest inspect` fails), and the Spark container never started a master or worker process.
  I replaced it with the official `apache/spark:3.5.3` image (master + worker) and Kafka 3.9 in KRaft mode
  (no ZooKeeper). Kafka has two listeners: `kafka:19092` for containers and `localhost:9092` for the Mac.
  The original single `localhost:9092` listener would not have been reachable from the Spark container.
- The Kafka connector jars are built into the image, so `spark-submit` needs no `--packages` download.
- Added `conf/log4j2.properties` so the results show the stream output instead of Spark's INFO logs.
