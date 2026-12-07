# Spark Streaming Lab — Ole Drenth

My solution to the *Introduction to Spark Streaming* lab: Kafka → Spark Structured Streaming → console / memory / file sinks, all running in Docker.

- **Answers, observations and reflection:** [`ANSWERS_SPARK_STREAMING.md`](ANSWERS_SPARK_STREAMING.md)
- **Raw output of every experiment:** [`results/`](results)

## Quick start

```bash
docker compose up -d --build --wait     # Kafka (localhost:9092) + Spark master (UI :8080) + worker (UI :8081)
./scripts/create_topic.sh               # topic 'transactions', 3 partitions
./scripts/lab.sh kafka/producer.py      # CSV -> JSON -> Kafka (200 events)
./scripts/lab.sh kafka/consumer.py      # check what is in the topic

# Tasks 2/3: streaming DataFrame + schema (vs a batch read)
./scripts/spark.sh --mode schema
# Task 4: bytes -> strings, then parsed JSON
./scripts/spark.sh --mode raw    --trigger available-now --max-offsets-per-trigger 50
./scripts/spark.sh --mode parsed --trigger available-now --max-offsets-per-trigger 100
# Task 5: filters
./scripts/spark.sh --mode filter --threshold 300 --trigger available-now
./scripts/spark.sh --mode filter --threshold 300 --user 108 --trigger available-now
./scripts/spark.sh --mode raw --contains '"user_id":105' --trigger available-now
# Task 6: live stream while the producer runs (10 events/s), different sinks/triggers
./scripts/experiment_live.sh 0.1 --mode parsed --sink console --trigger "5 seconds" --run-seconds 40
./scripts/experiment_live.sh 0.1 --mode parsed --sink console --run-seconds 40
./scripts/experiment_live.sh 0.1 --mode filter --threshold 300 --sink memory --trigger "5 seconds" --run-seconds 40
./scripts/experiment_live.sh 0.1 --mode parsed --sink file --trigger "5 seconds" --run-seconds 40
./scripts/spark.sh --mode parsed --sink file --trigger available-now   # restart: resumes from checkpoints/parsed_file
# Reflection: a Kafka consumer group commits offsets in Kafka, Spark does not
./scripts/lab.sh kafka/consumer.py --group debug-group --commit --quiet
./scripts/kafka.sh kafka-consumer-groups --list

docker compose down -v                  # stop and delete everything (rm -rf output checkpoints for a clean rerun)
```

The exact command for each result file is at the top of that file. Any Spark run can be stopped with Ctrl-C
(the query and the session shut down cleanly). `python spark_kafka_stream.py --help` lists all options.

**Without Docker for Python/Spark (local .venv; Kafka still in Docker):**

```bash
./scripts/local_setup.sh                # .venv with pyspark 3.5.3 + kafka-python; Java 17 into .jdk/ if none is installed
./scripts/local.sh kafka/producer.py
./scripts/local.sh spark_kafka_stream.py --mode filter --threshold 300 --trigger available-now
```

| Helper | What it does |
|---|---|
| `scripts/spark.sh [args]` | `spark-submit` of `spark_kafka_stream.py` to the cluster (driver in `spark-master`, executors in `spark-worker`) |
| `scripts/lab.sh <script> [args]` | runs a Python script in a container on the compose network |
| `scripts/kafka.sh <tool> [args]` | runs a Kafka CLI tool inside the broker |
| `scripts/experiment_live.sh <delay> [spark args]` | starts a query at `latest`, then runs the producer while it is streaming |
| `scripts/local_setup.sh`, `scripts/local.sh` | local .venv instead of Docker |

> Change from the original setup: the provided compose file used `bitnami/spark:3.5`, which is no longer on Docker Hub,
> and a Kafka listener that Spark in a container could not reach. It was rewritten (official `apache/spark:3.5.3`,
> Kafka 3.9 KRaft); see the end of the answers file.

---

# Lab — Introduction to Spark Streaming

This lab is your **first hands-on introduction to Spark Structured Streaming**.

You will build a simple **Kafka → Spark Streaming pipeline** and apply basic transformations on streaming data.
The goal is to understand how Spark processes streams.


---

## Learning Objectives

By the end of this lab, you should be able to:

- Connect Spark Streaming to Kafka
- Read data continuously from a Kafka topic
- Understand what a streaming DataFrame is
- Apply simple transformations on streaming data
- Write streaming results to an output sink

---

## Concepts Covered

This lab focuses only on the following concepts:

- Kafka → Spark Streaming pipeline
- Spark Structured Streaming
- Streaming DataFrames
- Micro-batch execution model
- Basic transformations (`select`, `filter`)
- Writing streaming outputs


---

# Lab Overview

You will progressively build a streaming application that:

1. Reads events from a Kafka topic
2. Processes them using Spark Streaming
3. Writes the results continuously to an output sink

This lab builds directly on your previous Kafka labs.

---

## Requirements

Make sure you have:

- Docker
- Python 3.9+
- Kafka running via Docker
- Apache Spark available (local or Docker)

---

##  Lab Tasks

### 🔹 Task 1 — Start Kafka and Spark

- Start Kafka using Docker
- Start Spark
- Verify that both systems are running correctly

Goal: understand that **Kafka and Spark are two separate systems**.

---

### 🔹 Task 2 — Create a Spark Streaming Application

- Create a Spark session
- Configure Spark for streaming
- Prepare your application structure

Observe how Spark Streaming applications differ from batch applications.

---

### 🔹 Task 3 — Read Data from Kafka

- Connect Spark Streaming to a Kafka topic
- Read messages as a streaming DataFrame
- Inspect the schema of the streaming DataFrame

Key observation:
Kafka messages appear as rows with binary `key` and `value` columns.

---

### 🔹 Task 4 — Parse and Inspect the Stream

- Convert Kafka message values from bytes to strings
- Inspect incoming events
- Print the stream to the console

First insight:
Spark does not know or care where the data comes from once it is in a DataFrame.

---

### 🔹 Task 5 — Filter the Stream

- Apply one or more filter conditions
- Keep only events that match a criterion

Examples:
- Messages containing a specific keyword
- JSON events with a numeric field above a threshold

Key idea:
Transformations in Spark Streaming are the same as in batch Spark.

---

### 🔹 Task 6 — Write Streaming Results

- Write the processed stream to an output sink:
  - Console
  - Memory
  - File sink
- Observe continuous output over time

Notice how Spark processes data in **micro-batches**.

---

## Reflection Questions

Answer the following questions after completing the lab:

- How is Spark Streaming different from a Kafka consumer?
- What role does Kafka play in this pipeline?
- What role does Spark play?
- Why separate data storage (Kafka) from computation (Spark)?

---

## Expected Outcome

After this lab, you should:

- Have a working Kafka → Spark Streaming pipeline
- Understand Spark Streaming at a high level
- Be comfortable reading and transforming streaming data
