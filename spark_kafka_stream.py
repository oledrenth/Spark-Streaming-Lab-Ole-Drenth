## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)
"""Kafka -> Spark Structured Streaming -> sink.

Modes (one per lab task):
  schema   Task 2/3  build the streaming DataFrame, print its schema, compare with a batch read, exit
  raw      Task 4    key/value bytes cast to strings (+ topic/partition/offset) -> sink
  parsed   Task 4    JSON value parsed into typed columns -> sink
  filter   Task 5    parsed + WHERE amount > --threshold (optionally --user) -> sink

Sinks (Task 6): --sink console | memory | file

Examples (inside Docker use ./scripts/spark.sh instead of python):
  python spark_kafka_stream.py --mode schema
  python spark_kafka_stream.py --mode raw --trigger "5 seconds" --run-seconds 30
  python spark_kafka_stream.py --mode filter --threshold 300 --sink memory --run-seconds 40
  python spark_kafka_stream.py --mode parsed --sink file --trigger available-now
"""
import argparse
import os
import signal
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.utils import AnalysisException

from utils.schema import spark_schema

ROOT = os.path.dirname(os.path.abspath(__file__))
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["schema", "raw", "parsed", "filter"], default="parsed")
    p.add_argument("--sink", choices=["console", "memory", "file"], default="console")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default="transactions")
    p.add_argument("--starting-offsets", default="earliest", help="earliest | latest")
    p.add_argument("--max-offsets-per-trigger", type=int, default=0, help="cap rows per micro-batch (0 = no cap)")
    p.add_argument("--trigger", default="", help='"5 seconds" (processing time) | available-now | "" (as fast as possible)')
    p.add_argument("--threshold", type=float, default=300.0, help="filter mode: keep amount > threshold")
    p.add_argument("--user", type=int, default=None, help="filter mode: also keep only this user_id")
    p.add_argument("--contains", default=None, help="raw mode: keep only messages whose value string contains this keyword")
    p.add_argument("--file-format", default="json", choices=["json", "parquet", "csv"])
    p.add_argument("--name", default=None, help="query name (memory table / output + checkpoint dir name)")
    p.add_argument("--checkpoint", default=None, help="checkpoint dir (default checkpoints/<name>)")
    p.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = run until Ctrl-C)")
    p.add_argument("--poll-seconds", type=int, default=5, help="memory sink: how often the driver queries the table")
    p.add_argument("--master", default=os.getenv("SPARK_MASTER"), help="Spark master (default: spark-submit's, else local[2])")
    return p.parse_args()


class ProgressPrinter(StreamingQueryListener):
    """Prints one line per micro-batch so the micro-batch model is visible in the logs."""

    def onQueryStarted(self, event):
        print(f"[listener] query started id={event.id} name={event.name}", flush=True)

    def onQueryProgress(self, event):
        p = event.progress
        src = p.sources[0] if p.sources else None
        end = src.endOffset if src else None
        print(f"[listener] batch={p.batchId} inputRows={p.numInputRows} "
              f"triggerExecution={p.durationMs.get('triggerExecution')}ms "
              f"inputRows/s={p.inputRowsPerSecond:.1f} processedRows/s={p.processedRowsPerSecond:.1f} "
              f"endOffset={end}", flush=True)

    def onQueryIdle(self, event):  # Spark 3.5+
        pass

    def onQueryTerminated(self, event):
        print(f"[listener] query terminated id={event.id} exception={event.exception}", flush=True)


def main():
    args = parse_args()
    name = args.name or f"{args.mode}_{args.sink}"

    # TODO 2: Create a SparkSession
    builder = SparkSession.builder.appName(f"kafka-spark-lab-{name}")
    master = args.master or (None if os.getenv("SPARK_KAFKA_JARS_BAKED") else "local[2]")
    if master:
        builder = builder.master(master)
    if not os.getenv("SPARK_KAFKA_JARS_BAKED"):
        # Local .venv: let Spark download the Kafka connector (the Docker image has it baked in).
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    log_conf = f"-Dlog4j.configurationFile=file:{os.path.join(ROOT, 'conf', 'log4j2.properties')}"
    spark = (builder
             .config("spark.driver.extraJavaOptions", log_conf)
             .config("spark.executor.extraJavaOptions", log_conf)
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    print(f"[app] Spark {spark.version} master={spark.sparkContext.master} mode={args.mode} sink={args.sink}", flush=True)

    # TODO 3: Define Kafka connection parameters
    kafka_options = {
        "kafka.bootstrap.servers": args.bootstrap,
        "subscribe": args.topic,
        "startingOffsets": args.starting_offsets,
        "failOnDataLoss": "false",
    }
    if args.max_offsets_per_trigger:
        kafka_options["maxOffsetsPerTrigger"] = str(args.max_offsets_per_trigger)

    # TODO 4: Read data from Kafka as a streaming DataFrame
    raw = spark.readStream.format("kafka").options(**kafka_options).load()

    # TODO 5: Inspect the schema of the streaming DataFrame
    print(f"[app] raw.isStreaming = {raw.isStreaming}")
    raw.printSchema()

    if args.mode == "schema":
        inspect_schema(spark, raw, kafka_options)
        spark.stop()
        return

    # TODO 6: Convert the Kafka message value from bytes to string
    as_strings = raw.select(
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        "topic", "partition", "offset",
        F.col("timestamp").alias("kafka_ts"),
    )

    # TODO 7: Apply a simple transformation
    if args.mode == "raw":
        result = as_strings
        if args.contains:
            result = as_strings.where(F.col("value").contains(args.contains))
    else:
        parsed = (as_strings
                  .select(F.from_json("value", spark_schema()).alias("e"), "partition", "offset")
                  .select("e.*", "partition", "offset")
                  .withColumn("event_time", F.to_timestamp("timestamp"))
                  .drop("timestamp"))
        result = parsed
        if args.mode == "filter":
            cond = F.col("amount") > args.threshold
            if args.user is not None:
                cond = cond & (F.col("user_id") == args.user)
            result = parsed.where(cond)
    print("[app] result schema:")
    result.printSchema()

    # TODO 8: Write the streaming output
    checkpoint = os.path.join(ROOT, args.checkpoint or os.path.join("checkpoints", name))
    writer = result.writeStream.queryName(name).outputMode("append")
    if args.trigger == "available-now":
        writer = writer.trigger(availableNow=True)
    elif args.trigger:
        writer = writer.trigger(processingTime=args.trigger)

    if args.sink == "console":
        writer = writer.format("console").option("truncate", "false").option("numRows", 100)
    elif args.sink == "memory":
        writer = writer.format("memory")  # in-memory table named <name>, driver-only, for debugging
    else:
        out = os.path.join(ROOT, "output", name)
        writer = writer.format(args.file_format).option("path", out).option("checkpointLocation", checkpoint)
        print(f"[app] file sink -> {out} (checkpoint {checkpoint})", flush=True)

    spark.streams.addListener(ProgressPrinter())
    query = writer.start()
    print(f"[app] query '{name}' started, isActive={query.isActive}", flush=True)

    # TODO 9: Keep the streaming query running
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    deadline = time.time() + args.run_seconds if args.run_seconds else None
    try:
        while query.isActive and not stop["flag"]:
            if deadline and time.time() >= deadline:
                break
            if args.sink == "memory":
                query.awaitTermination(args.poll_seconds)
                show_memory_table(spark, name)
            else:
                query.awaitTermination(1)
    except KeyboardInterrupt:
        pass
    finally:
        # TODO 10: Gracefully stop the Spark session
        print(f"[app] stopping query (status: {query.status['message']})", flush=True)
        if query.isActive:
            query.stop()
        if args.sink == "memory":
            show_memory_table(spark, name, final=True)
        if args.sink == "file":
            show_file_output(spark, os.path.join(ROOT, "output", name), args.file_format)
        spark.stop()
        print("[app] Spark session stopped", flush=True)


def inspect_schema(spark, raw, kafka_options):
    """Task 2/3: what makes a streaming DataFrame different from a batch one."""
    print("[app] Trying a batch action (count) on the streaming DataFrame ...")
    try:
        raw.count()
    except AnalysisException as e:
        print(f"[app]   -> AnalysisException: {str(e).splitlines()[0]}")

    batch_opts = {k: v for k, v in kafka_options.items() if k != "startingOffsets"}
    batch = spark.read.format("kafka").options(**batch_opts).load()  # same source, read once
    print(f"[app] batch read of the same topic: isStreaming={batch.isStreaming}, count={batch.count()}")
    batch.groupBy("partition").count().orderBy("partition").show()
    batch.select(F.col("key").cast("string"), F.col("value").cast("string"),
                 "partition", "offset").orderBy("partition", "offset").show(3, truncate=False)
    print("[app] the same rows before the string cast (binary key/value):")
    batch.select("key", "value", "partition", "offset").orderBy("partition", "offset").show(3, truncate=60)


def show_memory_table(spark, name, final=False):
    tag = "final" if final else time.strftime("%H:%M:%S")
    row = spark.sql(f"SELECT count(*) AS n, round(sum(amount), 2) AS total FROM {name}").collect()[0] \
        if "amount" in spark.table(name).columns else spark.sql(f"SELECT count(*) AS n, NULL AS total FROM {name}").collect()[0]
    print(f"[memory {tag}] table '{name}': rows={row['n']} sum(amount)={row['total']}", flush=True)
    if final:
        spark.sql(f"SELECT * FROM {name} ORDER BY partition, offset").show(5, truncate=False)


def show_file_output(spark, path, fmt):
    files = [n for n in os.listdir(path) if n.startswith("part-")] if os.path.isdir(path) else []
    print(f"[file] {len(files)} part files under {path} (+ _spark_metadata commit log)")
    if files:
        df = spark.read.format(fmt).load(path)  # batch read of what the stream wrote
        print(f"[file] batch read back: {df.count()} rows")


if __name__ == "__main__":
    main()
