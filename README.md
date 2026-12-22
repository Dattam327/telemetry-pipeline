# Telemetry Pipeline

![tests](https://github.com/dattam327/telemetry-pipeline/actions/workflows/tests.yml/badge.svg)

A streaming ETL job that reads IoT device telemetry from Kafka, validates it with PySpark Structured Streaming, and writes Parquet partitioned by date and device. Records that fail validation go to a dead letter queue tagged with the reason, so bad data is kept and explained instead of dropped.

## How it works

```
producer.py  ->  Kafka topic 'telemetry'  ->  Spark Structured Streaming
                                                    |
                                                    +-- valid   -> /clean (partitioned by event_date, device_id)
                                                    +-- invalid -> /dead_letter (with reject_reason)
```

**`pipeline/producer.py`** simulates 10 devices (`device-001` to `device-010`). Each record has an event id, a UTC timestamp, a device id, a status (`OK`, `WARN`, `FAULT` or missing) and a temperature in Celsius drawn from -300 to 120 C. About 17% of messages are meant to be rejected so the dead letter queue has real work to do: 2% are not JSON, 10% of the rest drop a required field, and about 6% of what remains is below absolute zero.

**`pipeline/stream_job.py`** parses each message against a fixed schema and labels anything that fails a check:

| reject_reason | Cause |
| --- | --- |
| `unparseable_json` | not valid JSON, or JSON with none of the required fields |
| `missing_event_id` | event id missing or blank |
| `missing_device_id` | device id missing or blank |
| `bad_timestamp` | timestamp would not parse |
| `impossible_temperature` | below -273.15 C |

Checks run in table order and the first failure sets the reason. Valid records get `status = UNKNOWN` when the field is missing or blank, plus an `event_date` column for partitioning. Both outputs write Parquet on a 30 second trigger with checkpointing, so a restarted job resumes from its last committed Kafka offsets. If either streaming query dies, the job stops the other instead of running half a pipeline.

## Results

- Clean output lands as `event_date=YYYY-MM-DD/device_id=device-NNN/` Parquet folders; rejects carry a `reject_reason` column you can count directly (step 4 below).
- Validation logic is covered by `pytest` and runs in GitHub Actions on every push to `main` and every pull request.
- Throughput limits are not measured yet (see Known limits).

## Run it

You need Python 3.10 or newer, Java 11 or 17 for Spark, and Docker for the local Kafka broker.

**1. Start Kafka**

```bash
docker compose up -d
```

**2. Set up Python**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**3. Run the pipeline**

Output goes to `/tmp/telemetry` by default. In one terminal:

```bash
python pipeline/stream_job.py
```

In another terminal:

```bash
python pipeline/producer.py
```

The first run downloads the Spark Kafka connector, so give it a minute.

**4. Check that it worked**

Wait about a minute, then look at what landed:

```bash
find /tmp/telemetry/clean -name "*.parquet" | head
```

You should see folders like `event_date=2026-07-23/device_id=device-004/`. To see the rejects and why they were rejected:

```python
import pandas as pd, glob
files = glob.glob("/tmp/telemetry/dead_letter/*.parquet")
df = pd.concat([pd.read_parquet(f) for f in files])
print(df["reject_reason"].value_counts())
```

**5. Run the tests**

```bash
pytest tests/ -v
```

## Writing to S3 instead

Set the paths to `s3a://` URLs and add the Hadoop AWS jar. The version has to match the Hadoop version Spark was built against, which is 3.3.4 for Spark 3.5.1:

```bash
export CLEAN_PATH=s3a://your-bucket/clean
export DLQ_PATH=s3a://your-bucket/dead_letter
export CHECKPOINT_PATH=s3a://your-bucket/_chk
```

Then add `org.apache.hadoop:hadoop-aws:3.3.4` to the `spark.jars.packages` list in `stream_job.py` and make sure your AWS credentials are available.

## Known limits

**Duplicates are possible.** Checkpointing means no records get lost when the job restarts, but a record can be written twice. Whatever reads the parquet needs to handle that. Delta Lake or Iceberg would fix it properly.

**One Kafka broker.** The Docker setup runs a single broker with no replication, which is fine for testing and wrong for anything real.

**Lots of small files.** Partitioning by date and device with a 30 second trigger means 10 devices times 120 batches an hour, so over a thousand files per hour. A compaction job would clean that up.

**No load testing.** Where it breaks under load is not measured yet.

