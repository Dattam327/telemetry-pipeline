import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.stream_job import parse, add_reject_reason, clean, start_queries


@pytest.fixture(scope="session")
def spark():
    return (SparkSession.builder
            .master("local[2]")
            .appName("tests")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def fake_kafka_df(spark, messages):
    """Build a dataframe that looks like what we get from Kafka."""
    rows = []
    for i, text in enumerate(messages):
        rows.append((text.encode(), 0, i))
    return spark.createDataFrame(rows, ["value", "partition", "offset"])


def run_checks(spark, messages):
    return add_reject_reason(parse(fake_kafka_df(spark, messages)))


GOOD = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
        '"device_id":"d1","temperature":20.0}')


def test_good_record_passes(spark):
    df = run_checks(spark, [GOOD])
    assert df.collect()[0].reject_reason is None


def test_missing_device_id(spark):
    bad = '{"event_id":"b","timestamp":"2026-01-01T00:00:00+00:00","temperature":20.0}'
    df = run_checks(spark, [bad])
    assert df.collect()[0].reject_reason == "missing_device_id"


def test_garbage_json(spark):
    df = run_checks(spark, ["not json at all"])
    assert df.collect()[0].reject_reason == "unparseable_json"


def test_truncated_and_non_object_json_are_unparseable(spark):
    df = run_checks(spark, ['{"event_id":"a",', '[1, 2]', ''])
    assert [r.reject_reason for r in df.collect()] == ["unparseable_json"] * 3


def test_valid_json_without_required_fields(spark):
    df = run_checks(spark, ['{"temperature": 20.0}', '{}'])
    assert [r.reject_reason for r in df.collect()] == ["missing_required_fields"] * 2


def test_temperature_below_absolute_zero(spark):
    bad = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
           '"device_id":"d1","temperature":-400.0}')
    df = run_checks(spark, [bad])
    assert df.collect()[0].reject_reason == "impossible_temperature"


def test_missing_status_becomes_unknown(spark):
    df = run_checks(spark, [GOOD])
    good = df.filter(F.col("reject_reason").isNull())
    assert clean(good).collect()[0].status == "UNKNOWN"


def test_missing_temperature_is_ok(spark):
    text = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
            '"device_id":"d1"}')
    df = run_checks(spark, [text])
    assert df.collect()[0].reject_reason is None


def test_event_date_is_added(spark):
    df = run_checks(spark, [GOOD])
    good = df.filter(F.col("reject_reason").isNull())
    assert str(clean(good).collect()[0].event_date) == "2026-01-01"


def test_missing_event_id(spark):
    bad = '{"timestamp":"2026-01-01T00:00:00+00:00","device_id":"d1","temperature":20.0}'
    assert run_checks(spark, [bad]).collect()[0].reject_reason == "missing_event_id"


def test_empty_event_id_counts_as_missing(spark):
    bad = ('{"event_id":"  ","timestamp":"2026-01-01T00:00:00+00:00",'
           '"device_id":"d1","temperature":20.0}')
    assert run_checks(spark, [bad]).collect()[0].reject_reason == "missing_event_id"


def test_empty_device_id_counts_as_missing(spark):
    bad = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
           '"device_id":"","temperature":20.0}')
    assert run_checks(spark, [bad]).collect()[0].reject_reason == "missing_device_id"


def test_bad_timestamp(spark):
    bad = '{"event_id":"a","timestamp":"yesterday","device_id":"d1","temperature":20.0}'
    assert run_checks(spark, [bad]).collect()[0].reject_reason == "bad_timestamp"


def test_empty_status_becomes_unknown(spark):
    text = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
            '"device_id":"d1","status":"","temperature":20.0}')
    good = run_checks(spark, [text]).filter(F.col("reject_reason").isNull())
    assert clean(good).collect()[0].status == "UNKNOWN"


def test_real_status_is_kept(spark):
    text = ('{"event_id":"a","timestamp":"2026-01-01T00:00:00+00:00",'
            '"device_id":"d1","status":"WARN","temperature":20.0}')
    good = run_checks(spark, [text]).filter(F.col("reject_reason").isNull())
    assert clean(good).collect()[0].status == "WARN"


def test_first_failing_check_wins(spark):
    bad = '{"event_id":"a","timestamp":"yesterday","device_id":"","temperature":-400.0}'
    assert run_checks(spark, [bad]).collect()[0].reject_reason == "missing_device_id"


def test_duplicate_event_ids_pass_through(spark):
    # The job does not dedupe: a producer retry that sends the same event twice
    # lands in the clean output twice. Documented under Known limits.
    df = run_checks(spark, [GOOD, GOOD])
    assert [r.reject_reason for r in df.collect()] == [None, None]
    assert clean(df.filter(F.col("reject_reason").isNull())).count() == 2


def _event(i, device="d1"):
    return ('{"event_id":"e%d","timestamp":"2026-01-01T00:00:%02d+00:00",'
            '"device_id":"%s","temperature":20.0}' % (i, i, device))


def _run_once(spark, src, out):
    # A text file stream stands in for Kafka: same value column, and the file
    # source is replayable and checkpointed the same way.
    raw = (spark.readStream.format("text").load(str(src))
           .withColumn("partition", F.lit(0))
           .withColumn("offset", F.lit(0).cast("long")))
    queries = start_queries(raw, str(out / "clean"), str(out / "dlq"),
                            str(out / "_chk"), trigger={"availableNow": True})
    for q in queries:
        q.awaitTermination()
        assert q.exception() is None


def test_restart_resumes_from_checkpoint(spark, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    (src / "batch1.json").write_text("\n".join([_event(1), _event(2), "not json"]) + "\n")
    _run_once(spark, src, tmp_path)

    # New data arrives while the job is down; restart with the same checkpoint.
    (src / "batch2.json").write_text("\n".join([_event(3), _event(4, "d2")]) + "\n")
    _run_once(spark, src, tmp_path)

    # A restart with nothing new must not write anything again.
    _run_once(spark, src, tmp_path)

    clean_ids = sorted(r.event_id for r in
                       spark.read.parquet(str(tmp_path / "clean")).collect())
    assert clean_ids == ["e1", "e2", "e3", "e4"]  # nothing lost, nothing repeated
    dlq = spark.read.parquet(str(tmp_path / "dlq")).collect()
    assert [r.reject_reason for r in dlq] == ["unparseable_json"]
