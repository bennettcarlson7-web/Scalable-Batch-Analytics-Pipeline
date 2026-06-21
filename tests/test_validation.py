import pytest
from pyspark.sql import SparkSession
from spark.common.validation import validate_events

@pytest.fixture(scope="session")
def spark():
    session = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield session
    session.stop()

def test_clean_data_passes(spark):
    df = spark.createDataFrame([
        ("e1", "u1", "purchase", 10.0),
        ("e2", "u2", "view", 0.0),
    ], ["event_id", "user_id", "event_type", "amount"])
    assert validate_events(df)["passed"] is True

def test_duplicate_fails(spark):
    df = spark.createDataFrame([
        ("e1", "u1", "purchase", 10.0),
        ("e1", "u2", "view", 0.0),
    ], ["event_id", "user_id", "event_type", "amount"])
    assert validate_events(df)["passed"] is False
