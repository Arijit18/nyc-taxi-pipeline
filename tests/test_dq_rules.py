"""Tests for DQ tagging logic in src/dq_rules.py.

Each test creates a minimal synthetic DataFrame, applies one rule, and asserts
that only the expected row gets flagged. Valid rows must always produce an empty
dq_flags array — no false positives.
"""
import pytest
from pyspark.sql import functions as F
from src.dq_rules import apply_dq_flags, apply_dq_warnings

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_row(spark, **overrides):
    """Return a single-row DataFrame representing a clean, valid trip.

    Pass keyword args to override specific fields for the scenario under test.
    """
    defaults = {
        "tpep_pickup_datetime": "2024-06-15 10:00:00",
        "tpep_dropoff_datetime": "2024-06-15 10:30:00",
        "trip_duration": 30.0,       # minutes — already computed upstream
        "passenger_count": 2,
        "trip_distance": 5.0,
        "fare_amount": 15.0,
        "tip_amount": 3.0,
        "improvement_surcharge": 1.0,
        "congestion_surcharge": 2.50,
        "airport_fee": 0.0,
        "cbd_congestion_fee": 0.0,
    }
    defaults.update(overrides)

    return spark.createDataFrame(
        [tuple(defaults.values())],
        list(defaults.keys()),
    ).withColumn(
        "tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime")
    ).withColumn(
        "tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime")
    )


def _flags(df):
    return df.select("dq_flags").collect()[0]["dq_flags"]


def _warnings(df):
    return df.select("dq_warnings").collect()[0]["dq_warnings"]


# ---------------------------------------------------------------------------
# apply_dq_flags — hard rules (quarantine)
# ---------------------------------------------------------------------------

def test_valid_row_has_no_flags(spark, test_config):
    df = apply_dq_flags(_make_row(spark), test_config)
    assert _flags(df) == []


def test_negative_trip_duration_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, trip_duration=-5.0), test_config)
    assert "negative trip duration" in _flags(df)


def test_trip_duration_over_24h_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, trip_duration=1500.0), test_config)
    assert "beyond 24hrs trip duration" in _flags(df)


def test_pickup_year_below_range_is_flagged(spark, test_config):
    df = apply_dq_flags(
        _make_row(spark,
                  tpep_pickup_datetime="2020-01-01 10:00:00",
                  tpep_dropoff_datetime="2020-01-01 10:30:00"),
        test_config,
    )
    assert "pickup_beyond_year_range" in _flags(df)


def test_dropoff_year_above_range_is_flagged(spark, test_config):
    df = apply_dq_flags(
        _make_row(spark,
                  tpep_dropoff_datetime="2030-01-01 10:30:00"),
        test_config,
    )
    assert "dropoff_beyond_year_range" in _flags(df)


def test_void_trip_is_flagged(spark, test_config):
    df = apply_dq_flags(
        _make_row(spark, passenger_count=0, trip_distance=0.0, fare_amount=0.0),
        test_config,
    )
    assert "void trips" in _flags(df)


def test_trip_over_100_miles_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, trip_distance=150.0), test_config)
    assert "trip over 100 miles" in _flags(df)


def test_fare_below_min_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, fare_amount=-600.0), test_config)
    assert "invalid fare amount" in _flags(df)


def test_fare_above_max_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, fare_amount=600.0), test_config)
    assert "invalid fare amount" in _flags(df)


def test_tip_above_max_is_flagged(spark, test_config):
    df = apply_dq_flags(_make_row(spark, tip_amount=300.0), test_config)
    assert "invalid tip amount" in _flags(df)


def test_multiple_violations_produce_multiple_flags(spark, test_config):
    df = apply_dq_flags(
        _make_row(spark, trip_distance=200.0, fare_amount=999.0),
        test_config,
    )
    flags = _flags(df)
    assert "trip over 100 miles" in flags
    assert "invalid fare amount" in flags


# ---------------------------------------------------------------------------
# apply_dq_warnings — soft rules (stay in cleaned, get imputed)
# ---------------------------------------------------------------------------

def test_valid_surcharges_produce_no_warnings(spark, test_config):
    df = apply_dq_warnings(_make_row(spark), test_config)
    assert _warnings(df) == []


def test_invalid_improvement_surcharge_is_warned(spark, test_config):
    df = apply_dq_warnings(_make_row(spark, improvement_surcharge=0.5), test_config)
    assert "improvement_surcharge_invalid" in _warnings(df)


def test_invalid_congestion_surcharge_is_warned(spark, test_config):
    df = apply_dq_warnings(_make_row(spark, congestion_surcharge=1.0), test_config)
    assert "congestion_surcharge_invalid" in _warnings(df)


def test_invalid_airport_fee_is_warned(spark, test_config):
    df = apply_dq_warnings(_make_row(spark, airport_fee=1.25), test_config)
    assert "airport_fee_invalid" in _warnings(df)


def test_valid_refund_surcharge_is_not_warned(spark, test_config):
    """Negative-of-valid is a legitimate reversal — should NOT be flagged."""
    df = apply_dq_warnings(_make_row(spark, improvement_surcharge=-1.0), test_config)
    assert "improvement_surcharge_invalid" not in _warnings(df)
