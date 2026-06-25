import sys
import os
import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("nyc-taxi-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def test_config():
    return {
        "data_quality": {
            "valid_year_min": 2024,
            "valid_year_max": 2026,
            "trip_duration_min_minutes": 0,
            "trip_duration_max_minutes": 1440,
            "trip_distance_max_miles": 100,
            "fare_amount_min": -500,
            "fare_amount_max": 500,
            "tip_amount_max": 200,
        },
        "surcharge_valid_values": {
            "improvement_surcharge": [-1.0, -0.30, 0.0, 0.30, 1.0],
            "congestion_surcharge": [-2.50, -0.75, 0.0, 0.75, 2.50],
            "airport_fee": [-1.75, 0.0, 1.75],
            "cbd_congestion_fee": [-0.75, 0.0, 0.75],
        },
    }
