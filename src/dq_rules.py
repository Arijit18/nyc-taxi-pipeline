from pyspark.sql import DataFrame, functions as F


def apply_dq_flags(df: DataFrame, config: dict) -> DataFrame:
    """Tag rows with hard DQ rule failures. Flagged rows go to silver/quarantined/."""
    DQ = config["data_quality"]
    return df.withColumn(
        "dq_flags",
        F.array_compact(
            F.array(
                F.when(
                    (F.year("tpep_pickup_datetime") < DQ["valid_year_min"]) |
                    (F.year("tpep_pickup_datetime") > DQ["valid_year_max"]),
                    F.lit("pickup_beyond_year_range"),
                ),
                F.when(
                    (F.year("tpep_dropoff_datetime") < DQ["valid_year_min"]) |
                    (F.year("tpep_dropoff_datetime") > DQ["valid_year_max"]),
                    F.lit("dropoff_beyond_year_range"),
                ),
                F.when(
                    F.col("trip_duration") < DQ["trip_duration_min_minutes"],
                    F.lit("negative trip duration"),
                ),
                F.when(
                    F.col("trip_duration") > DQ["trip_duration_max_minutes"],
                    F.lit("beyond 24hrs trip duration"),
                ),
                F.when(
                    (F.col("passenger_count") == 0)
                    & (F.col("trip_distance") == 0)
                    & (F.col("fare_amount") == 0),
                    F.lit("void trips"),
                ),
                F.when(
                    F.col("trip_distance") > DQ["trip_distance_max_miles"],
                    F.lit("trip over 100 miles"),
                ),
                F.when(
                    (F.col("fare_amount") < DQ["fare_amount_min"])
                    | (F.col("fare_amount") > DQ["fare_amount_max"]),
                    F.lit("invalid fare amount"),
                ),
                F.when(
                    F.col("tip_amount") > DQ["tip_amount_max"],
                    F.lit("invalid tip amount"),
                ),
            )
        ),
    )


def apply_dq_warnings(df: DataFrame, config: dict) -> DataFrame:
    """Tag rows with soft DQ rule failures. Flagged rows stay in silver/cleaned/ but are imputed."""
    valid = config["surcharge_valid_values"]
    return df.withColumn(
        "dq_warnings",
        F.array_compact(
            F.array(
                F.when(
                    F.col("improvement_surcharge").isNotNull()
                    & ~F.col("improvement_surcharge").isin(*valid["improvement_surcharge"]),
                    F.lit("improvement_surcharge_invalid"),
                ),
                F.when(
                    F.col("congestion_surcharge").isNotNull()
                    & ~F.col("congestion_surcharge").isin(*valid["congestion_surcharge"]),
                    F.lit("congestion_surcharge_invalid"),
                ),
                F.when(
                    F.col("airport_fee").isNotNull()
                    & ~F.col("airport_fee").isin(*valid["airport_fee"]),
                    F.lit("airport_fee_invalid"),
                ),
                F.when(
                    F.col("cbd_congestion_fee").isNotNull()
                    & ~F.col("cbd_congestion_fee").isin(*valid["cbd_congestion_fee"]),
                    F.lit("cbd_congestion_fee_invalid"),
                ),
            )
        ),
    )
