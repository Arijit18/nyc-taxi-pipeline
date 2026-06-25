from pyspark.sql import SparkSession


def create_spark_session(app_name: str, config: dict) -> SparkSession:
    return (
        SparkSession.builder
        .master(config["spark"]["master"])
        .appName(app_name)
        .config("spark.executor.memory", config["spark"]["executor_memory"])
        .config("spark.cores.max", str(config["spark"]["cores_max"]))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
