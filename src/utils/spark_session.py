"""
Single place that builds the SparkSession so every job is configured the same way.
S3 support (hadoop-aws) is only pulled in when STORAGE_MODE=s3, so local runs
need no extra downloads.
"""
from pyspark.sql import SparkSession

from config.settings import (
    AWS_ACCESS_KEY_ID,
    AWS_REGION,
    AWS_SECRET_ACCESS_KEY,
    STORAGE_MODE,
)

# Matches Spark 3.5.x (Hadoop 3.3.4 build).
S3_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"


def get_spark_session(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )

    if STORAGE_MODE == "s3":
        builder = (
            builder.config("spark.jars.packages", S3_PACKAGES)
            .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY_ID)
            .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_ACCESS_KEY)
            .config("spark.hadoop.fs.s3a.endpoint", f"s3.{AWS_REGION}.amazonaws.com")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
