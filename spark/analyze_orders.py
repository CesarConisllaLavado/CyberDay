"""Pipeline analítico distribuido en PySpark sobre Object Storage MinIO (S3A)."""

from __future__ import annotations

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session() -> SparkSession:
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "cloudcommerce")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "cloudcommerce_minio_demo")

    return (
        SparkSession.builder.appName("CloudCommerceCyberDayAnalytics")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )


def main() -> None:
    bucket = os.getenv("MINIO_BUCKET", "cloudcommerce-lake")
    input_path = os.getenv("SPARK_INPUT_PATH", f"s3a://{bucket}/raw/*/*.json")
    output_base = os.getenv("SPARK_OUTPUT_PATH", f"s3a://{bucket}/analytics")

    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Lectura distribuida de objetos inmutables JSON desde MinIO
    df = spark.read.json(input_path)

    # Etapa 1 (Narrow Transformation): limpieza, tipos y partición temporal por minuto
    cleaned = (
        df.filter(F.col("order_id").isNotNull())
        .withColumn("event_ts", F.to_timestamp("processed_at"))
        .withColumn("event_minute", F.date_trunc("minute", F.col("event_ts")))
        .withColumn("is_rejected", F.when(F.col("status") == "REJECTED", 1).otherwise(0))
        .cache()
    )

    total_records = cleaned.count()
    print(f"=== TOTAL DE EVENTOS ANALIZADOS DESDE MINIO S3A: {total_records} ===")

    # Etapa 2 (Wide Transformation / Shuffle): agregación por estado y método de pago
    summary_by_status = (
        cleaned.groupBy("status", "payment_method")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("processing_ms"), 2).alias("avg_processing_ms"),
            F.round(F.percentile_approx("processing_ms", 0.95), 2).alias("p95_processing_ms"),
            F.max("processing_ms").alias("max_processing_ms"),
        )
        .orderBy(F.desc("total_orders"))
    )

    # Etapa 3 (Wide Transformation / Shuffle): serie temporal por minuto y tasa de rechazo
    orders_per_minute = (
        cleaned.groupBy("event_minute")
        .agg(
            F.count("order_id").alias("orders_in_minute"),
            F.round(F.sum("total_amount"), 2).alias("revenue_in_minute"),
            F.sum("is_rejected").alias("rejected_orders"),
            F.round((F.sum("is_rejected") / F.count("order_id")) * 100, 2).alias("rejection_rate_pct"),
        )
        .orderBy("event_minute")
    )

    # Etapa 4 (Wide Transformation / Shuffle): top productos por ingresos
    top_products = (
        cleaned.filter(F.col("status") == "APPROVED")
        .groupBy("product_sku")
        .agg(
            F.count("order_id").alias("approved_orders"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum("total_amount"), 2).alias("approved_revenue"),
        )
        .orderBy(F.desc("approved_revenue"))
    )

    print("\n=== RESUMEN POR ESTADO Y METODO DE PAGO ===")
    summary_by_status.show(truncate=False)

    print("\n=== SERIE TEMPORAL POR MINUTO (DETECCION DE PICOS CYBERDAY) ===")
    orders_per_minute.show(truncate=False)

    print("\n=== TOP PRODUCTOS APROBADOS POR INGRESOS ===")
    top_products.show(truncate=False)

    print("\n=== PLAN DE EJECUCION (DAG LOGICO/FISICO) ===")
    summary_by_status.explain(mode="simple")

    # Escritura en formatos analíticos Parquet (columnar) y JSON en MinIO
    summary_by_status.coalesce(1).write.mode("overwrite").parquet(f"{output_base}/parquet/by_status")
    orders_per_minute.coalesce(1).write.mode("overwrite").parquet(f"{output_base}/parquet/by_minute")
    top_products.coalesce(1).write.mode("overwrite").parquet(f"{output_base}/parquet/top_products")

    summary_by_status.coalesce(1).write.mode("overwrite").json(f"{output_base}/json/by_status")
    orders_per_minute.coalesce(1).write.mode("overwrite").json(f"{output_base}/json/by_minute")
    top_products.coalesce(1).write.mode("overwrite").json(f"{output_base}/json/top_products")

    cleaned.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
