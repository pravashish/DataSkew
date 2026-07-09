"""Fix the same workload two ways and compare wall-clock time.

  Fix A — Adaptive Query Execution (AQE): Spark 3 detects the big partition at runtime
          and splits it automatically. Zero code change beyond a config flag.

  Fix B — Salting: manually spread the hot key across N sub-keys so no single partition
          gets everything, then aggregate in two stages. The classic manual technique.
"""
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from spark_common import build_spark, print_partition_counts

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
SALT_BUCKETS = 16


@F.udf(DoubleType())
def slow_score(amount):
    time.sleep(0.00002)
    return float(amount) * 1.1


def run_aqe(spark_events, spark_users):
    """Fix A: let AQE split the skewed partition at runtime."""
    start = time.time()
    agg = (
        spark_events
        .withColumn("score", slow_score("amount"))
        .groupBy("user_id")
        .agg(F.count("*").alias("n"), F.sum("score").alias("total_score"))
    )
    n = agg.join(spark_users, "user_id", "left").count()
    return n, time.time() - start


def run_salted(events, users):
    """Fix B: salt the hot key -> two-stage aggregation -> even partitions."""
    start = time.time()

    # Stage 1: add a random salt, aggregate per (user_id, salt) -> spreads the hot key.
    salted = events.withColumn("salt", (F.rand() * SALT_BUCKETS).cast("int"))
    print_partition_counts(
        salted.repartition(8, "user_id", "salt"),
        "Rows per partition AFTER salting (should be even)",
    )
    stage1 = (
        salted
        .withColumn("score", slow_score("amount"))
        .groupBy("user_id", "salt")
        .agg(F.count("*").alias("n"), F.sum("score").alias("total_score"))
    )
    # Stage 2: drop the salt and combine the partial aggregates.
    stage2 = stage1.groupBy("user_id").agg(
        F.sum("n").alias("n"), F.sum("total_score").alias("total_score")
    )
    n = stage2.join(users, "user_id", "left").count()
    return n, time.time() - start


def main() -> None:
    events = None
    # Fix A uses AQE ON.
    spark = build_spark("03_skew_fixed_AQE", aqe=True, shuffle_partitions=8)
    events = spark.read.parquet(os.path.join(DATA_DIR, "fact")).repartition(8, "user_id")
    users = spark.read.parquet(os.path.join(DATA_DIR, "dim"))

    print("\n--- Fix A: Adaptive Query Execution (AQE) ---")
    n_a, t_a = run_aqe(events, users)
    print(f"AQE run: {n_a:,} groups in {t_a:.1f}s")

    print("\n--- Fix B: Manual salting ---")
    n_b, t_b = run_salted(events, users)
    print(f"Salted run: {n_b:,} groups in {t_b:.1f}s")

    print("\n=== Summary ===")
    print(f"  AQE fix:     {t_a:5.1f}s")
    print(f"  Salting fix: {t_b:5.1f}s")
    print("  Compare against 02_batch_skew_demo.py (skewed/AQE-off) which is much slower.")

    spark.stop()


if __name__ == "__main__":
    main()
