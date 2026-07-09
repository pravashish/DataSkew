"""Demonstrate skew in a batch aggregation + join (AQE OFF, so skew is raw and visible).

We add a tiny artificial delay per row inside a UDF so the hot partition's task takes
*wall-clock* longer — making the straggler obvious even on a small local machine.
Watch http://localhost:4040 -> Stages -> sort tasks by Duration.
"""
import os
import time

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from spark_common import build_spark, print_partition_counts

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")


def main() -> None:
    # AQE OFF on purpose: we want to SEE the skew, not have Spark auto-fix it.
    spark = build_spark("02_batch_skew_demo", aqe=False, shuffle_partitions=8)

    events = spark.read.parquet(os.path.join(DATA_DIR, "fact"))
    users = spark.read.parquet(os.path.join(DATA_DIR, "dim"))

    # Force a shuffle by user_id and show how rows land per partition.
    repartitioned = events.repartition(8, "user_id")
    print_partition_counts(repartitioned, "Rows per partition after shuffle by user_id (SKEWED)")

    # A per-row 'slow' function so the hot partition becomes a visible straggler.
    @F.udf(DoubleType())
    def slow_score(amount):
        time.sleep(0.00002)  # 20 microseconds/row -> hot partition dominates wall time
        return float(amount) * 1.1

    print("\nRunning skewed groupBy + join (AQE disabled)...")
    start = time.time()

    agg = (
        repartitioned
        .withColumn("score", slow_score("amount"))
        .groupBy("user_id")
        .agg(F.count("*").alias("n"), F.sum("score").alias("total_score"))
    )
    result = agg.join(users, "user_id", "left")
    n = result.count()  # action -> triggers the shuffle + straggler

    elapsed = time.time() - start
    print(f"\nSkewed run finished: {n:,} groups in {elapsed:.1f}s")
    print("Open http://localhost:4040 -> Stages: one task's Duration >> the others.")
    print("Press Enter to exit (keeps Spark UI alive so you can inspect it)...")
    try:
        input()
    except EOFError:
        pass
    spark.stop()


if __name__ == "__main__":
    main()
