"""Generate a deliberately skewed dataset.

- fact table:   `events` keyed by user_id. ONE hot user (user_id=0) produces ~80% of rows.
- dim  table:   `users` — one row per user_id.

This mirrors the classic real-world skew: a single power-user / bot / null key that
dominates a join or aggregation.
"""
import os
from pyspark.sql import functions as F

from spark_common import build_spark

DATA_DIR = os.path.join(os.path.dirname(__file__), "..", "data")
N_EVENTS = 2_000_000      # total fact rows
N_USERS = 5_000           # distinct users in the dimension
HOT_FRACTION = 0.80       # share of events that belong to the single hot user


def main() -> None:
    spark = build_spark("01_generate_data", aqe=True)

    # Build the fact table. `rand()` splits rows into "hot" vs "spread evenly".
    events = (
        spark.range(N_EVENTS).withColumnRenamed("id", "event_id")
        .withColumn("r", F.rand(seed=42))
        .withColumn(
            "user_id",
            F.when(F.col("r") < HOT_FRACTION, F.lit(0))          # hot key
             .otherwise((F.rand(seed=7) * N_USERS).cast("int"))  # evenly spread
        )
        .withColumn("amount", F.round(F.rand(seed=1) * 100, 2))
        .withColumn("ts", F.current_timestamp())
        .drop("r")
    )

    users = (
        spark.range(N_USERS).withColumnRenamed("id", "user_id")
        .withColumn("country", F.concat(F.lit("C"), (F.col("user_id") % 20).cast("string")))
    )

    fact_path = os.path.join(DATA_DIR, "fact")
    dim_path = os.path.join(DATA_DIR, "dim")
    events.write.mode("overwrite").parquet(fact_path)
    users.write.mode("overwrite").parquet(dim_path)

    print(f"\nWrote {N_EVENTS:,} events -> {fact_path}")
    print(f"Wrote {N_USERS:,} users  -> {dim_path}")
    print("\nEvent distribution by user_id (top 5):")
    (spark.read.parquet(fact_path)
        .groupBy("user_id").count().orderBy(F.desc("count")).show(5, truncate=False))

    spark.stop()


if __name__ == "__main__":
    main()
