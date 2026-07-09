"""Realtime skew: a Structured Streaming job reading the landing folder produced by
generate_stream.py. For every micro-batch we expose the per-partition row counts after
shuffling by user_id — so you can watch the hot key overload one partition in realtime.

Uses foreachBatch so we can inspect each micro-batch as a normal DataFrame.
"""
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

from spark_common import build_spark, print_partition_counts

LANDING = os.path.join(os.path.dirname(__file__), "..", "stream_landing")
CHECKPOINT = os.path.join(os.path.dirname(__file__), "..", "stream_checkpoint")

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("user_id", LongType()),
    StructField("amount", DoubleType()),
])


def process_batch(df, batch_id: int) -> None:
    if df.rdd.isEmpty():
        return
    print(f"\n########## micro-batch {batch_id} ##########")
    # Shuffle by the key exactly as a groupBy would, and reveal the skew.
    shuffled = df.repartition(8, "user_id")
    print_partition_counts(shuffled, f"batch {batch_id}: rows per partition (by user_id)")

    # The actual aggregation a real job would do.
    agg = shuffled.groupBy("user_id").agg(
        F.count("*").alias("n"), F.sum("amount").alias("total_amount")
    )
    top = agg.orderBy(F.desc("n")).first()
    print(f"batch {batch_id}: hottest user_id={top['user_id']} with {top['n']:,} events")


def main() -> None:
    # AQE does not apply to the repartition above, so skew stays visible per batch.
    spark = build_spark("04_streaming_skew_demo", aqe=True, shuffle_partitions=8)
    os.makedirs(LANDING, exist_ok=True)

    stream = (
        spark.readStream
        .schema(SCHEMA)
        .option("maxFilesPerTrigger", 1)  # one landing file per micro-batch
        .json(LANDING)
    )

    query = (
        stream.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT)
        .start()
    )
    print("Streaming started. Run generate_stream.py in another terminal.")
    print("Watch each micro-batch's per-partition counts below. Ctrl+C to stop.\n")
    query.awaitTermination()


if __name__ == "__main__":
    main()
