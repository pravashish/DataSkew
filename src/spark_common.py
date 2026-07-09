"""Shared helpers for the data-skew demo.

The `--add-opens` java options are required to run modern Spark on Java 17+ (this
machine has Java 19). Without them you get `InaccessibleObjectException` during shuffle.
"""
import os
import sys

# --- Windows: point Spark at the bundled winutils.exe / hadoop.dll ---------------
# Spark needs Hadoop's native Windows helpers to read/write files. We ship them under
# ./hadoop/bin so no global install or env setup is required.
if sys.platform == "win32":
    _HADOOP_HOME = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "hadoop"))
    if os.path.isdir(_HADOOP_HOME):
        os.environ.setdefault("HADOOP_HOME", _HADOOP_HOME)
        os.environ.setdefault("hadoop.home.dir", _HADOOP_HOME)
        _bin = os.path.join(_HADOOP_HOME, "bin")
        if _bin not in os.environ.get("PATH", ""):
            os.environ["PATH"] = _bin + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession

# JVM modules Spark needs to reflectively access on Java 17+.
_JAVA17_OPENS = " ".join(
    f"--add-opens=java.base/{pkg}=ALL-UNNAMED"
    for pkg in (
        "java.lang",
        "java.lang.invoke",
        "java.io",
        "java.net",
        "java.nio",
        "java.util",
        "java.util.concurrent",
        "java.util.concurrent.atomic",
        "sun.nio.ch",
        "sun.security.action",
    )
)


def build_spark(app_name: str, aqe: bool = True, shuffle_partitions: int = 8) -> SparkSession:
    """Create a local SparkSession tuned for a small, observable skew demo.

    Args:
        app_name: name shown in the Spark UI.
        aqe: enable Adaptive Query Execution (set False to *see* raw skew).
        shuffle_partitions: kept small so per-partition counts are easy to read.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[4]")  # 4 cores -> 4 tasks run in parallel, stragglers stand out
        .config("spark.sql.shuffle.partitions", shuffle_partitions)
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
        .config("spark.driver.extraJavaOptions", _JAVA17_OPENS)
        .config("spark.executor.extraJavaOptions", _JAVA17_OPENS)
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def print_partition_counts(df, title: str) -> None:
    """Print how many rows landed in each physical partition — the direct view of skew."""
    from pyspark.sql.functions import spark_partition_id, count

    counts = (
        df.withColumn("pid", spark_partition_id())
        .groupBy("pid")
        .agg(count("*").alias("rows"))
        .orderBy("pid")
        .collect()
    )
    rows = [r["rows"] for r in counts]
    print(f"\n=== {title} ===")
    for r in counts:
        bar = "#" * int(40 * r["rows"] / max(rows)) if rows else ""
        print(f"  partition {r['pid']:>2}: {r['rows']:>10,}  {bar}")
    if rows:
        print(f"  max/median ratio: {max(rows) / (sorted(rows)[len(rows)//2] or 1):.1f}x  "
              f"(1.0x = perfectly even, higher = more skewed)")
