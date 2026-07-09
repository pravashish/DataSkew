# Spark Data Skew Demo (Realtime + Batch)

A hands-on PySpark project that **creates**, **detects**, and **fixes** data skew — both
in a batch job and in a realtime Structured Streaming pipeline.

## What is data skew?

Spark splits work into partitions and runs one task per partition. If the data is
distributed unevenly across the *shuffle key* (e.g. one `user_id` produces 80% of the
events), then one task gets most of the rows. That task becomes a **straggler**: the whole
stage waits for it while every other core sits idle. Symptoms:

- One task in a stage runs 10–100x longer than the others.
- Executors are mostly idle; CPU is wasted.
- Out-of-memory errors on the "hot" partition.

## Project layout

| File | What it does |
|------|--------------|
| `src/01_generate_data.py`      | Generates a **skewed** fact table + dimension table as Parquet. |
| `src/02_batch_skew_demo.py`    | Runs a skewed `join`/`groupBy`, prints per-partition counts, and times the straggler (AQE off). |
| `src/03_skew_fixed.py`         | Same workload, fixed two ways: **AQE skew join** and **key salting**. Compares timings. |
| `src/generate_stream.py`       | Continuously drops skewed JSON micro-batches into a landing folder (simulates a realtime feed). |
| `src/04_streaming_skew_demo.py`| Structured Streaming job that reads the feed and exposes per-partition skew **per micro-batch**. |
| `src/spark_common.py`          | Shared `SparkSession` builder (adds Java 17+ `--add-opens` flags). |

## Setup

```powershell
cd D:\Claude\spark-data-skew-demo
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Run — Batch demo (start here)

```powershell
python src/01_generate_data.py        # writes data/fact and data/dim
python src/02_batch_skew_demo.py      # watch one task/partition dominate
python src/03_skew_fixed.py           # watch salting/AQE flatten it out
```

While a job runs, open the **Spark UI** at http://localhost:4040 → *Stages* tab.
Sort tasks by *Duration* — the skewed run shows one task far longer than the rest.

## Run — Realtime streaming demo

Open **two** terminals (both with the venv activated).

Terminal 1 — the feed:
```powershell
python src/generate_stream.py
```

Terminal 2 — the streaming consumer:
```powershell
python src/04_streaming_skew_demo.py
```

Each micro-batch prints the record count landing in each shuffle partition. The hot key
(`user_id = 0`) piles into one partition every batch — that's realtime skew you can watch.

## Reading the results

- **Skewed run**: partition record counts are wildly unequal (e.g. `[800000, 1200, 1100, ...]`).
  The stage's max task time >> median task time.
- **Fixed run**: counts are roughly even; max task time ≈ median. Wall-clock time drops.
=======
# DataSkew
knowing about data Skew and how to see it in Spark UI
