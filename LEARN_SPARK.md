# Spark From Zero → Debugging Data Skew

You don't need to know anything about Spark to follow this. Read top to bottom.

---

## Part 1 — What is Spark, in plain words

Imagine you have a **spreadsheet with 2 billion rows**. Your laptop can't open it. Spark's
job is to split that data into chunks, hand each chunk to a different worker, let them all
work **at the same time**, then combine the answers.

That's it. Spark = "split the data, process the chunks in parallel, combine."

Four words you need, with a kitchen analogy 🍳:

| Spark word | What it means | Kitchen analogy |
|------------|---------------|-----------------|
| **Partition** | One chunk of your data | One basket of vegetables |
| **Task** | The work done on ONE partition | One cook chopping one basket |
| **Executor / core** | A worker that runs tasks | One cook |
| **Stage** | A group of tasks that can run in parallel | "Everyone chop your basket now" |

If you have 4 cooks and 4 equal baskets, everyone finishes together. Fast. 

**Data skew** is when the baskets are *not* equal — one cook gets a basket with 1.6 million
vegetables and the other three get 50,000 each. Three cooks finish and stand around idle
while the fourth cook is still chopping for ages. The whole kitchen waits for the slow cook.

**That slow cook is the entire problem this project demonstrates.**

---

## Part 2 — Why does a basket get huge? The "shuffle"

Some operations need Spark to **regroup** all the data by a key. Examples:
- `groupBy("user_id")` — "put all rows for the same user together"
- `join` on `user_id` — "match rows from two tables by user"

To group all rows for `user_id = 0` together, Spark must physically move them into the
**same partition (basket)**. This movement is called a **shuffle**.

Here's the trap: if 80% of your rows have `user_id = 0` (one power-user, a bot, or a bunch
of `NULL`s), then **80% of your data lands in ONE basket**. One cook, one giant basket.
Skew.

Real-world causes of a hot key:
- A default/`NULL` value used for millions of rows.
- One celebrity account, one huge customer, one busy store.
- A bot generating most of the traffic.

---

## Part 3 — The 3-step debugging loop (the actual skill)

Every skew investigation is the same three steps. Learn this loop and you can debug skew
anywhere.

### Step 1 — SEE the symptom: "one task is really slow"

Run the skewed job:
```powershell
cd D:\Claude\spark-data-skew-demo
.\.venv\Scripts\Activate.ps1
python src/02_batch_skew_demo.py
```
While it runs, open your browser to **http://localhost:4040** — this is the **Spark UI**,
Spark's built-in dashboard. It only exists while a job is running.

1. Click the **Stages** tab at the top.
2. Click the stage that has a shuffle (it'll be running / recently finished).
3. Scroll to the **"Summary Metrics for Tasks"** table.
4. Look at the **Duration** row. Compare the **Max** column to the **Median** column.

> 🔎 **The tell:** if Max Duration is WAY bigger than Median (e.g. Max 3s, Median 0.1s),
> you have skew. Healthy jobs have Max ≈ Median (all cooks finish together).

Also look at **"Shuffle Read Size"** in that same table — Max >> Median means one task
*received* far more data. That's the giant basket.

Scroll further to the per-task list, sort by **Duration** — you'll literally see one row
at the top taking forever while the rest are instant.

### Step 2 — FIND the cause: "which key is fat, and how lopsided is it?"

The Spark UI tells you a task is slow. Now prove *why* in code. Open
[src/spark_common.py](src/spark_common.py) and look at `print_partition_counts()` — it's
your debugging probe. It counts how many rows are in each partition:

```
=== Rows per partition after shuffle by user_id (SKEWED) ===
  partition  0:     52,280  #
  partition  1:     51,474  #
  ...
  partition  7:  1,646,633  ########################################
  max/median ratio: 32.5x
```

Partition 7 has 32x more rows than the rest. **That's the smoking gun.** In your own jobs,
the equivalent question is always: `df.groupBy(myKey).count().orderBy(desc("count"))` —
which key value dominates? Here it's `user_id = 0` with 80% of all rows (you saw this in
step 01's output).

### Step 3 — FIX it, and confirm the fix

```powershell
python src/03_skew_fixed.py
```
Two fixes are shown. Both make the baskets even again:

**Fix A — AQE (Adaptive Query Execution).** One config line:
`spark.sql.adaptive.skewJoin.enabled = true`. Spark 3 notices the giant partition *at
runtime* and automatically splits it into smaller pieces. Free, no code change. Always try
this first. (See `build_spark(aqe=True)` in `spark_common.py`.)

**Fix B — Salting (the manual classic).** Read `run_salted()` in
[src/03_skew_fixed.py](src/03_skew_fixed.py). The idea in one sentence: **add a random
number 0–15 to the hot key so it splits into 16 smaller baskets, aggregate those, then
combine.**

```
Before salting:  user_id=0  →  one basket of 1,600,000
After salting:   user_id=0 + salt 0..15  →  16 baskets of ~100,000 each
```
You aggregate twice: first by `(user_id, salt)` (even baskets, runs fast in parallel),
then a tiny second pass by `user_id` to merge the 16 partial answers. Confirm the fix by
re-reading the partition counts it prints — they're now even — and comparing the wall-clock
time to step 02.

---

## Part 4 — The realtime version (same idea, live data)

"Realtime" means data arrives continuously instead of sitting in a file. Spark's tool for
this is **Structured Streaming**: it runs your logic on small batches of freshly-arrived
data over and over ("micro-batches").

Open **two** terminals (both run `.\.venv\Scripts\Activate.ps1` first):

```powershell
# Terminal 1 — the live feed (drops a new file every second)
python src/generate_stream.py
```
```powershell
# Terminal 2 — Spark consumes each new file as it lands
python src/04_streaming_skew_demo.py
```

Every second you'll see the per-partition counts for that micro-batch — and the hot key
piles into one partition **every single batch**. That's skew happening live. Same disease,
streaming context. Press Ctrl+C in both to stop.

---

## Part 5 — Cheat sheet to remember

- Spark = split data into **partitions**, process with parallel **tasks**, combine.
- A **shuffle** (from `groupBy`/`join`) regroups data by key.
- **Skew** = one key has most of the rows → one giant partition → one slow task → whole job waits.
- **Debug loop:** ① Spark UI (Max vs Median duration) → ② count rows per key/partition → ③ fix with AQE or salting → confirm.
- **Spark UI** lives at http://localhost:4040 *only while a job runs*.
- First fix to try is always **AQE**; **salting** is the manual fallback when AQE isn't enough.

Now go run `02` and `03` and watch the numbers change. That's the whole lesson.
