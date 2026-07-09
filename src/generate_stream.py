"""Simulate a realtime feed: drop a skewed JSON micro-batch into the landing folder
every second. The Structured Streaming job (04) picks these up as they appear.

Run this in its own terminal; stop with Ctrl+C.
"""
import json
import os
import random
import time
import uuid

LANDING = os.path.join(os.path.dirname(__file__), "..", "stream_landing")
ROWS_PER_BATCH = 20_000
N_USERS = 5_000
HOT_FRACTION = 0.80   # 80% of every micro-batch belongs to user_id=0


def main() -> None:
    os.makedirs(LANDING, exist_ok=True)
    print(f"Writing skewed micro-batches to {LANDING} (Ctrl+C to stop)...")
    batch = 0
    while True:
        rows = []
        for _ in range(ROWS_PER_BATCH):
            user_id = 0 if random.random() < HOT_FRACTION else random.randint(1, N_USERS)
            rows.append({
                "event_id": str(uuid.uuid4()),
                "user_id": user_id,
                "amount": round(random.random() * 100, 2),
            })
        # Write to a temp name then rename, so the streaming reader never sees a partial file.
        tmp = os.path.join(LANDING, f".batch_{batch:06d}.json.tmp")
        final = os.path.join(LANDING, f"batch_{batch:06d}.json")
        with open(tmp, "w") as f:
            for r in rows:
                f.write(json.dumps(r) + "\n")
        os.replace(tmp, final)
        print(f"batch {batch:06d}: wrote {ROWS_PER_BATCH:,} rows ({int(HOT_FRACTION*100)}% hot key)")
        batch += 1
        time.sleep(1.0)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nstopped.")
