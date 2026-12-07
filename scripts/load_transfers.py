import os
import statistics
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
import httpx

base = os.getenv("API_URL", "http://localhost:8000")
token = os.environ["ADMIN_TOKEN"]
sender = os.environ["SENDER_ID"]
receiver = os.environ["RECEIVER_ID"]
count = int(os.getenv("REQUEST_COUNT", "50"))
workers = int(os.getenv("CONCURRENCY", "5"))
headers = {"X-Admin-Token": token}

def one_request(_):
    key = str(uuid.uuid4())
    started = time.perf_counter()
    response = httpx.post(f"{base}/transfers",
        json={"from_account": sender, "to_account": receiver, "amount": "1.00"},
        headers={**headers, "Idempotency-Key": key}, timeout=30)
    elapsed = (time.perf_counter() - started) * 1000
    return response.status_code, elapsed

started = time.perf_counter()
with ThreadPoolExecutor(max_workers=workers) as pool:
    results = list(pool.map(one_request, range(count)))
elapsed = time.perf_counter() - started
latencies = sorted(r[1] for r in results)
errors = [r for r in results if r[0] not in (200, 201)]
p95_index = min(len(latencies) - 1, int(0.95 * len(latencies)))
print({"requests": count, "concurrency": workers, "seconds": round(elapsed, 2),
       "requests_per_second": round(count / elapsed, 2),
       "median_ms": round(statistics.median(latencies), 2),
       "p95_ms": round(latencies[p95_index], 2), "errors": len(errors)})
