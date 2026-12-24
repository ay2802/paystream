"""Bulk load test: python -m paystream.loadtest --payments 1000000

The simulator sends one request at a time, which is right for a demo and far too slow for
a million payments. This sends the same traffic from several processes at once, then
reports throughput, latency and how much of the planted fraud was caught.

Each process owns its own customers and sends one customer's payments in order, so the
fraud rules see what they would see from the simulator. It needs SIMULATION_MODE=1 on the
API and DATABASE_URL, to follow progress without a million status requests.
"""

import argparse
import asyncio
import multiprocessing as mp
import os
import random
import sys
import time
import uuid

import aiohttp

from . import config, db
from .simulator import traffic

UNFINISHED = "SELECT count(*) FROM payments WHERE status IN ('PENDING', 'RESERVED')"


async def send_share(url: str, share: int, numbers: range, seed: int, fraud_rate: float, lanes: int, paused):
    """Sends one process's payments over `lanes` parallel connections."""
    queues = [asyncio.Queue(maxsize=50) for _ in range(lanes)]
    labels: list[tuple[str, str]] = []
    retried = 0

    async def lane(http, queue):
        nonlocal retried
        while (item := await queue.get()) is not None:
            label, payment = item
            headers = {"Idempotency-Key": str(uuid.uuid4())}
            # One in 20 requests is sent twice, like a phone retrying on a bad network
            for _ in range(2 if random.random() < 0.05 else 1):
                for attempt in range(60):
                    try:
                        async with http.post(f"{url}/payments", json=payment, headers=headers) as reply:
                            if reply.status < 500:
                                reply.raise_for_status()
                                body = await reply.json()
                                break
                    except (aiohttp.ClientConnectionError, TimeoutError):
                        pass
                    retried += 1
                    await asyncio.sleep(min(0.2 * 2 ** min(attempt, 4), 2))
                else:
                    raise RuntimeError("the API is not answering")
            labels.append((body["payment_id"], label))

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30),
                                     connector=aiohttp.TCPConnector(limit=lanes)) as http:
        tasks = [asyncio.create_task(lane(http, q)) for q in queues]
        for i, (label, payment) in enumerate(traffic(share, random.Random(seed), fraud_rate, numbers)):
            while i % 100 == 0 and paused.is_set():  # the workers are behind: let them catch up
                await asyncio.sleep(0.1)
            # A customer always uses the same lane, so their payments stay in order
            queue = queues[int(payment["payer_id"][4:]) % lanes]
            while queue.full():
                for task in tasks:
                    if task.done():
                        task.result()  # raises what stopped the lane
                await asyncio.sleep(0.005)
            queue.put_nowait((label, payment))
        for queue in queues:
            await queue.put(None)
        await asyncio.gather(*tasks)
    return labels, retried


def sender(out, *args):
    out.put(asyncio.run(send_share(*args)))


def main() -> None:
    args = argparse.ArgumentParser()
    args.add_argument("--url", default="http://localhost:8000")
    args.add_argument("--payments", type=int, default=1_000_000)
    args.add_argument("--processes", type=int, default=4)
    args.add_argument("--lanes", type=int, default=16, help="parallel connections per process")
    args.add_argument("--fraud", type=float, default=0.01)
    args.add_argument("--seed", type=int, default=7)
    args.add_argument("--max-backlog", type=int, default=5000, help="pause sending above this many unfinished")
    args.add_argument("--stall", type=float, default=180, help="give up after this many seconds without progress")
    a = args.parse_args()

    accounts = config.ACCOUNTS
    per_process = accounts // a.processes
    paused, out = mp.Event(), mp.Queue()
    workers = [
        mp.Process(target=sender, args=(
            out, a.url, a.payments // a.processes, range(n * per_process, (n + 1) * per_process),
            a.seed + n, a.fraud, a.lanes, paused), daemon=True)
        for n in range(a.processes)
    ]
    conn = db.connect()
    started_at = conn.execute("SELECT now()").fetchone()[0]
    start = last_print = last_change = time.monotonic()
    for w in workers:
        w.start()

    results, previous = [], None
    while True:
        while not out.empty():
            results.append(out.get())
        if any(w.exitcode not in (None, 0) for w in workers):
            sys.exit("a sender process failed")
        created = conn.execute(  # the planner's estimate is free; the real count is taken at the end
            "SELECT greatest(reltuples, 0)::bigint FROM pg_class WHERE relname = 'payments'").fetchone()[0]
        waiting = conn.execute(UNFINISHED).fetchone()[0]
        if waiting > a.max_backlog:
            paused.set()
        else:
            paused.clear()
        now = time.monotonic()
        if (created, waiting) != previous:
            previous, last_change = (created, waiting), now
        if now - last_print >= 15:
            print(f"{now - start:7.0f}s  about {created:>9,} accepted  {waiting:>6,} in progress", flush=True)
            last_print = now
        if len(results) == len(workers) and waiting == 0:
            break
        if now - last_change > a.stall:
            sys.exit(f"no progress for {a.stall:.0f}s with {waiting} payments unfinished")
        time.sleep(0.5)
    took = time.monotonic() - start
    report(conn, results, started_at, took)


def report(conn, results, started_at, took: float) -> None:
    conn.execute("CREATE TEMP TABLE truth (id uuid PRIMARY KEY, label text)")
    with conn.cursor().copy("COPY truth (id, label) FROM STDIN") as copy:
        for labels, _ in results:
            for row in labels:
                copy.write_row(row)
    total = conn.execute("SELECT count(*) FROM truth").fetchone()[0]
    p50, p95, p99 = conn.execute(
        "SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP "
        "(ORDER BY extract(epoch FROM updated_at - created_at)) FROM payments WHERE created_at >= %s", (started_at,)
    ).fetchone()[0]
    moved = conn.execute("SELECT coalesce(sum(amount_paise), 0) FROM payments WHERE status = 'SETTLED'").fetchone()[0]

    lines = [
        "## Load test result",
        "",
        "| Measure | Value |",
        "|---|---|",
        f"| Payments | {total:,} |",
        f"| Total time, send to last decision | {took / 60:.1f} minutes |",
        f"| Average throughput, end to end | {total / took:,.0f} payments per second |",
        f"| Time per payment (p50 / p95 / p99) | {p50:.2f}s / {p95:.2f}s / {p99:.2f}s |",
        f"| Simulated money settled | Rs {int(moved) / 100:,.0f} |",
        f"| Requests retried | {sum(r for _, r in results):,} |",
        f"| CPU cores on the test machine | {os.cpu_count()} |",
        "",
        "| Traffic | Payments | Declined or sent to review | Outcomes |",
        "|---|---|---|---|",
    ]
    rows = conn.execute(
        "SELECT t.label, p.status, count(*) FROM truth t JOIN payments p USING (id) GROUP BY 1, 2 ORDER BY 1, 2"
    ).fetchall()
    by_label: dict[str, dict[str, int]] = {}
    for label, status, n in rows:
        by_label.setdefault(label, {})[status] = n
    for label, counts in by_label.items():
        n = sum(counts.values())
        flagged = counts.get("DECLINED", 0) + counts.get("IN_REVIEW", 0)
        lines.append(f"| {label} | {n:,} | {flagged:,} ({flagged / n:.1%}) | "
                     + ", ".join(f"{s} {c:,}" for s, c in counts.items()) + " |")
    text = "\n".join(lines)
    print("\n" + text)
    if summary := os.getenv("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as f:
            f.write(text + "\n")


if __name__ == "__main__":
    main()
