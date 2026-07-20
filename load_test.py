import argparse
import asyncio
import time
import math
from datetime import datetime
from typing import List, Dict, Any
import httpx



async def submit_batch(client: httpx.AsyncClient, url: str, jobs_chunk: list, semaphore: asyncio.Semaphore) -> Dict[str, Any]:
    async with semaphore:
        start_t = time.perf_counter()
        try:
            response = await client.post(f"{url}/jobs/batch", json={"jobs": jobs_chunk}, timeout=30.0)
            end_t = time.perf_counter()
            if response.status_code == 200:
                data = response.json()
                created = [j["id"] for j in data.get("jobs", [])]
                return {
                    "job_ids": created,
                    "submit_time": start_t,
                    "response_time": end_t,
                    "success": True
                }
            else:
                return {"job_ids": [], "submit_time": start_t, "response_time": end_t, "success": False, "error": response.text}
        except Exception as e:
            end_t = time.perf_counter()
            return {"job_ids": [], "submit_time": start_t, "response_time": end_t, "success": False, "error": str(e)}


async def submit_single(client: httpx.AsyncClient, url: str, job_payload: dict, semaphore: asyncio.Semaphore) -> Dict[str, Any]:
    async with semaphore:
        start_t = time.perf_counter()
        try:
            response = await client.post(f"{url}/jobs", json=job_payload, timeout=30.0)
            end_t = time.perf_counter()
            if response.status_code == 200:
                data = response.json()
                return {
                    "id": data["id"],
                    "submit_time": start_t,
                    "response_time": end_t,
                    "success": True
                }
            else:
                return {"id": None, "submit_time": start_t, "response_time": end_t, "success": False, "error": response.text}
        except Exception as e:
            end_t = time.perf_counter()
            return {"id": None, "submit_time": start_t, "response_time": end_t, "success": False, "error": str(e)}


async def monitor_jobs(client: httpx.AsyncClient, url: str, total_jobs: int) -> Dict[str, Any]:
    poll_start = time.perf_counter()
    while True:
        try:
            res = await client.get(f"{url}/jobs/stats", timeout=10.0)
            if res.status_code == 200:
                st = res.json()
                if st["total"] >= total_jobs and st["queued"] == 0 and st["running"] == 0:
                    break
        except Exception:
            pass
        await asyncio.sleep(0.05)

    poll_end = time.perf_counter()

    # Fetch final details for latency calculations
    res = await client.get(f"{url}/jobs?limit=10000", timeout=30.0)
    completed = {}
    if res.status_code == 200:
        job_list = res.json()
        for j in job_list:
            status = j["status"]
            if status in ("succeeded", "failed", "dead_letter", "blocked"):
                completed[j["id"]] = {
                    "status": status,
                    "created_at": j.get("created_at"),
                    "started_at": j.get("started_at"),
                    "finished_at": j.get("finished_at")
                }

    return {"completed": completed, "duration": poll_end - poll_start}




def calculate_percentile(values: List[float], percentile: float) -> float:
    if not values:
        return 0.0
    sorted_v = sorted(values)
    k = (len(sorted_v) - 1) * (percentile / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_v[int(k)]
    d0 = sorted_v[int(f)] * (c - k)
    d1 = sorted_v[int(c)] * (k - f)
    return d0 + d1


async def run_load_test(url: str, total_jobs: int, concurrency: int, worker_count: int, task_name: str, use_batch: bool):
    print("=" * 70)
    print(f"   MINI TASK SCHEDULER - HIGH SPEED BENCHMARK")
    print(f"   Target URL    : {url}")
    print(f"   Total Jobs    : {total_jobs}")
    print(f"   Worker Count  : {worker_count}")
    print("=" * 70)

    semaphore = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(max_keepalive_connections=100, max_connections=200)

    async with httpx.AsyncClient(limits=limits) as client:
        try:
            await client.delete(f"{url}/jobs", timeout=10.0)
        except Exception:
            pass

        print(f"\n[1/2] Submitting {total_jobs} jobs...")

        sub_start = time.perf_counter()

        job_map = {}
        all_job_ids = []

        if use_batch:
            chunk_size = 500
            chunks = []
            for i in range(0, total_jobs, chunk_size):
                chunk_jobs = [
                    {
                        "task_name": task_name,
                        "args": {"seconds": 0},
                        "priority": (i + j) % 10,
                        "max_retries": 3,
                        "depends_on": []
                    }
                    for j in range(min(chunk_size, total_jobs - i))
                ]
                chunks.append(chunk_jobs)

            tasks = [submit_batch(client, url, chk, semaphore) for chk in chunks]
            batch_results = await asyncio.gather(*tasks)
            sub_end = time.perf_counter()

            for res in batch_results:
                if res["success"]:
                    for jid in res["job_ids"]:
                        job_map[jid] = res["submit_time"]
                        all_job_ids.append(jid)
        else:
            tasks = []
            for i in range(total_jobs):
                payload = {
                    "task_name": task_name,
                    "args": {"seconds": 0},
                    "priority": i % 10,
                    "max_retries": 3,
                    "depends_on": []
                }
                tasks.append(submit_single(client, url, payload, semaphore))
            results = await asyncio.gather(*tasks)
            sub_end = time.perf_counter()
            for r in results:
                if r["success"] and r["id"]:
                    job_map[r["id"]] = r["submit_time"]
                    all_job_ids.append(r["id"])

        sub_duration = sub_end - sub_start
        sub_throughput = len(all_job_ids) / sub_duration if sub_duration > 0 else 0

        print(f"     Submitted {len(all_job_ids)} jobs in {sub_duration:.2f}s ({sub_throughput:.1f} jobs/sec)")

        print(f"\n[2/2] Processing jobs with {worker_count} workers...")
        proc_start = time.perf_counter()
        monitor_res = await monitor_jobs(client, url, len(all_job_ids))
        proc_end = time.perf_counter()

        proc_duration = proc_end - sub_start

        completed_map = monitor_res["completed"]

        succeeded_count = sum(1 for j in completed_map.values() if j["status"] == "succeeded")
        failed_count = sum(1 for j in completed_map.values() if j["status"] in ("failed", "dead_letter", "blocked"))
        total_finished = len(completed_map)

        completion_throughput = total_finished / (proc_end - proc_start) if (proc_end - proc_start) > 0 else 0
        overall_throughput = total_finished / proc_duration if proc_duration > 0 else 0
        failure_rate = (failed_count / total_jobs * 100.0) if total_jobs > 0 else 0.0

        latencies = []
        for jid, comp_info in completed_map.items():
            if comp_info.get("finished_at") and comp_info.get("created_at"):
                try:
                    c_str = comp_info["created_at"].replace("Z", "+00:00")
                    f_str = comp_info["finished_at"].replace("Z", "+00:00")
                    c_dt = datetime.fromisoformat(c_str)
                    f_dt = datetime.fromisoformat(f_str)
                    lat_ms = (f_dt - c_dt).total_seconds() * 1000.0
                    if lat_ms >= 0:
                        latencies.append(lat_ms)
                except Exception:
                    pass


        p50 = calculate_percentile(latencies, 50)
        p95 = calculate_percentile(latencies, 95)
        p99 = calculate_percentile(latencies, 99)

        print("\n" + "=" * 70)
        print("                  LOAD TEST SUMMARY RESULTS")
        print("=" * 70)
        print(f"  Total Pipeline Time   : {proc_duration:.2f} sec")
        print(f"  Submission Speed      : {sub_throughput:.1f} jobs/sec")
        print(f"  Completion Speed      : {completion_throughput:.1f} jobs/sec")
        print(f"  Overall Throughput    : {overall_throughput:.1f} jobs/sec")
        print(f"  Latency p50           : {p50:.2f} ms")
        print(f"  Latency p95           : {p95:.2f} ms")
        print(f"  Latency p99           : {p99:.2f} ms")
        print(f"  Failure Rate          : {failure_rate:.2f}% ({failed_count}/{total_jobs})")
        print("=" * 70)

        print("\n### Benchmarking Comparison Table:\n")
        print("| Workers | Total Jobs | Submission Rate (jobs/s) | Completion Rate (jobs/s) | p50 Latency (ms) | p95 Latency (ms) | p99 Latency (ms) | Failure Rate |")
        print("|:-------:|:----------:|:------------------------:|:-----------------------:|:----------------:|:----------------:|:----------------:|:------------:|")
        print(f"| {worker_count:<7} | {total_jobs:<10} | {sub_throughput:<24.1f} | {completion_throughput:<23.1f} | {p50:<16.1f} | {p95:<16.1f} | {p99:<16.1f} | {failure_rate:<11.2f}% |")
        print("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mini Task Scheduler Load Tester")
    parser.add_argument("--url", default="http://localhost:8000", help="FastAPI API base URL")
    parser.add_argument("--jobs", type=int, default=5000, help="Number of jobs to submit")
    parser.add_argument("--concurrency", type=int, default=50, help="Concurrent HTTP requests")
    parser.add_argument("--workers", type=int, default=4, help="Worker count")
    parser.add_argument("--task", default="sleep", help="Task name")
    parser.add_argument("--batch", action="store_true", default=True, help="Use batch submission for high throughput")

    args = parser.parse_args()

    asyncio.run(run_load_test(
        url=args.url,
        total_jobs=args.jobs,
        concurrency=args.concurrency,
        worker_count=args.workers,
        task_name=args.task,
        use_batch=args.batch
    ))
