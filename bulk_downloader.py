import asyncio, hashlib, json, random, time
from collections import defaultdict
from pathlib import Path
import aiofiles, aiohttp

URLS = [
    "https://httpbin.org/delay/1",
    "https://httpbin.org/status/500",
    "https://httpbin.org/delay/10",
    "https://httpbin.org/bytes/10000",
]
RETRY_CODES = {429, 500, 502, 503}
OUT_DIR, LOG_FILE = Path("downloads"), Path("results.jsonl")


async def fetch(session, url, file_locks):
    start, retries = time.monotonic(), 0
    fname = f"{hashlib.sha256(url.encode()).hexdigest()}.txt"
    for attempt in range(4):
        status, saved, error = None, 0, None
        try:
            async with session.get(url) as resp:
                status = resp.status
                if status in RETRY_CODES:
                    error = f"HTTP {status}"
                elif 200 <= status < 300:
                    async with file_locks[fname], aiofiles.open(OUT_DIR / fname, "wb") as f:
                        async for chunk in resp.content.iter_chunked(65536):
                            await f.write(chunk)
                            saved += len(chunk)
                    break
                else:
                    error = f"HTTP {status}"
                    break
        except (asyncio.TimeoutError, aiohttp.ServerTimeoutError):
            saved, error = 0, "Timeout"
        except aiohttp.ClientError as e:
            saved, error = 0, type(e).__name__
            break
        if attempt < 3:
            retries += 1
            await asyncio.sleep(2 ** attempt)
    return {
        "url": url,
        "status_code": status,
        "bytes_saved": saved,
        "time_taken_sec": round(time.monotonic() - start, 3),
        "retries": retries,
        "error": error,
    }


async def worker(queue, session, log_f, log_lock, file_locks, times, counts):
    while (url := await queue.get()) is not None:
        res = await fetch(session, url, file_locks)
        async with log_lock:
            await log_f.write(json.dumps(res) + "\n")
            times.append(res["time_taken_sec"])
            counts[res["error"] is None] += 1


async def main():
    OUT_DIR.mkdir(exist_ok=True)
    queue, log_lock = asyncio.Queue(maxsize=50), asyncio.Lock()
    file_locks, times, counts = defaultdict(asyncio.Lock), [], {True: 0, False: 0}

    timeout = aiohttp.ClientTimeout(total=8)
    async with aiohttp.ClientSession(timeout=timeout) as session, aiofiles.open(LOG_FILE, "w", encoding="utf-8") as log_f:
        workers = [asyncio.create_task(worker(queue, session, log_f, log_lock, file_locks, times, counts)) for _ in range(15)]
        for _ in range(500):
            await queue.put(random.choice(URLS))
        for _ in range(15):
            await queue.put(None)
        await asyncio.gather(*workers)

    times.sort()
    n = len(times)
    print(f"Total: {n} | Success: {counts[True]} | Fail: {counts[False]} | Avg: {sum(times)/n:.2f}s | P95: {times[int(0.95*(n-1))]:.2f}s")


if __name__ == "__main__":
    asyncio.run(main())