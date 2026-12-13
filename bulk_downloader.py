import asyncio  # Core Python library for running tasks concurrently (async/await)
import hashlib  # Used to turn a URL into a fixed-length SHA256 hash string
import json  # Converts Python dictionaries into JSON text for the log file
import random  # Picks a random URL from our list
import time  # Measures how long each download takes
from collections import defaultdict  # Automatically creates a default value (a Lock) for new keys
from pathlib import Path  # Clean, cross-platform way to work with file and folder paths

import aiofiles  # Lets us read/write files asynchronously without blocking other tasks
import aiohttp  # Lets us make HTTP requests asynchronously

URLS = [  # The 4 test URLs we will randomly choose from
    "https://httpbin.org/delay/1",  # Takes 1 second to respond (succeeds)
    "https://httpbin.org/status/500",  # Always returns HTTP 500 error (triggers retries)
    "https://httpbin.org/delay/10",  # Takes 10 seconds to respond (triggers our 8s timeout)
    "https://httpbin.org/bytes/10000",  # Returns 10,000 random bytes (succeeds)
]
RETRY_CODES = {429, 500, 502, 503}  # HTTP status codes that mean "temporary failure, try again"
OUT_DIR = Path("downloads")  # Folder where downloaded .txt files will be saved
LOG_FILE = Path("results.jsonl")  # File where one JSON line per URL will be logged


async def fetch(session, sem, url, file_locks):  # Downloads a single URL with timeout and retries
    start = time.monotonic()  # Record start time using a steady clock that never jumps backwards
    filename = hashlib.sha256(url.encode()).hexdigest() + ".txt"  # Turn URL into a safe SHA256 filename + .txt
    filepath = OUT_DIR / filename  # Build full path like downloads/<hash>.txt
    status, saved, error, retries = None, 0, None, 0  # Initialize tracking variables for this URL

    for attempt in range(4):  # Try up to 4 times total: 1 initial attempt + 3 retries (0, 1, 2, 3)
        status, saved, error = None, 0, None  # Reset per-attempt values before each try
        try:  # Watch for errors like timeouts or network failures
            async with sem:  # Wait for a free slot (max 15 downloads running at the same time)
                timeout = aiohttp.ClientTimeout(total=8)  # Set max allowed time for this request to 8 seconds
                async with session.get(url, timeout=timeout) as resp:  # Send the HTTP GET request and get response
                    status = resp.status  # Save the HTTP status code (e.g., 200, 500)
                    if status in RETRY_CODES:  # Check if the server returned a retryable error (429/500/502/503)
                        error = f"HTTP {status}"  # Record the error message (and let the loop retry)
                    elif 200 <= status < 300:  # Check if the status code means success (200-299)
                        async with file_locks[filename]:  # Lock this specific filename so two workers don't write to it at once
                            async with aiofiles.open(filepath, "wb") as f:  # Open file asynchronously in write-binary mode
                                async for chunk in resp.content.iter_chunked(65536):  # Stream response in 64 KB pieces to save RAM
                                    await f.write(chunk)  # Write each 64 KB piece to disk
                                    saved += len(chunk)  # Add the number of bytes written to our total
                        break  # Download succeeded, so exit the retry loop early
                    else:  # Any other status (like 404 Not Found) shouldn't be retried
                        error = f"HTTP {status}"  # Record the error message
                        break  # Stop trying this URL
        except (asyncio.TimeoutError, aiohttp.ServerTimeoutError):  # Catch if the request took longer than 8 seconds
            saved = 0  # Ensure saved bytes is 0 since download didn't complete
            error = "Timeout"  # Record that a timeout happened (and let the loop retry)
        except aiohttp.ClientError as e:  # Catch other network/connection errors
            saved = 0  # Reset saved bytes to 0
            error = type(e).__name__  # Save the error's class name (e.g., ClientConnectorError)
            break  # Stop retrying for non-timeout client errors

        if attempt < 3:  # If we still have retries left (attempts 0, 1, 2)
            retries += 1  # Increment our retry counter
            await asyncio.sleep(2 ** attempt)  # Wait before retrying: 2^0=1s, 2^1=2s, 2^2=4s

    return {  # Return a dictionary summarizing everything that happened for this URL
        "url": url,  # The URL that was requested
        "status_code": status,  # Final HTTP status code (or None if it timed out)
        "bytes_saved": saved,  # Total bytes written to disk
        "time_taken_sec": round(time.monotonic() - start, 3),  # Total seconds spent (rounded to 3 decimals)
        "retries": retries,  # How many times we retried (0 to 3)
        "error": error,  # Error message if it failed, or None if it succeeded
    }


async def worker(queue, session, sem, log_lock, file_locks, times, counts):  # Worker task that pulls URLs from the queue
    while (url := await queue.get()) is not None:  # Wait for a URL from the queue; stop if we receive None (the stop signal)
        try:  # Make sure queue.task_done() always runs even if something unexpected happens
            res = await fetch(session, sem, url, file_locks)  # Download the URL and get its result dictionary
            async with log_lock:  # Wait until no other worker is writing to results.jsonl or updating shared stats
                async with aiofiles.open(LOG_FILE, "a", encoding="utf-8") as f:  # Open results.jsonl in append mode
                    await f.write(json.dumps(res) + "\n")  # Write the result as one JSON line plus a newline
                times.append(res["time_taken_sec"])  # Save how long this URL took for final stats
                counts["ok" if res["error"] is None else "fail"] += 1  # Add 1 to 'ok' if no error, else add 1 to 'fail'
        finally:  # Runs whether try succeeded or failed
            queue.task_done()  # Tell the queue this item is finished
    queue.task_done()  # Mark the None stop-signal itself as done before exiting the worker


async def main():  # Main async function that sets everything up and runs the downloader
    OUT_DIR.mkdir(exist_ok=True)  # Create the 'downloads' folder if it doesn't already exist
    LOG_FILE.write_text("")  # Create (or clear) results.jsonl so it starts empty for this run

    queue = asyncio.Queue(maxsize=50)  # Queue that holds up to 50 URLs at once (creates backpressure so RAM stays low)
    sem = asyncio.Semaphore(15)  # Limits concurrent active downloads to 15
    log_lock = asyncio.Lock()  # Lock so only one worker writes to results.jsonl and stats at a time
    file_locks = defaultdict(asyncio.Lock)  # Automatically creates a separate Lock per filename
    times = []  # List to store time taken for each of the 500 URLs
    counts = {"ok": 0, "fail": 0}  # Dictionary to count total successes and failures

    async with aiohttp.ClientSession() as session:  # Open one shared HTTP session (reuses connections efficiently)
        workers = [  # Create 15 background worker tasks that start waiting on the queue right away
            asyncio.create_task(worker(queue, session, sem, log_lock, file_locks, times, counts))
            for _ in range(15)  # Repeat 15 times to create 15 workers
        ]

        for _ in range(500):  # Loop 500 times to feed 500 URLs
            await queue.put(random.choice(URLS))  # Add a random URL to the queue (pauses here if queue has 50 items)
        for _ in range(15):  # Loop 15 times (once per worker)
            await queue.put(None)  # Put a None stop-signal into the queue so each worker knows when to quit

        await asyncio.gather(*workers)  # Wait until all 15 workers have finished processing and exited

    times.sort()  # Sort all 500 durations from fastest to slowest so we can find P95
    total = len(times)  # Total number of URLs processed (500)
    avg = sum(times) / total  # Calculate average time per URL
    p95 = times[int(0.95 * (total - 1))]  # Get the 95th percentile time (95% of URLs finished at or below this time)
    print(f"Total: {total} | Success: {counts['ok']} | Fail: {counts['fail']} | Avg: {avg:.2f}s | P95: {p95:.2f}s")  # Print summary


if __name__ == "__main__":  # Only run main() if this file is executed directly (not imported by another script)
    asyncio.run(main())  # Start Python's async event loop and run main() until it finishes