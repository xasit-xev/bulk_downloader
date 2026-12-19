
import aiohttp
import aiofiles
import asyncio
import os
import hashlib
import json
import random
import time

urls = [
    random.choice([
        "https://httpbin.org/delay/1",
        "https://httpbin.org/status/500",
        "https://httpbin.org/delay/10",
        "https://httpbin.org/bytes/10000"
    ])
    for _ in range(500)
]


# 1. Download one URL
async def download(url, session):

    name = hashlib.sha256(url.encode()).hexdigest() + ".txt"

    async with session.get(url) as response:
        response.raise_for_status()

        data = await response.read()

        async with aiofiles.open("downloads/" + name, "wb") as file:
            await file.write(data)

        return response.status, len(data)


# 2. Process URLs with retries
async def process(url, session):

    start = time.time()

    for retry in range(4):
        try:
            status, size = await download(url, session)

            result = {
                "url": url,
                "status_code": status,
                "bytes_saved": size,
                "time_taken_sec": round(time.time() - start, 2),
                "retries": retry,
                "error": None
            }
            break

        except (asyncio.TimeoutError, aiohttp.ClientResponseError) as e:
            if retry == 3:
                result = {
                    "url": url,
                    "status_code": None,
                    "bytes_saved": 0,
                    "time_taken_sec": round(time.time() - start, 2),
                    "retries": retry,
                    "error": str(e)
                }
            else:
                await asyncio.sleep(2 ** retry)

    async with aiofiles.open("results.jsonl", "a") as file:
        await file.write(json.dumps(result) + "\n")


# 3. Worker
async def worker(queue, session, semaphore):

    while True:
        url = await queue.get()

        async with semaphore:
            await process(url, session)

        queue.task_done()


# 4. Main
async def main():

    os.makedirs("downloads", exist_ok=True)
    open("results.jsonl", "w").close()

    queue = asyncio.Queue(maxsize=50)
    semaphore = asyncio.Semaphore(15)

    timeout = aiohttp.ClientTimeout(total=8)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        workers = [
            asyncio.create_task(worker(queue, session, semaphore))
            for _ in range(15)
        ]

        for url in urls:
            await queue.put(url)

        await queue.join()

        for task in workers:
            task.cancel()

    print("All downloads completed!")


asyncio.run(main())
