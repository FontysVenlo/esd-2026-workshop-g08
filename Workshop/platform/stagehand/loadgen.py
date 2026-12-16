"""Load generator, run as a separate process so test traffic does not steal CPU from the platform's event loop.

stdin:  {"base": "http://127.0.0.1:7071", "jobs": [{"key", "method", "path", "json", "delay", "retries"}]}
stdout: [{"key", "status", "body", "attempts", "ms"}]
"""
import asyncio
import json
import random
import sys
import time

import httpx


async def main():
    spec = json.loads(sys.stdin.read())
    results = []
    limits = httpx.Limits(max_connections=500, max_keepalive_connections=500)
    async with httpx.AsyncClient(base_url=spec["base"], timeout=40, limits=limits) as client:
        async def run(job):
            await asyncio.sleep(job.get("delay", 0))
            t0 = time.perf_counter()
            status, body, attempts = 0, None, 0
            for attempts in range(1, job.get("retries", 0) + 2):
                try:
                    r = await client.request(job.get("method", "GET"), job["path"], json=job.get("json"))
                except httpx.HTTPError as e:
                    status, body = 0, {"transport_error": str(e)}
                    break
                status = r.status_code
                try:
                    body = r.json()
                except ValueError:
                    body = r.text[:300]
                if status != 429:
                    break
                await asyncio.sleep(random.uniform(0.15, 0.7))
            results.append({"key": job.get("key"), "status": status, "body": body, "attempts": attempts,
                            "ms": round((time.perf_counter() - t0) * 1000, 1)})

        await asyncio.gather(*(run(j) for j in spec["jobs"]))
    sys.stdout.write(json.dumps(results))


if __name__ == "__main__":
    asyncio.run(main())
