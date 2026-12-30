import asyncio
import statistics
import time
import httpx

URL = "http://127.0.0.1:8010/items/2279428/stats?event_date=2017-12-03"


async def one(client):
    t = time.perf_counter()
    r = await client.get(URL)
    r.raise_for_status()
    return (time.perf_counter() - t) * 1000


async def main():
    limits = httpx.Limits(
        max_connections=300,
        max_keepalive_connections=300,
    )
    async with httpx.AsyncClient(limits=limits, timeout=30.0) as client:
        for conc in [1, 10, 50, 100]:
            sem = asyncio.Semaphore(conc)

            async def limited():
                async with sem:
                    return await one(client)

            start = time.perf_counter()
            results = await asyncio.gather(
                *(limited() for _ in range(conc * 10))
            )
            elapsed = time.perf_counter() - start
            results.sort()
            throughput = conc * 10 / elapsed
            print(
                f"conc={conc:3d}  throughput={throughput:7.1f} req/s  "
                f"P50={statistics.median(results):7.1f}ms  "
                f"P99={results[int(len(results) * 0.99)]:7.1f}ms"
            )


asyncio.run(main())