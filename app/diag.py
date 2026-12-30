import httpx, redis, time, statistics

URL = "http://127.0.0.1:8010/items/2279428/stats?event_date=2017-12-03"
KEY = "cache:item:2017-12-03:2279428"

# 1. 直接打 Redis，绕过 HTTP 层
r = redis.Redis(host="127.0.0.1", port=16379, decode_responses=True)
times = []
for _ in range(200):
    t = time.perf_counter()
    r.get(KEY)
    times.append((time.perf_counter() - t) * 1000)
times.sort()
print(f"Redis GET: P50={statistics.median(times):.2f}ms  P99={times[197]:.2f}ms")

# 2. 同步 httpx 打 HTTP，绕过 asyncio
c = httpx.Client()
times = []
for _ in range(200):
    t = time.perf_counter()
    c.get(URL)
    times.append((time.perf_counter() - t) * 1000)
times.sort()
print(f"HTTP sync: P50={statistics.median(times):.2f}ms  P99={times[197]:.2f}ms")

# 3. asyncio httpx 打 HTTP，复现 benchmark 路径
import asyncio
async def run():
    async with httpx.AsyncClient() as ac:
        times = []
        for _ in range(200):
            t = time.perf_counter()
            await ac.get(URL)
            times.append((time.perf_counter() - t) * 1000)
        times.sort()
        print(f"HTTP async: P50={statistics.median(times):.2f}ms  P99={times[197]:.2f}ms")
asyncio.run(run())