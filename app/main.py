from __future__ import annotations

import asyncio

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse
from redis.exceptions import RedisError

from .service import (
    clear_item_cache,
    clear_ranking_cache,
    get_item_ranking,
    get_item_stats,
    health_status,
    rebuild_ranking,
)

app = FastAPI(
    title="Bigdata Hybrid Storage API",
    version="1.0.0",
    description="Redis + ClickHouse 混合存储查询与缓存服务",
)


@app.get("/health")
def health() -> dict:
    return health_status()


@app.get("/items/{item_id}/stats")
async def item_stats(
    item_id: int,
    event_date: str = Query(
        ...,
        description="事件日期，格式 YYYY-MM-DD",
        examples=["2017-12-03"],
    ),
) -> dict:
    try:
        result = await asyncio.to_thread(
            get_item_stats, event_date, item_id
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    if not result["found"]:
        raise HTTPException(status_code=404, detail=result)

    return result


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def home() -> HTMLResponse:
    return HTMLResponse(
        """
<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <title>Bigdata Hybrid Storage API</title>
  <style>
    body { font-family: Microsoft YaHei, sans-serif; padding: 36px; background: #f5f7fb; }
    a { display: block; margin: 10px 0; color: #2457c5; font-size: 18px; }
    code { background: #e9eef8; padding: 3px 6px; border-radius: 5px; }
  </style>
</head>
<body>
  <h1>Bigdata Hybrid Storage API</h1>
  <p>Swagger 外部 CDN 不可用时，可直接打开以下接口：</p>
  <a href="/health">/health</a>
  <a href="/items/2279428/stats?event_date=2017-12-03">商品统计接口</a>
  <a href="/rankings/items?event_date=2017-12-03&amp;limit=10">热门排行接口</a>
  <a href="/docs">Swagger 文档（网络可用时）</a>
  <a href="/openapi.json">OpenAPI JSON</a>
</body>
</html>
"""
    )


@app.get("/rankings/items")
async def item_ranking(
    event_date: str = Query(
        ...,
        description="事件日期，格式 YYYY-MM-DD",
        examples=["2017-12-03"],
    ),
    limit: int = Query(10, ge=1, le=100),
) -> dict:
    try:
        return await asyncio.to_thread(
            get_item_ranking, event_date, limit
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/cache/rebuild")
def rebuild_cache(
    event_date: str = Query(
        ...,
        description="事件日期，格式 YYYY-MM-DD",
        examples=["2017-12-03"],
    ),
    size: int = Query(1000, ge=1, le=1000),
) -> dict:
    try:
        return rebuild_ranking(event_date, size)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except RedisError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Redis unavailable: {exc}",
        ) from exc


@app.delete("/cache/items/{item_id}")
def delete_item_cache(item_id: int, event_date: str) -> dict:
    try:
        deleted = clear_item_cache(event_date, item_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return {
        "event_date": event_date,
        "item_id": item_id,
        "deleted_keys": deleted,
    }


@app.delete("/cache/ranking")
def delete_ranking_cache(event_date: str) -> dict:
    try:
        deleted = clear_ranking_cache(event_date)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    return {
        "event_date": event_date,
        "deleted_keys": deleted,
    }