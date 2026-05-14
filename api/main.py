"""
Redis + FastAPI — 4 fases integradas
=====================================
Fase 02 — Cache com TTL e header X-Cache
Fase 03 — Fila produtor/consumidor (LPUSH)
Fase 04 — Contador INCR + Rate Limiting por IP
"""

import json
import os
import time
import uuid
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse

# ──────────────────────────────────────────────────────────────
# Setup
# ──────────────────────────────────────────────────────────────
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")

# Constantes
CACHE_TTL        = 30          # segundos — Fase 02
QUEUE_NAME       = "orders"    # lista Redis — Fase 03
RATE_LIMIT_MAX   = 10          # requisições — Fase 04
RATE_LIMIT_WIN   = 60          # janela em segundos — Fase 04
REQUEST_CTR_KEY  = "global:requests"  # Fase 04

app = FastAPI(title="Redis Demo", version="1.0.0")
pool = aioredis.ConnectionPool.from_url(REDIS_URL, decode_responses=True)


async def get_redis() -> aioredis.Redis:
    return aioredis.Redis(connection_pool=pool)


# ──────────────────────────────────────────────────────────────
# Fase 04 — Middleware: contador global + rate limit por IP
# ──────────────────────────────────────────────────────────────
@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    r = await get_redis()
    client_ip = request.client.host

    # ── contador global de requisições (INCR atômico) ──
    total = await r.incr(REQUEST_CTR_KEY)

    # ── rate limiting por IP com janela deslizante ──
    rate_key = f"rate:{client_ip}"
    pipe = r.pipeline()
    pipe.incr(rate_key)
    pipe.ttl(rate_key)
    count, ttl = await pipe.execute()

    if count == 1:                              # primeira req na janela
        await r.expire(rate_key, RATE_LIMIT_WIN)
        ttl = RATE_LIMIT_WIN

    remaining = max(RATE_LIMIT_MAX - count, 0)

    if count > RATE_LIMIT_MAX:
        return JSONResponse(
            status_code=429,
            content={
                "error": "Rate limit excedido",
                "limit": RATE_LIMIT_MAX,
                "window_seconds": RATE_LIMIT_WIN,
                "retry_after": ttl,
            },
            headers={
                "X-RateLimit-Limit":     str(RATE_LIMIT_MAX),
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset":     str(ttl),
                "Retry-After":           str(ttl),
            },
        )

    response = await call_next(request)

    # injeta headers de rate limit em toda resposta
    response.headers["X-RateLimit-Limit"]     = str(RATE_LIMIT_MAX)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    response.headers["X-RateLimit-Reset"]     = str(ttl)
    response.headers["X-Total-Requests"]      = str(total)
    return response


# ──────────────────────────────────────────────────────────────
# Utilitário de simulação de dados externos
# ──────────────────────────────────────────────────────────────
async def _fetch_product_from_db(product_id: str) -> dict[str, Any]:
    """Simula uma consulta lenta ao banco de dados (200 ms)."""
    await __import__("asyncio").sleep(0.2)
    return {
        "id": product_id,
        "name": f"Produto {product_id.upper()}",
        "price": round(hash(product_id) % 10000 / 100, 2),
        "stock": abs(hash(product_id)) % 200,
        "generated_at": time.time(),
    }


# ──────────────────────────────────────────────────────────────
# Fase 02 — Cache com TTL e header X-Cache: HIT / MISS
# ──────────────────────────────────────────────────────────────
@app.get("/products/{product_id}")
async def get_product(product_id: str, response: Response):
    """
    Retorna dados de um produto.
    - X-Cache: MISS → buscou no banco e gravou no Redis (TTL 30 s)
    - X-Cache: HIT  → retornou direto do Redis (latência << banco)
    """
    r = await get_redis()
    cache_key = f"product:{product_id}"

    start = time.monotonic()
    cached = await r.get(cache_key)
    elapsed_ms = (time.monotonic() - start) * 1000

    if cached:
        data = json.loads(cached)
        response.headers["X-Cache"]        = "HIT"
        response.headers["X-Cache-TTL"]    = str(await r.ttl(cache_key))
        response.headers["X-Latency-Ms"]   = f"{elapsed_ms:.2f}"
        return {"source": "cache", **data}

    # MISS — consulta "banco" e armazena no Redis
    start = time.monotonic()
    data = await _fetch_product_from_db(product_id)
    elapsed_ms = (time.monotonic() - start) * 1000

    await r.set(cache_key, json.dumps(data), ex=CACHE_TTL)

    response.headers["X-Cache"]      = "MISS"
    response.headers["X-Cache-TTL"]  = str(CACHE_TTL)
    response.headers["X-Latency-Ms"] = f"{elapsed_ms:.2f}"
    return {"source": "database", **data}


@app.delete("/products/{product_id}/cache")
async def invalidate_cache(product_id: str):
    """Invalida manualmente o cache de um produto."""
    r = await get_redis()
    deleted = await r.delete(f"product:{product_id}")
    return {"invalidated": bool(deleted), "product_id": product_id}


# ──────────────────────────────────────────────────────────────
# Fase 03 — Fila: produtor (LPUSH)
# ──────────────────────────────────────────────────────────────
@app.post("/orders", status_code=202)
async def create_order(payload: dict):
    """
    Empurra um pedido na fila Redis via LPUSH.
    O worker consome com BRPOP em background.
    """
    r = await get_redis()

    order = {
        "id":         str(uuid.uuid4()),
        "payload":    payload,
        "status":     "queued",
        "queued_at":  time.time(),
    }

    queue_len = await r.lpush(QUEUE_NAME, json.dumps(order))

    return {
        "message":   "Pedido enfileirado com sucesso",
        "order_id":  order["id"],
        "queue_len": queue_len,
    }


@app.get("/orders/queue/stats")
async def queue_stats():
    """Mostra tamanho atual da fila e pedidos processados."""
    r = await get_redis()
    pending   = await r.llen(QUEUE_NAME)
    processed = await r.get("orders:processed") or "0"
    errors    = await r.get("orders:errors")    or "0"

    return {
        "queue":     QUEUE_NAME,
        "pending":   pending,
        "processed": int(processed),
        "errors":    int(errors),
    }


# ──────────────────────────────────────────────────────────────
# Fase 04 — Métricas e Rate Limit
# ──────────────────────────────────────────────────────────────
@app.get("/metrics")
async def metrics(request: Request):
    """
    Retorna contadores globais armazenados no Redis:
    - Total de requisições (INCR global)
    - Rate limit status do IP atual
    """
    r   = await get_redis()
    ip  = request.client.host

    total      = await r.get(REQUEST_CTR_KEY) or "0"
    rate_count = await r.get(f"rate:{ip}")    or "0"
    rate_ttl   = await r.ttl(f"rate:{ip}")

    return {
        "global_requests":    int(total),
        "your_ip":            ip,
        "your_requests_win":  int(rate_count),
        "rate_limit_max":     RATE_LIMIT_MAX,
        "rate_limit_window":  RATE_LIMIT_WIN,
        "rate_window_resets": max(rate_ttl, 0),
        "remaining":          max(RATE_LIMIT_MAX - int(rate_count), 0),
    }


@app.delete("/metrics/reset")
async def reset_metrics():
    """Reseta contadores (útil para testes)."""
    r = await get_redis()
    await r.delete(REQUEST_CTR_KEY)
    return {"message": "Contadores resetados"}


# ──────────────────────────────────────────────────────────────
# Health
# ──────────────────────────────────────────────────────────────
@app.get("/health")
async def health():
    r = await get_redis()
    await r.ping()
    return {"status": "ok", "redis": "connected"}
