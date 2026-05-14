# Redis + FastAPI — 4 Fases

Projeto educacional que demonstra os principais padrões de uso do Redis
integrado a uma API FastAPI e um worker de background.

```
redis-project/
├── docker-compose.yml
├── api/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
├── worker/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── worker.py
└── README.md
```

---

## 🚀 Subir o ambiente

```bash
docker compose up --build
```

Serviços:
| Serviço | Porta | Descrição |
|---------|-------|-----------|
| redis   | 6379  | Cache + Fila + Contadores |
| api     | 8000  | FastAPI (docs em /docs) |
| worker  | —     | Consumer BRPOP em loop |

---

## Fase 01 — Ambiente

Três serviços em rede compartilhada (`redis-net`):

- **redis** — imagem oficial `redis:7-alpine` com healthcheck
- **api** — FastAPI; só sobe depois do Redis estar healthy
- **worker** — consumer puro; mesma dependência

O `depends_on` com `condition: service_healthy` garante ordem de inicialização
correta sem race conditions.

---

## Fase 02 — Cache (TTL 30 s + X-Cache)

### Endpoint

```
GET /products/{product_id}
```

### Fluxo

```
Request
  │
  ▼
Redis GET produto:{id}
  │
  ├─ HIT  ──► retorna JSON  (latência ~1 ms)
  │            X-Cache: HIT
  │
  └─ MISS ──► simula DB (200 ms)
               SET produto:{id} EX 30
               X-Cache: MISS
```

### Testando a diferença de latência

```bash
# 1ª chamada — MISS (≈ 200 ms)
curl -i http://localhost:8000/products/abc123

# 2ª chamada — HIT (≈ 1 ms)
curl -i http://localhost:8000/products/abc123

# Invalida o cache manualmente
curl -X DELETE http://localhost:8000/products/abc123/cache
```

Observe os headers:
```
X-Cache: HIT
X-Cache-TTL: 27          ← segundos restantes
X-Latency-Ms: 0.43
```

---

## Fase 03 — Fila Produtor/Consumidor

### Padrão

```
API (produtor)          Redis LIST          Worker (consumidor)
      │                   "orders"                 │
      │── LPUSH ─────────────►│                    │
      │                       │◄──── BRPOP ────────│
      │                       │  (bloqueante)      │
      │                       │─── mensagem ──────►│
      │                       │                    │── processa
      │                       │                    │── INCR orders:processed
```

### Produzindo pedidos

```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"produto": "camiseta", "qtd": 2, "cliente": "João"}'
```

Resposta:
```json
{
  "message": "Pedido enfileirado com sucesso",
  "order_id": "550e8400-...",
  "queue_len": 1
}
```

### Estatísticas da fila

```bash
curl http://localhost:8000/orders/queue/stats
```

```json
{
  "queue": "orders",
  "pending": 0,
  "processed": 5,
  "errors": 0
}
```

### Logs do worker

```bash
docker compose logs -f worker
```

```
10:23:01 [WORKER] INFO — Worker iniciado. Aguardando mensagens na fila 'orders'…
10:23:04 [WORKER] INFO — Recebido pedido 550e8400-... | payload={'produto': 'camiseta'}
10:23:04 [WORKER] INFO — ✓ Pedido 550e8400-... concluído em 100 ms | total processados: 1
```

---

## Fase 04 — Contador INCR + Rate Limiting por IP

### Como funciona

**Contador global** — toda requisição executa:
```
INCR global:requests    → atômico, thread-safe, sem lock
```

**Rate limiting por IP** — janela fixa de 60 s:
```
INCR rate:{ip}
EXPIRE rate:{ip} 60     → só na primeira requisição da janela
```

Se `rate:{ip}` > 10 → HTTP 429.

### Headers em toda resposta

```
X-RateLimit-Limit: 10
X-RateLimit-Remaining: 7
X-RateLimit-Reset: 43      ← segundos até reset da janela
X-Total-Requests: 152      ← contador global
```

### Testando o rate limit

```bash
# Dispara 12 requisições rápidas
for i in $(seq 1 12); do
  curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8000/health
done
# Saída: 200 200 200 ... 429 429
```

### Métricas

```bash
curl http://localhost:8000/metrics
```

```json
{
  "global_requests": 42,
  "your_ip": "172.18.0.1",
  "your_requests_win": 3,
  "rate_limit_max": 10,
  "rate_limit_window": 60,
  "rate_window_resets": 57,
  "remaining": 7
}
```

---

## Estruturas Redis utilizadas

| Estrutura | Comando(s)        | Fase | Uso                          |
|-----------|-------------------|------|------------------------------|
| String    | SET / GET / EXPIRE| 02   | Cache de produtos com TTL    |
| List      | LPUSH / BRPOP     | 03   | Fila de pedidos              |
| String    | INCR              | 04   | Contador atômico global      |
| String    | INCR + EXPIRE     | 04   | Rate limiting por janela/IP  |

---

## Inspecionando o Redis diretamente

```bash
# Abre o CLI dentro do container
docker compose exec redis redis-cli

# Listar todas as chaves
KEYS *

# Ver TTL de um cache
TTL product:abc123

# Ver tamanho da fila
LLEN orders

# Ver contadores
GET global:requests
GET orders:processed
GET rate:172.18.0.1
```
