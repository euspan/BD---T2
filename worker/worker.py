"""
Fase 03 — Worker: consumidor de fila (padrão produtor/consumidor)
==================================================================
- Bloqueia no BRPOP aguardando mensagens na fila "orders"
- Processa o pedido (simulação de trabalho)
- Atualiza contadores de processados/erros no Redis
"""

import json
import os
import time
import logging

import redis

# ──────────────────────────────────────────────────────────────
# Config
# ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [WORKER] %(levelname)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

REDIS_URL      = os.getenv("REDIS_URL", "redis://localhost:6379")
QUEUE_NAME     = "orders"
BRPOP_TIMEOUT  = 5          # seg; 0 = bloqueio infinito
PROCESSED_KEY  = "orders:processed"
ERRORS_KEY     = "orders:errors"


# ──────────────────────────────────────────────────────────────
# Processamento de pedido (lógica de negócio simulada)
# ──────────────────────────────────────────────────────────────
def process_order(order: dict) -> dict:
    """
    Simula trabalho real: validação, cálculo, persistência, etc.
    Aqui apenas dormimos 100 ms para imitar I/O.
    """
    time.sleep(0.1)

    result = {
        "order_id":     order["id"],
        "processed_at": time.time(),
        "duration_ms":  100,
        "status":       "done",
    }
    return result


# ──────────────────────────────────────────────────────────────
# Loop principal
# ──────────────────────────────────────────────────────────────
def main():
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

    log.info("Worker iniciado. Aguardando mensagens na fila '%s'…", QUEUE_NAME)

    while True:
        try:
            # ── BRPOP bloqueia até chegar uma mensagem ──
            # Retorna: (queue_name, raw_message) ou None se timeout
            item = r.brpop(QUEUE_NAME, timeout=BRPOP_TIMEOUT)

            if item is None:
                # timeout sem mensagem — apenas aguarda mais
                continue

            _, raw = item
            order = json.loads(raw)

            log.info(
                "Recebido pedido %s | payload=%s",
                order["id"], order.get("payload"),
            )

            # ── Processa ──
            result = process_order(order)

            # ── Atualiza contador de processados (INCR atômico) ──
            total = r.incr(PROCESSED_KEY)

            log.info(
                "✓ Pedido %s concluído em %d ms | total processados: %d",
                result["order_id"], result["duration_ms"], total,
            )

        except json.JSONDecodeError as exc:
            log.error("Mensagem inválida (JSON): %s", exc)
            r.incr(ERRORS_KEY)

        except redis.RedisError as exc:
            log.error("Erro Redis: %s — aguardando 2 s para reconectar…", exc)
            time.sleep(2)

        except Exception as exc:  # noqa: BLE001
            log.exception("Erro inesperado ao processar pedido: %s", exc)
            r.incr(ERRORS_KEY)


if __name__ == "__main__":
    main()
