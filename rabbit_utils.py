"""
rabbit_utils.py — Etapa 5
Utilitários de conexão e canal RabbitMQ compartilhados.

Centraliza:
  - Criação de conexão com retry automático
  - Declaração de todos os exchanges e filas do sistema
  - Helpers para publicar e consumir mensagens com envelope padrão
"""

import json
import time
import logging
import pika
from rabbit_config import (
    RABBIT_HOST, RABBIT_PORT, RABBIT_USER, RABBIT_PASS,
    EX_DIRECT, EX_FANOUT, EX_TOPIC,
    FILA_INVENTARIO, FILA_GUARDIAO, FILA_ARTESA,
    FILA_ELEICAO, FILA_HEARTBEAT, FILA_BROADCAST,
    RK_INVENTARIO, RK_PO_PEDIDO, RK_FERRAMENTA,
    RK_ELEICAO, RK_HEARTBEAT, RK_LIDER,
)

log = logging.getLogger(__name__)


def criar_conexao(tentativas: int = 10, espera: float = 2.0) -> pika.BlockingConnection:
    """
    Cria conexão com o broker RabbitMQ com retry automático.
    Útil quando os processos sobem antes do broker estar pronto.
    """
    credenciais = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
    params = pika.ConnectionParameters(
        host=RABBIT_HOST,
        port=RABBIT_PORT,
        credentials=credenciais,
        heartbeat=60,
        blocked_connection_timeout=30,
    )
    for i in range(1, tentativas + 1):
        try:
            conn = pika.BlockingConnection(params)
            log.info(f"✅ Conectado ao RabbitMQ em {RABBIT_HOST}:{RABBIT_PORT}")
            return conn
        except pika.exceptions.AMQPConnectionError as e:
            log.warning(f"RabbitMQ indisponível (tentativa {i}/{tentativas}): {e}")
            time.sleep(espera)
    raise RuntimeError("Não foi possível conectar ao RabbitMQ após várias tentativas.")


def declarar_topologia(canal: pika.adapters.blocking_connection.BlockingChannel):
    """
    Declara todos os exchanges e filas do sistema.
    Idempotente — pode ser chamado por qualquer processo na inicialização.

    Topologia:
      fadas.direct  →  fila.inventario  (rk: reino.inventario.registrar)
                    →  fila.guardiao    (rk: reino.po.pedido)
                    →  fila.artesa      (rk: reino.artesa.ferramenta)
                    →  fila.eleicao     (rk: reino.eleicao.candidatura)
      fadas.topic   →  fila.heartbeat   (rk: reino.fada.heartbeat)
      fadas.fanout  →  fila.broadcast   (sem routing key)
    """
    # ── Exchanges ──────────────────────────────────────────────────────────────
    canal.exchange_declare(exchange=EX_DIRECT, exchange_type='direct',  durable=True)
    canal.exchange_declare(exchange=EX_FANOUT, exchange_type='fanout',  durable=True)
    canal.exchange_declare(exchange=EX_TOPIC,  exchange_type='topic',   durable=True)

    # ── Filas (durable=True: sobrevivem a restart do broker) ──────────────────
    args_ttl = {'x-message-ttl': 60_000}  # mensagens expiram em 60s se não consumidas

    canal.queue_declare(queue=FILA_INVENTARIO, durable=True, arguments=args_ttl)
    canal.queue_declare(queue=FILA_GUARDIAO,   durable=True, arguments=args_ttl)
    canal.queue_declare(queue=FILA_ARTESA,     durable=True, arguments=args_ttl)
    canal.queue_declare(queue=FILA_ELEICAO,    durable=True, arguments=args_ttl)
    canal.queue_declare(queue=FILA_HEARTBEAT,  durable=True, arguments=args_ttl)
    canal.queue_declare(queue=FILA_BROADCAST,  durable=False, exclusive=False)

    # ── Bindings (exchange → fila) ────────────────────────────────────────────
    canal.queue_bind(queue=FILA_INVENTARIO, exchange=EX_DIRECT, routing_key=RK_INVENTARIO)
    canal.queue_bind(queue=FILA_GUARDIAO,   exchange=EX_DIRECT, routing_key=RK_PO_PEDIDO)
    canal.queue_bind(queue=FILA_ARTESA,     exchange=EX_DIRECT, routing_key=RK_FERRAMENTA)
    canal.queue_bind(queue=FILA_ELEICAO,    exchange=EX_DIRECT, routing_key=RK_ELEICAO)
    canal.queue_bind(queue=FILA_HEARTBEAT,  exchange=EX_TOPIC,  routing_key=RK_HEARTBEAT)
    canal.queue_bind(queue=FILA_BROADCAST,  exchange=EX_FANOUT, routing_key='')

    log.info("🗺️  Topologia RabbitMQ declarada (exchanges + filas + bindings).")


def publicar(canal, exchange: str, routing_key: str, envelope: dict,
             persistent: bool = True):
    """
    Serializa e publica um envelope JSON no broker.
    persistent=True → mensagem sobrevive a restart do broker (delivery_mode=2).
    """
    body = json.dumps(envelope, ensure_ascii=False)
    props = pika.BasicProperties(
        content_type='application/json',
        delivery_mode=2 if persistent else 1,
    )
    canal.basic_publish(
        exchange=exchange,
        routing_key=routing_key,
        body=body.encode('utf-8'),
        properties=props,
    )
    log.debug(f"📤 Publicado [{routing_key}] → {body[:120]}...")


def construir_envelope(tipo: str, acao: str, dados: dict, origem: str,
                       lamport_ts: int, vetor_ts: list,
                       reply_to: str = None) -> dict:
    """
    Monta o envelope padrão do sistema com timestamps lógicos.
    reply_to: nome da fila de resposta (para padrão RPC over RabbitMQ).
    """
    env = {
        "metadados": {
            "tipo":      tipo,
            "origem":    origem,
            "timestamp": time.time(),
            "lamport":   lamport_ts,
            "vetor":     vetor_ts,
        },
        "corpo": {
            "acao":  acao,
            "dados": dados,
        },
    }
    if reply_to:
        env["metadados"]["reply_to"] = reply_to
    return env
