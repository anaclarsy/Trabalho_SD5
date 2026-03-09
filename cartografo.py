"""
cartografo.py — Etapa 5
Serviço de descoberta do Reino das Fadas.

Mudanças em relação à Etapa 4:
  - Antes: servidor XML-RPC síncrono na porta 9000.
  - Agora : processo consumidor RabbitMQ + fila exclusiva de reply.
            Registros e consultas chegam como mensagens assíncronas;
            respostas são enviadas à fila reply_to do solicitante.

Funcionalidade mantida:
  - Registro de serviços (nome → endereço RPC).
  - Consulta de endereços.
  - Relógio de Lamport para ordenar eventos de registro/consulta.

Por que o Cartógrafo ainda usa XML-RPC para Guardião e Artesã?
  O Guardião e a Artesã continuam expostos via XML-RPC porque o
  padrão de chamada deles é SÍNCRONO (request/reply com bloqueio).
  O RabbitMQ é usado para os fluxos ASSÍNCRONOS das fadas de campo.
  Essa coexistência ilustra uma migração gradual — realista em projetos reais.
"""

import json
import logging
import threading
from xmlrpc.server import SimpleXMLRPCServer

import pika

from relogios import RelogioLamport
from rabbit_config import (
    RABBIT_HOST, RABBIT_PORT, RABBIT_USER, RABBIT_PASS,
    EX_DIRECT, PROCESSOS,
)
from rabbit_utils import criar_conexao, declarar_topologia, publicar

HOST_RPC  = '127.0.0.1'
PORT_RPC  = 9000
FILA_CARTOGRAFO = 'fila.cartografo'
RK_CARTOGRAFO   = 'reino.cartografo'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - [CARTÓGRAFO] - %(message)s'
)


class Cartografo:
    """
    Serviço de descoberta dual:
      1. XML-RPC (porta 9000) — compatibilidade com Guardião e Artesã.
      2. RabbitMQ consumer     — atende fadas de campo de forma assíncrona.
    """

    def __init__(self):
        self.mapa  = {}
        self.lock  = threading.Lock()
        self.lamport = RelogioLamport("Cartografo")

    # ── XML-RPC (mantido para compatibilidade) ────────────────────────────────

    def registrar(self, nome: str, endereco: str, lamport_cliente: int = 0) -> bool:
        ts = self.lamport.receber(lamport_cliente)
        with self.lock:
            self.mapa[nome] = endereco
        logging.info(f"[Lamport={ts}] [RPC] Serviço '{nome}' → {endereco}")
        return True

    def consultar(self, nome: str, lamport_cliente: int = 0):
        ts = self.lamport.receber(lamport_cliente)
        with self.lock:
            end = self.mapa.get(nome)
        logging.info(f"[Lamport={ts}] [RPC] Consulta '{nome}' → {end}")
        return end

    def obter_lamport(self) -> int:
        return self.lamport.valor

    # ── RabbitMQ consumer ─────────────────────────────────────────────────────

    def _iniciar_rabbit_consumer(self):
        """
        Consome mensagens de descoberta via RabbitMQ.
        Suporta ações: REGISTRAR e CONSULTAR.
        Responde na fila reply_to informada no envelope.
        """
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)

        # Fila e binding exclusivos do Cartógrafo
        canal.exchange_declare(exchange=EX_DIRECT, exchange_type='direct', durable=True)
        canal.queue_declare(queue=FILA_CARTOGRAFO, durable=True)
        canal.queue_bind(queue=FILA_CARTOGRAFO, exchange=EX_DIRECT, routing_key=RK_CARTOGRAFO)

        canal.basic_qos(prefetch_count=1)

        def callback(ch, method, properties, body):
            try:
                envelope = json.loads(body.decode('utf-8'))
                meta  = envelope.get("metadados", {})
                corpo = envelope.get("corpo", {})
                acao  = corpo.get("acao")
                dados = corpo.get("dados", {})

                # Atualiza relógio de Lamport
                ts_rec = meta.get("lamport", 0)
                ts = self.lamport.receber(ts_rec)

                reply_to = meta.get("reply_to")
                resposta = {}

                if acao == "REGISTRAR":
                    nome_svc = dados.get("nome")
                    end_svc  = dados.get("endereco")
                    with self.lock:
                        self.mapa[nome_svc] = end_svc
                    logging.info(f"[Lamport={ts}] [MQ] REGISTRAR '{nome_svc}' → {end_svc}")
                    resposta = {"status": "OK", "lamport": self.lamport.enviar()}

                elif acao == "CONSULTAR":
                    nome_svc = dados.get("nome")
                    with self.lock:
                        end_svc = self.mapa.get(nome_svc)
                    logging.info(f"[Lamport={ts}] [MQ] CONSULTAR '{nome_svc}' → {end_svc}")
                    resposta = {
                        "status":   "OK",
                        "endereco": end_svc,
                        "lamport":  self.lamport.enviar(),
                    }

                # Envia resposta se solicitado
                if reply_to:
                    publicar(canal, exchange='', routing_key=reply_to,
                             envelope=resposta, persistent=False)

                ch.basic_ack(delivery_tag=method.delivery_tag)

            except Exception as e:
                logging.error(f"Erro no consumer Cartógrafo: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        canal.basic_consume(queue=FILA_CARTOGRAFO, on_message_callback=callback)
        logging.info(f"🗺️  Cartógrafo escutando RabbitMQ em '{FILA_CARTOGRAFO}'")
        canal.start_consuming()

    def iniciar(self):
        # Thread 1: XML-RPC (compatibilidade legada)
        def _rpc():
            server = SimpleXMLRPCServer(
                (HOST_RPC, PORT_RPC), allow_none=True, logRequests=False
            )
            server.register_instance(self)
            logging.info(f"🗺️  Cartógrafo XML-RPC pronto em {HOST_RPC}:{PORT_RPC}")
            server.serve_forever()

        t_rpc = threading.Thread(target=_rpc, name="Cartografo-RPC", daemon=True)
        t_rpc.start()

        # Thread 2: RabbitMQ consumer
        t_mq = threading.Thread(
            target=self._iniciar_rabbit_consumer, name="Cartografo-MQ", daemon=True
        )
        t_mq.start()

        logging.info("✨ Cartógrafo rodando (XML-RPC + RabbitMQ).")
        t_rpc.join()


if __name__ == '__main__':
    Cartografo().iniciar()
