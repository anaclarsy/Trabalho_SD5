"""
fada_artesa.py — Etapa 5
Oficina da Fada Artesã — agora com RabbitMQ.
"""

import json
import logging
import time
import xmlrpc.client
from threading import Lock, Thread
from xmlrpc.server import SimpleXMLRPCServer

import pika

from relogios import RelogioLamport, RelogioVetorial, extrair_timestamps
from rabbit_config import PROCESSOS, FILA_ARTESA
from rabbit_utils import criar_conexao, declarar_topologia
from monitor_patch import instalar_monitor

HOST     = '127.0.0.1'
PORT_RPC = 8001
URL_CARTOGRAFO = 'http://127.0.0.1:9000'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - Fada Artesã - %(message)s'
)


def _responder(canal, reply_to, correlation_id, resposta):
    """Envia resposta com correlation_id para a fila de reply da fada."""
    canal.basic_publish(
        exchange='',
        routing_key=reply_to,
        body=json.dumps(resposta, ensure_ascii=False).encode('utf-8'),
        properties=pika.BasicProperties(
            content_type='application/json',
            delivery_mode=1,
            correlation_id=correlation_id,
        ),
    )


class FadaArtesa:

    def __init__(self):
        self.ferramentas_criadas = {}
        self.producao_lock = Lock()
        self.lamport  = RelogioLamport("FadaArtesa")
        self.vetorial = RelogioVetorial("FadaArtesa", PROCESSOS)
        logging.info(f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] Oficina iniciada.")

    def registrar_no_cartografo(self):
        try:
            c = xmlrpc.client.ServerProxy(URL_CARTOGRAFO)
            ts = self.lamport.enviar()
            c.registrar("servico_artesania", f"http://{HOST}:{PORT_RPC}", ts)
            self.vetorial.evento_interno()
            logging.info(f"[Lamport={self.lamport.valor}] Registrada no Cartógrafo.")
        except Exception as e:
            logging.error(f"Falha ao registrar: {e}")

    def _produzir_ferramenta(self, solicitante, tipo, lamport_rec, vetor_rec):
        ts_local = self.lamport.receber(lamport_rec)
        self.vetorial.receber(vetor_rec)
        with self.producao_lock:
            ts_prod = self.lamport.evento_interno()
            v_prod  = self.vetorial.evento_interno()
            logging.info(f"[Lamport={ts_prod}][Vet={v_prod}] 🔨 Produzindo '{tipo}' para {solicitante}...")
            time.sleep(2)
            self.ferramentas_criadas[tipo] = self.ferramentas_criadas.get(tipo, 0) + 1
            ts_resp = self.lamport.enviar()
            v_resp  = self.vetorial.enviar()
            total   = self.ferramentas_criadas[tipo]
            logging.info(f"[Lamport={ts_resp}][Vet={v_resp}] ✅ '{tipo}' pronta para {solicitante}. Total: {total}")
            return {"status": "SUCESSO", "mensagem": f"'{tipo}' entregue a {solicitante}.",
                    "lamport": ts_resp, "vetor": v_resp}

    def _iniciar_rabbit_consumer(self):
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)
        canal.basic_qos(prefetch_count=1)
        instalar_monitor(canal)

        def callback(ch, method, properties, body):
            try:
                envelope    = json.loads(body.decode('utf-8'))
                meta        = envelope.get("metadados", {})
                dados       = envelope.get("corpo", {}).get("dados", {})
                solicitante = meta.get("origem", "?")
                tipo        = dados.get("tipo_ferramenta", "Ferramenta Comum")
                lamport_rec = meta.get("lamport", 0)
                vetor_rec   = meta.get("vetor", [0] * len(PROCESSOS))
                reply_to    = meta.get("reply_to") or (properties.reply_to if properties else None)
                corr_id     = properties.correlation_id if properties and properties.correlation_id else None

                logging.info(f"[MQ] Pedido de '{tipo}' de {solicitante}")
                resposta = self._produzir_ferramenta(solicitante, tipo, lamport_rec, vetor_rec)

                if reply_to:
                    _responder(ch, reply_to, corr_id, resposta)

                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logging.error(f"Artesã — erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

        canal.basic_consume(queue=FILA_ARTESA, on_message_callback=callback)
        logging.info(f"🔧 Artesã escutando '{FILA_ARTESA}'")
        canal.start_consuming()

    def criar_ferramenta(self, solicitante, envelope):
        lamport_rec, vetor_rec = extrair_timestamps(envelope)
        if lamport_rec is None: lamport_rec = 0
        if vetor_rec   is None: vetor_rec   = [0] * len(PROCESSOS)
        dados = envelope.get("corpo", {}).get("dados", {})
        return self._produzir_ferramenta(solicitante, dados.get("tipo_ferramenta", "Ferramenta Comum"), lamport_rec, vetor_rec)

    def estado(self):
        return {"ferramentas": self.ferramentas_criadas, "lamport": self.lamport.valor, "vetor": self.vetorial.valor}

    def iniciar(self):
        self.registrar_no_cartografo()
        Thread(target=self._iniciar_rabbit_consumer, name="Artesa-MQ", daemon=True).start()
        server = SimpleXMLRPCServer((HOST, PORT_RPC), logRequests=False, allow_none=True)
        server.register_instance(self)
        logging.info(f"🔧 Artesã XML-RPC em http://{HOST}:{PORT_RPC}")
        server.serve_forever()


if __name__ == '__main__':
    FadaArtesa().iniciar()
