"""
guardiao_pozinho.py — Etapa 5
Guardião do Pó Mágico — agora com RabbitMQ.
"""

import json
import logging
import xmlrpc.client
from xmlrpc.server import SimpleXMLRPCServer
from threading import Lock, Thread

import pika

from relogios import RelogioLamport, RelogioVetorial, extrair_timestamps
from rabbit_config import (
    PROCESSOS, FILA_GUARDIAO, EX_DIRECT,
    RABBIT_HOST, RABBIT_PORT, RABBIT_USER, RABBIT_PASS,
)
from rabbit_utils import criar_conexao, declarar_topologia
from monitor_patch import instalar_monitor

HOST     = '127.0.0.1'
PORT_RPC = 8000
URL_CARTOGRAFO = 'http://127.0.0.1:9000'

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - Guardião Pozinho - %(message)s'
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


class GuardiaoPozinho:

    def __init__(self):
        self.estoque      = 100
        self.estoque_lock = Lock()
        self.lamport  = RelogioLamport("GuardiaoPozinho")
        self.vetorial = RelogioVetorial("GuardiaoPozinho", PROCESSOS)
        logging.info(f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] "
                     f"Guardião iniciado. Estoque = {self.estoque}mg")

    def registrar_no_cartografo(self):
        try:
            c = xmlrpc.client.ServerProxy(URL_CARTOGRAFO)
            ts = self.lamport.enviar()
            c.registrar("servico_po", f"http://{HOST}:{PORT_RPC}", ts)
            self.vetorial.evento_interno()
            logging.info(f"[Lamport={self.lamport.valor}] Registrado no Cartógrafo.")
        except Exception as e:
            logging.error(f"Falha ao registrar no Cartógrafo: {e}")

    def _processar_pedido(self, fada_nome, quantidade, lamport_rec, vetor_rec):
        ts_local = self.lamport.receber(lamport_rec)
        self.vetorial.receber(vetor_rec)
        logging.info(f"[Lamport={ts_local}][Vet={self.vetorial.valor}] "
                     f"🧚 {fada_nome} na SEÇÃO CRÍTICA — estoque: {self.estoque}mg")
        with self.estoque_lock:
            if self.estoque >= quantidade:
                self.estoque -= quantidade
                ts_resp = self.lamport.enviar()
                v_resp  = self.vetorial.enviar()
                logging.info(f"[Lamport={ts_resp}][Vet={v_resp}] "
                             f"✅ {quantidade}mg → {fada_nome}. Restante: {self.estoque}mg")
                return {"status": "OK", "msg": f"{quantidade}mg enviados.",
                        "estoque_restante": self.estoque,
                        "lamport": ts_resp, "vetor": v_resp}
            else:
                ts_resp = self.lamport.enviar()
                v_resp  = self.vetorial.enviar()
                logging.warning(f"[Lamport={ts_resp}][Vet={v_resp}] "
                                f"⚠️ Estoque insuficiente ({self.estoque}mg).")
                return {"status": "ERRO", "msg": f"Estoque insuficiente ({self.estoque}mg).",
                        "estoque_restante": self.estoque,
                        "lamport": ts_resp, "vetor": v_resp}

    def _iniciar_rabbit_consumer(self):
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)
        instalar_monitor(canal)
        canal.basic_qos(prefetch_count=1)

        def callback(ch, method, properties, body):
            try:
                envelope    = json.loads(body.decode('utf-8'))
                meta        = envelope.get("metadados", {})
                dados       = envelope.get("corpo", {}).get("dados", {})
                fada_nome   = meta.get("origem", "?")
                quantidade  = dados.get("qtd", 0)
                lamport_rec = meta.get("lamport", 0)
                vetor_rec   = meta.get("vetor", [0] * len(PROCESSOS))
                reply_to    = meta.get("reply_to") or (properties.reply_to if properties else None)
                corr_id     = properties.correlation_id if properties and properties.correlation_id else None

                logging.info(f"[Mutex-MQ] REQUEST de {fada_nome} ({quantidade}mg)")
                resposta = self._processar_pedido(fada_nome, quantidade, lamport_rec, vetor_rec)

                if reply_to:
                    _responder(ch, reply_to, corr_id, resposta)

                ch.basic_ack(delivery_tag=method.delivery_tag)
                logging.info(f"[Mutex-MQ] RELEASE de {fada_nome}.")
            except Exception as e:
                logging.error(f"Guardião — erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

        canal.basic_consume(queue=FILA_GUARDIAO, on_message_callback=callback)
        logging.info(f"✨ Guardião escutando '{FILA_GUARDIAO}' (prefetch=1)")
        canal.start_consuming()

    def solicitar_po_magico(self, fada_nome, envelope):
        lamport_rec, vetor_rec = extrair_timestamps(envelope)
        if lamport_rec is None: lamport_rec = 0
        if vetor_rec   is None: vetor_rec   = [0] * len(PROCESSOS)
        dados = envelope.get("corpo", {}).get("dados", {})
        return self._processar_pedido(fada_nome, dados.get("qtd", 0), lamport_rec, vetor_rec)

    def estado(self):
        return {"estoque": self.estoque, "lamport": self.lamport.valor, "vetor": self.vetorial.valor}

    def iniciar(self):
        self.registrar_no_cartografo()
        Thread(target=self._iniciar_rabbit_consumer, name="Guardiao-MQ", daemon=True).start()
        server = SimpleXMLRPCServer((HOST, PORT_RPC), logRequests=False, allow_none=True)
        server.register_instance(self)
        logging.info(f"🔒 Guardião XML-RPC em http://{HOST}:{PORT_RPC}")
        server.serve_forever()


if __name__ == '__main__':
    GuardiaoPozinho().iniciar()
