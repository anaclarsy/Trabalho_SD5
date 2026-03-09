"""
rainha_clarion.py — Etapa 5
Servidor central do Reino das Fadas — integrado com RabbitMQ.
"""

import json
import logging
import threading

import pika

from relogios import RelogioLamport, RelogioVetorial, RelogioVetorial as RV
from rabbit_config import (
    PROCESSOS, EX_FANOUT,
    FILA_INVENTARIO, FILA_ELEICAO, FILA_HEARTBEAT,
)
from rabbit_utils import criar_conexao, declarar_topologia, publicar, construir_envelope
from monitor_patch import instalar_monitor

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - (%(threadName)s) - %(message)s'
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


class RainhaClarion:

    def __init__(self):
        self.inventario   = {"Primavera": {"Gota de Orvalho Coletada": 0,
                                           "Folha Nova Trazida": 0}}
        self.status_fadas = {}
        self.lock         = threading.Lock()
        self.lamport  = RelogioLamport("RainhaClarion")
        self.vetorial = RelogioVetorial("RainhaClarion", PROCESSOS)
        self._hist_vetores = {}
        self._hist_lock    = threading.Lock()
        self.ids_fadas   = {"Iridessa": 1, "Silvermist": 2}
        self.lider_atual = None
        self._canal_pub  = None
        self._canal_lock = threading.Lock()
        logging.info(f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] Rainha Clarion iniciada.")

    def _anunciar_lider(self, lider):
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="EVENTO", acao="NOVO_LIDER",
            dados={"lider": lider},
            origem="RainhaClarion",
            lamport_ts=ts, vetor_ts=v,
        )
        with self._canal_lock:
            if self._canal_pub:
                publicar(self._canal_pub, exchange=EX_FANOUT,
                         routing_key='', envelope=envelope, persistent=False)
        logging.info(f"[Lamport={ts}][Vet={v}] 📢 BROADCAST: novo líder = '{lider}'")

    def _verificar_concorrencia(self, fada_nome, vetor_novo):
        with self._hist_lock:
            for outra, vetor_ant in self._hist_vetores.items():
                if outra == fada_nome:
                    continue
                if RV.sao_concorrentes(vetor_ant, vetor_novo):
                    logging.warning(f"[Vetorial] ⚡ CONCORRÊNCIA: {fada_nome}{vetor_novo} ∥ {outra}{vetor_ant}")
            self._hist_vetores[fada_nome] = list(vetor_novo)

    def _processar_registro_atividade(self, envelope):
        meta  = envelope.get("metadados", {})
        dados = envelope.get("corpo", {}).get("dados", {})
        item    = dados.get("item")
        qtd     = dados.get("quantidade")
        estacao = dados.get("estacao")
        origem  = meta.get("origem", "?")
        ts_rec  = meta.get("lamport", 0)
        v_rec   = meta.get("vetor", [0] * len(PROCESSOS))
        ts = self.lamport.receber(ts_rec)
        self.vetorial.receber(v_rec)
        self._verificar_concorrencia(origem, v_rec)
        with self.lock:
            if estacao in self.inventario and item in self.inventario[estacao]:
                self.inventario[estacao][item] += qtd
                ts_resp = self.lamport.enviar()
                v_resp  = self.vetorial.enviar()
                logging.info(f"[Lamport={ts_resp}][Vet={v_resp}] ✅ {origem}: '{item}' → total={self.inventario[estacao][item]}")
                return {"status": "SUCESSO", "lamport": ts_resp, "vetor": v_resp}
            else:
                return {"status": "ERRO", "msg": "Item/estação inválidos."}

    def _processar_eleicao(self, envelope):
        meta      = envelope.get("metadados", {})
        dados     = envelope.get("corpo", {}).get("dados", {})
        candidata = dados.get("candidata", "")
        ts_rec    = meta.get("lamport", 0)
        v_rec     = meta.get("vetor", [0] * len(PROCESSOS))
        self.lamport.receber(ts_rec)
        self.vetorial.receber(v_rec)
        id_candidata = self.ids_fadas.get(candidata, 0)
        maiores = {n: i for n, i in self.ids_fadas.items() if i > id_candidata}
        if not maiores:
            self.lider_atual = candidata
            ts_resp = self.lamport.enviar()
            v_resp  = self.vetorial.enviar()
            logging.info(f"[Lamport={ts_resp}][Vet={v_resp}] 👑 ELEIÇÃO: {candidata} é a nova Líder!")
            self._anunciar_lider(candidata)
            return {"resultado": "VITORIA", "lider": candidata, "lamport": ts_resp, "vetor": v_resp}
        else:
            ts_resp = self.lamport.enviar()
            v_resp  = self.vetorial.enviar()
            logging.info(f"[Lamport={ts_resp}][Vet={v_resp}] ELEIÇÃO: {candidata} perde para {list(maiores.keys())}.")
            return {"resultado": "DERROTA", "candidatos_maiores": list(maiores.keys()),
                    "lamport": ts_resp, "vetor": v_resp}

    def _processar_heartbeat(self, envelope):
        meta   = envelope.get("metadados", {})
        dados  = envelope.get("corpo", {}).get("dados", {})
        origem = meta.get("origem", "?")
        status = dados.get("status", "?")
        ts_rec = meta.get("lamport", 0)
        v_rec  = meta.get("vetor", [0] * len(PROCESSOS))
        ts = self.lamport.receber(ts_rec)
        self.vetorial.receber(v_rec)
        with self.lock:
            self.status_fadas[origem] = status
        logging.info(f"[Lamport={ts}][Vet={self.vetorial.valor}] 💓 Heartbeat de {origem}: {status}")

    def _consumer_inventario(self):
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)
        instalar_monitor(canal)
        canal.basic_qos(prefetch_count=10)

        def cb(ch, method, props, body):
            try:
                envelope = json.loads(body.decode('utf-8'))
                reply_to = envelope.get("metadados", {}).get("reply_to") or (props.reply_to if props else None)
                corr_id  = props.correlation_id if props and props.correlation_id else None
                resposta = self._processar_registro_atividade(envelope)
                if reply_to:
                    _responder(ch, reply_to, corr_id, resposta)
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logging.error(f"Consumer inventario — erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        canal.basic_consume(queue=FILA_INVENTARIO, on_message_callback=cb)
        logging.info(f"📦 Rainha escutando inventário em '{FILA_INVENTARIO}'")
        canal.start_consuming()

    def _consumer_eleicao(self):
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)
        instalar_monitor(canal)
        canal.basic_qos(prefetch_count=1)

        def cb(ch, method, props, body):
            try:
                envelope = json.loads(body.decode('utf-8'))
                reply_to = envelope.get("metadados", {}).get("reply_to") or (props.reply_to if props else None)
                corr_id  = props.correlation_id if props and props.correlation_id else None
                resposta = self._processar_eleicao(envelope)
                if reply_to:
                    _responder(ch, reply_to, corr_id, resposta)
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logging.error(f"Consumer eleição — erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        canal.basic_consume(queue=FILA_ELEICAO, on_message_callback=cb)
        logging.info(f"👑 Rainha escutando eleições em '{FILA_ELEICAO}'")
        canal.start_consuming()

    def _consumer_heartbeat(self):
        conn  = criar_conexao()
        canal = conn.channel()
        declarar_topologia(canal)
        instalar_monitor(canal)
        canal.basic_qos(prefetch_count=5)

        def cb(ch, method, props, body):
            try:
                envelope = json.loads(body.decode('utf-8'))
                self._processar_heartbeat(envelope)
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception as e:
                logging.error(f"Consumer heartbeat — erro: {e}")
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        canal.basic_consume(queue=FILA_HEARTBEAT, on_message_callback=cb)
        logging.info(f"💓 Rainha escutando heartbeats em '{FILA_HEARTBEAT}'")
        canal.start_consuming()

    def start(self):
        conn_pub = criar_conexao()
        self._canal_pub = conn_pub.channel()
        declarar_topologia(self._canal_pub)
        instalar_monitor(self._canal_pub)

        consumers = [
            ("Inventario-Consumer", self._consumer_inventario),
            ("Eleicao-Consumer",    self._consumer_eleicao),
            ("Heartbeat-Consumer",  self._consumer_heartbeat),
        ]
        threads = []
        for nome, alvo in consumers:
            t = threading.Thread(target=alvo, name=nome, daemon=True)
            t.start()
            threads.append(t)

        logging.info("✨ Rainha Clarion rodando (3 consumers RabbitMQ ativos).")
        for t in threads:
            t.join()


if __name__ == '__main__':
    RainhaClarion().start()
