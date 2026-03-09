"""
fada_especialista.py — Etapa 5
Fadas do campo (Iridessa, Silvermist) — comunicação via RabbitMQ.

Mudanças em relação à Etapa 4:
  - Antes: TCP direto para Rainha, UDP direto para heartbeat, XML-RPC para Guardião.
  - Agora : TUDO via RabbitMQ (exceto XML-RPC do Guardião/Artesã, que é legado):
              • Heartbeat      → exchange topic  (fadas.topic, rk: reino.fada.heartbeat)
              • Registro       → exchange direct (fadas.direct, rk: reino.inventario.registrar)
              • Eleição Bully  → exchange direct (fadas.direct, rk: reino.eleicao.candidatura)
              • Pó Mágico      → exchange direct (fadas.direct, rk: reino.po.pedido)
              • Ferramentas    → exchange direct (fadas.direct, rk: reino.artesa.ferramenta)

Padrão RPC over RabbitMQ:
  Para mensagens que precisam de resposta (pedido de pó, eleição, registro),
  cada fada cria uma fila de reply exclusiva (auto-delete) e inclui seu nome
  no campo reply_to do envelope. O servidor publica a resposta nessa fila.
  A fada aguarda na fila até receber a resposta (com timeout de 10s).

Tolerância a falhas:
  Se a Rainha ou o Guardião estiver offline, a mensagem fica retida no broker.
  Quando o serviço voltar, o processamento é retomado automaticamente.
  As fadas não precisam de lógica de retry manual.
"""

import json
import logging
import threading
import time
import uuid

import pika

from relogios import RelogioLamport, RelogioVetorial
from rabbit_config import (
    PROCESSOS,
    EX_DIRECT, EX_TOPIC, EX_FANOUT,
    RK_INVENTARIO, RK_PO_PEDIDO, RK_FERRAMENTA, RK_ELEICAO, RK_HEARTBEAT,
)
from rabbit_utils import criar_conexao, declarar_topologia, construir_envelope

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - (%(threadName)s) - %(message)s'
)

FADA_IDS      = {"Iridessa": 1, "Silvermist": 2}
TIMEOUT_REPLY = 15


class FadaCliente:
    def __init__(self, nome: str):
        self.nome     = nome
        self.lamport  = RelogioLamport(nome)
        self.vetorial = RelogioVetorial(nome, PROCESSOS)

        # Conexão 1 — publicação (thread principal, nunca tocada pela consumer)
        self._conn_pub  = criar_conexao()
        self._canal_pub = self._conn_pub.channel()
        declarar_topologia(self._canal_pub)

        # Conexão 2 — consumo (thread consumer, nunca tocada pela thread principal)
        self._conn_cons  = criar_conexao()
        self._canal_cons = self._conn_cons.channel()
        declarar_topologia(self._canal_cons)

        # Fila de reply (declarada na conexão de consumo)
        self._reply_queue = f"reply.{nome}.{uuid.uuid4().hex[:8]}"
        self._canal_cons.queue_declare(
            queue=self._reply_queue, exclusive=True, auto_delete=True
        )

        # Fila de broadcasts fanout (declarada na conexão de consumo)
        self._fila_anuncio = f"fanout.{nome}.{uuid.uuid4().hex[:8]}"
        self._canal_cons.queue_declare(
            queue=self._fila_anuncio, exclusive=True, auto_delete=True
        )
        self._canal_cons.queue_bind(
            queue=self._fila_anuncio, exchange=EX_FANOUT, routing_key=''
        )

        self._pendentes: dict     = {}
        self._pendentes_lock      = threading.Lock()
        self.lider_atual          = None
        self._lider_event         = threading.Event()

        self._iniciar_consumer()

        logging.info(
            f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] "
            f"✨ {self.nome} conectada (pub + cons separados)."
        )

    # ── Consumer thread (usa APENAS _canal_cons) ─────────────────────────────

    def _iniciar_consumer(self):
        def _run():
            self._canal_cons.basic_consume(
                queue=self._reply_queue,
                on_message_callback=self._on_reply,
                auto_ack=True,
            )
            self._canal_cons.basic_consume(
                queue=self._fila_anuncio,
                on_message_callback=self._on_broadcast,
                auto_ack=True,
            )
            try:
                self._canal_cons.start_consuming()
            except Exception as e:
                logging.error(f"{self.nome} consumer encerrado: {e}")

        threading.Thread(
            target=_run, name=f"{self.nome}-Consumer", daemon=True
        ).start()

    def _on_reply(self, ch, method, props, body):
        try:
            resp = json.loads(body.decode('utf-8'))
            cid  = props.correlation_id if props and props.correlation_id else None
            with self._pendentes_lock:
                if cid and cid in self._pendentes:
                    self._pendentes[cid]['resposta'] = resp
                    self._pendentes[cid]['evento'].set()
        except Exception as e:
            logging.error(f"{self.nome} on_reply erro: {e}")

    def _on_broadcast(self, ch, method, props, body):
        try:
            envelope = json.loads(body.decode('utf-8'))
            if envelope.get("corpo", {}).get("acao") == "NOVO_LIDER":
                lider  = envelope["corpo"]["dados"].get("lider")
                ts_rec = envelope.get("metadados", {}).get("lamport", 0)
                v_rec  = envelope.get("metadados", {}).get("vetor", [0]*len(PROCESSOS))
                self.lamport.receber(ts_rec)
                self.vetorial.receber(v_rec)
                self.lider_atual = lider
                self._lider_event.set()
                logging.info(
                    f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] "
                    f"📢 {self.nome} recebeu broadcast: líder = {lider}"
                )
        except Exception as e:
            logging.error(f"{self.nome} on_broadcast erro: {e}")

    # ── Publicação com reply (usa APENAS _canal_pub) ──────────────────────────

    def _publicar_e_aguardar(self, exchange: str, routing_key: str,
                              envelope: dict, timeout: float = TIMEOUT_REPLY) -> dict:
        cid   = str(uuid.uuid4())
        event = threading.Event()

        with self._pendentes_lock:
            self._pendentes[cid] = {'evento': event, 'resposta': None}

        envelope["metadados"]["reply_to"] = self._reply_queue

        props = pika.BasicProperties(
            content_type='application/json',
            delivery_mode=2,
            reply_to=self._reply_queue,
            correlation_id=cid,
        )

        # Publica SOMENTE pelo canal de publicação
        self._canal_pub.basic_publish(
            exchange=exchange,
            routing_key=routing_key,
            body=json.dumps(envelope, ensure_ascii=False).encode('utf-8'),
            properties=props,
        )

        chegou = event.wait(timeout=timeout)

        with self._pendentes_lock:
            entrada = self._pendentes.pop(cid, {})

        if not chegou:
            logging.warning(f"{self.nome} — timeout [{routing_key}]")
            return {}

        resp = entrada.get('resposta', {})
        self.lamport.receber(resp.get("lamport", 0))
        self.vetorial.receber(resp.get("vetor", [0] * len(PROCESSOS)))
        return resp

    # ── Ações ─────────────────────────────────────────────────────────────────

    def enviar_heartbeat(self, status: str):
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="EVENTO", acao="STATUS_FADA",
            dados={"status": status},
            origem=self.nome, lamport_ts=ts, vetor_ts=v,
        )
        self._canal_pub.basic_publish(
            exchange=EX_TOPIC, routing_key=RK_HEARTBEAT,
            body=json.dumps(envelope, ensure_ascii=False).encode('utf-8'),
            properties=pika.BasicProperties(
                content_type='application/json', delivery_mode=1
            ),
        )
        logging.info(
            f"[Lamport={self.lamport.valor}][Vet={self.vetorial.valor}] "
            f"💓 Heartbeat: {status}"
        )

    def realizar_eleicao(self) -> str:
        logging.info(f"[Bully-MQ] {self.nome} iniciando eleição...")
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="COMANDO", acao="ELEICAO",
            dados={"candidata": self.nome},
            origem=self.nome, lamport_ts=ts, vetor_ts=v,
        )
        resp      = self._publicar_e_aguardar(EX_DIRECT, RK_ELEICAO, envelope)
        resultado = resp.get("resultado")

        if resultado == "VITORIA":
            lider = resp.get("lider", self.nome)
            logging.info(f"👑 [Bully-MQ] {lider} venceu a eleição!")
            return lider
        elif resultado == "DERROTA":
            maiores = resp.get("candidatos_maiores", [])
            logging.info(f"[Bully-MQ] {self.nome} perdeu para {maiores}. Aguardando broadcast...")
            if self._lider_event.wait(timeout=10) and self.lider_atual:
                return self.lider_atual
        lider = max(FADA_IDS, key=FADA_IDS.get)
        logging.warning(f"[Bully-MQ] Fallback — assumindo líder: {lider}")
        return lider

    def _publicar_confirmacao(self, acao: str, dados: dict):
        """Publica evento de confirmação no topic exchange para o monitor ver."""
        try:
            ts = self.lamport.enviar()
            v  = self.vetorial.enviar()
            env = construir_envelope(
                tipo="CONFIRMACAO", acao=acao,
                dados=dados,
                origem=self.nome, lamport_ts=ts, vetor_ts=v,
            )
            self._canal_pub.basic_publish(
                exchange=EX_TOPIC,
                routing_key=f"reino.fada.confirmacao",
                body=json.dumps(env, ensure_ascii=False).encode('utf-8'),
                properties=pika.BasicProperties(
                    content_type='application/json', delivery_mode=1
                ),
            )
        except Exception:
            pass  # confirmação nunca quebra o fluxo principal

    def solicitar_po_magico(self, quantidade: int) -> bool:
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="COMANDO", acao="PEDIR_PO",
            dados={"qtd": quantidade},
            origem=self.nome, lamport_ts=ts, vetor_ts=v,
        )
        logging.info(f"📤 [MQ] {self.nome} pedindo {quantidade}mg de pó...")
        resp   = self._publicar_e_aguardar(EX_DIRECT, RK_PO_PEDIDO, envelope)
        status = resp.get("status", "ERRO")
        logging.info(f"📥 [MQ] Pó: {status} — {resp.get('msg', '')}")
        if status == "OK":
            self._publicar_confirmacao("PO_RECEBIDO", {
                "qtd": quantidade,
                "estoque_restante": resp.get("estoque_restante", 0),
            })
        return status == "OK"

    def solicitar_ferramenta(self, tipo: str):
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="COMANDO", acao="CRIAR_FERRAMENTA",
            dados={"tipo_ferramenta": tipo},
            origem=self.nome, lamport_ts=ts, vetor_ts=v,
        )
        logging.info(f"📤 [MQ] {self.nome} pedindo ferramenta '{tipo}'...")
        resp = self._publicar_e_aguardar(EX_DIRECT, RK_FERRAMENTA, envelope)
        msg  = resp.get('mensagem', resp.get('status', '?'))
        logging.info(f"📥 [MQ] Artesã: {msg}")
        if resp.get("status") == "SUCESSO":
            self._publicar_confirmacao("FERRAMENTA_RECEBIDA", {
                "tipo_ferramenta": tipo,
                "mensagem": msg,
            })

    def registrar_atividade(self, estacao: str, item: str, quantidade: int):
        ts = self.lamport.enviar()
        v  = self.vetorial.enviar()
        envelope = construir_envelope(
            tipo="EVENTO", acao="REGISTRO_ATIVIDADE",
            dados={"item": item, "quantidade": quantidade, "estacao": estacao},
            origem=self.nome, lamport_ts=ts, vetor_ts=v,
        )
        logging.info(f"📤 [MQ] {self.nome} registrando: {item} (qtd={quantidade})")
        resp = self._publicar_e_aguardar(EX_DIRECT, RK_INVENTARIO, envelope)
        logging.info(f"📥 [MQ] Inventário: {resp.get('status', '?')}")


# ── Ciclo de atividade ────────────────────────────────────────────────────────

CICLOS_COLETA   = 4    # quantas rodadas de coleta cada fada faz
PO_POR_CICLO    = 10   # mg de pó consumido por ciclo

ITENS_POR_FADA = {
    "Iridessa":   ["Gota de Orvalho Coletada", "Folha Nova Trazida"],
    "Silvermist": ["Gota de Orvalho Coletada", "Folha Nova Trazida"],
}

FERRAMENTAS = ["Martelo de Prata", "Pinça de Cristal", "Agulha de Cipó", "Tesoura de Pétala"]


def fada_atividade(nome: str, estacao: str):
    fada = FadaCliente(nome)
    logging.info(f"--- Ciclo de {nome} iniciado (Etapa 5 — RabbitMQ) ---")

    lider = fada.realizar_eleicao()
    logging.info(f"{nome} reconhece '{lider}' como líder.")

    fada.enviar_heartbeat("Iniciando")

    itens = ITENS_POR_FADA.get(nome, ["Gota de Orvalho Coletada"])

    for ciclo in range(1, CICLOS_COLETA + 1):
        logging.info(f"--- {nome} — Ciclo de coleta {ciclo}/{CICLOS_COLETA} ---")

        if not fada.solicitar_po_magico(quantidade=PO_POR_CICLO):
            logging.warning(f"{nome} sem pó no ciclo {ciclo} — encerrando.")
            break

        # Alterna ferramentas a cada ciclo
        ferramenta = FERRAMENTAS[(ciclo - 1) % len(FERRAMENTAS)]
        fada.solicitar_ferramenta(ferramenta)

        time.sleep(0.5)

        # Registra os dois tipos de item por ciclo
        for item in itens:
            fada.registrar_atividade(estacao, item, 1)

        fada.enviar_heartbeat(f"Ciclo {ciclo} concluído")

    fada.enviar_heartbeat("Concluído")


if __name__ == '__main__':
    logging.info("🌸 Iniciando Fadas — Etapa 5")
    threads = [
        threading.Thread(target=fada_atividade, args=("Iridessa",   "Primavera"), name="Iridessa"),
        threading.Thread(target=fada_atividade, args=("Silvermist", "Primavera"), name="Silvermist"),
    ]
    for t in threads: t.start()
    for t in threads: t.join()
    logging.info("🌸 Fim das atividades.")