"""
monitor_server.py — Etapa 5 (corrigido)
Lê diretamente de todas as filas do sistema como observador passivo.
Não precisa de monitor_patch nos outros processos.
"""

import asyncio
import json
import logging
import threading
import time
import copy
from typing import Set

import pika
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

RABBIT_HOST = 'localhost'
RABBIT_PORT = 5672
RABBIT_USER = 'guest'
RABBIT_PASS = 'guest'

EX_DIRECT  = 'fadas.direct'
EX_TOPIC   = 'fadas.topic'
EX_FANOUT  = 'fadas.fanout'

SERVER_PORT = 8080

logging.basicConfig(level=logging.INFO, format='%(asctime)s - [MONITOR] - %(message)s')

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ── Estado global ─────────────────────────────────────────────────────────────
state = {
    "processes": {
        "Cartografo":      {"status": "unknown", "lamport": 0},
        "GuardiaoPozinho": {"status": "unknown", "lamport": 0},
        "FadaArtesa":      {"status": "unknown", "lamport": 0},
        "RainhaClarion":   {"status": "unknown", "lamport": 0},
        "Iridessa":        {"status": "unknown", "lamport": 0},
        "Silvermist":      {"status": "unknown", "lamport": 0},
    },
    "inventario": {"Gota de Orvalho Coletada": 0, "Folha Nova Trazida": 0},
    "po_magico": 100,
    "ferramentas": 0,
    "lider": None,
    "vetorial": [0, 0, 0, 0, 0, 0],
    "lamport_global": 0,
    "queues": {
        "fila.inventario": 0,
        "fila.guardiao":   0,
        "fila.artesa":     0,
        "fila.eleicao":    0,
        "fila.heartbeat":  0,
    },
    "total_msgs": 0,
    "eventos": [],  # últimos eventos para o log
}

# ── WebSocket manager ─────────────────────────────────────────────────────────
class ConnectionManager:
    def __init__(self):
        self.active: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def connect(self, ws: WebSocket):
        await ws.accept()
        async with self._lock:
            self.active.add(ws)

    async def disconnect(self, ws: WebSocket):
        async with self._lock:
            self.active.discard(ws)

    async def broadcast(self, msg: dict):
        if not self.active:
            return
        data = json.dumps(msg, ensure_ascii=False)
        dead = set()
        async with self._lock:
            targets = set(self.active)
        for ws in targets:
            try:
                await ws.send_text(data)
            except Exception:
                dead.add(ws)
        if dead:
            async with self._lock:
                self.active -= dead

manager = ConnectionManager()
_event_queue: asyncio.Queue = None


def atualizar_processo(origem, lamport, vetor=None):
    if origem in state["processes"]:
        state["processes"][origem]["status"]  = "online"
        state["processes"][origem]["lamport"] = lamport
    state["lamport_global"] = max(state["lamport_global"], lamport)
    state["total_msgs"] += 1
    if vetor and len(vetor) == len(state["vetorial"]):
        for i, v in enumerate(vetor):
            state["vetorial"][i] = max(state["vetorial"][i], v)


def processar(body: bytes, fila: str) -> dict | None:
    try:
        raw = json.loads(body.decode('utf-8'))

        # ── Envelope padrão (tem "metadados") ────────────────────────────────
        if "metadados" in raw:
            meta   = raw.get("metadados", {})
            corpo  = raw.get("corpo", {})
            dados  = corpo.get("dados", {})
            origem  = meta.get("origem", "?")
            acao    = corpo.get("acao", "?")
            lamport = meta.get("lamport", 0)
            vetor   = meta.get("vetor", [])

            atualizar_processo(origem, lamport, vetor)

            # Marca servidores que receberam mensagem como online
            mapa_fila_proc = {
                "fila.guardiao":   "GuardiaoPozinho",
                "fila.artesa":     "FadaArtesa",
                "fila.inventario": "RainhaClarion",
                "fila.eleicao":    "RainhaClarion",
                "fila.heartbeat":  "RainhaClarion",
            }
            if fila in mapa_fila_proc:
                proc = mapa_fila_proc[fila]
                state["processes"][proc]["status"] = "busy"

            # Atualiza fila
            if fila in state["queues"]:
                state["queues"][fila] = max(0, state["queues"][fila] + 1)

            level = "info"
            msg   = f"📨 {origem} → {acao}"

            if acao == "PEDIR_PO":
                qtd = dados.get("qtd", 0)
                msg = f"✨ {origem} pediu {qtd}mg de pó"
                state["processes"]["GuardiaoPozinho"]["status"] = "busy"

            elif acao == "CRIAR_FERRAMENTA":
                tipo = dados.get("tipo_ferramenta", "?")
                msg  = f"🔨 {origem} pediu: {tipo}"
                state["processes"]["FadaArtesa"]["status"] = "busy"

            elif acao == "REGISTRO_ATIVIDADE":
                item = dados.get("item", "")
                qtd  = dados.get("quantidade", 0)
                msg  = f"📦 {origem}: {item} (qtd={qtd})"
                level = "ok"
                # Atualiza inventário imediatamente (otimismo)
                if "Gota" in item:
                    state["inventario"]["Gota de Orvalho Coletada"] += qtd
                elif "Folha" in item:
                    state["inventario"]["Folha Nova Trazida"] += qtd
                state["processes"]["RainhaClarion"]["status"] = "busy"

            elif acao == "ELEICAO":
                cand = dados.get("candidata", origem)
                msg  = f"🗳️ {cand} candidatou-se (Bully)"
                level = "warn"

            elif acao == "STATUS_FADA":
                status = dados.get("status", "?")
                msg    = f"💓 Heartbeat de {origem}: {status}"
                if origem in state["processes"]:
                    state["processes"][origem]["fairy_status"] = status
                    if status == "Concluído":
                        state["processes"][origem]["status"] = "online"

            elif acao == "NOVO_LIDER":
                lider = dados.get("lider", "?")
                state["lider"] = lider
                msg   = f"👑 Novo líder: {lider}"
                level = "ok"

            elif acao == "PO_RECEBIDO":
                qtd      = dados.get("qtd", 0)
                estoque  = dados.get("estoque_restante", state["po_magico"])
                state["po_magico"] = estoque
                state["processes"]["GuardiaoPozinho"]["status"] = "online"
                msg   = f"✅ {origem} recebeu {qtd}mg de pó — estoque: {estoque}mg"
                level = "ok"

            elif acao == "FERRAMENTA_RECEBIDA":
                tipo = dados.get("tipo_ferramenta", "?")
                state["ferramentas"] += 1
                state["processes"]["FadaArtesa"]["status"] = "online"
                msg   = f"🔨 {origem} recebeu: {tipo} (total={state['ferramentas']})"
                level = "ok"

            # Drena fila após processar
            if fila in state["queues"]:
                state["queues"][fila] = max(0, state["queues"][fila] - 1)

            return {"type": "event", "origem": origem, "acao": acao,
                    "msg": msg, "level": level, "lamport": lamport,
                    "state": copy.deepcopy(state)}

        # ── Resposta simples (sem "metadados") ────────────────────────────────
        else:
            status  = raw.get("status", "?")
            lamport = raw.get("lamport", 0)
            lider   = raw.get("lider")
            state["lamport_global"] = max(state["lamport_global"], lamport)
            state["total_msgs"] += 1

            if lider:
                state["lider"] = lider

            # Inferências a partir da resposta
            if "estoque_restante" in raw:
                state["po_magico"] = raw["estoque_restante"]
                state["processes"]["GuardiaoPozinho"]["status"] = "online"
                msg = f"↩ Guardião: {status} — estoque={raw['estoque_restante']}mg"

            elif "mensagem" in raw and "entregue" in raw.get("mensagem", ""):
                state["ferramentas"] += 1
                state["processes"]["FadaArtesa"]["status"] = "online"
                msg = f"↩ Artesã: {raw.get('mensagem', status)}"

            elif status in ("SUCESSO", "OK"):
                state["processes"]["RainhaClarion"]["status"] = "online"
                msg = f"↩ Resposta: {status}"
            else:
                msg = f"↩ {status}"

            level = "ok" if status in ("OK", "SUCESSO", "VITORIA") else "warn"
            return {"type": "response", "msg": msg, "level": level,
                    "lamport": lamport, "state": copy.deepcopy(state)}

    except Exception as e:
        logging.error(f"Erro ao processar: {e}")
        return None


def rabbit_thread(loop):
    try:
        creds  = pika.PlainCredentials(RABBIT_USER, RABBIT_PASS)
        params = pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                                           credentials=creds, heartbeat=60)
        conn  = pika.BlockingConnection(params)
        canal = conn.channel()

        canal.exchange_declare(exchange=EX_DIRECT, exchange_type='direct', durable=True)
        canal.exchange_declare(exchange=EX_TOPIC,  exchange_type='topic',  durable=True)
        canal.exchange_declare(exchange=EX_FANOUT, exchange_type='fanout', durable=True)

        # Spy queues — uma por fila do sistema
        spies = {
            'spy.inv':   (EX_DIRECT, 'reino.inventario.registrar', 'fila.inventario'),
            'spy.guard': (EX_DIRECT, 'reino.po.pedido',            'fila.guardiao'),
            'spy.art':   (EX_DIRECT, 'reino.artesa.ferramenta',    'fila.artesa'),
            'spy.ele':   (EX_DIRECT, 'reino.eleicao.candidatura',  'fila.eleicao'),
            'spy.hb':    (EX_TOPIC,  'reino.fada.heartbeat',       'fila.heartbeat'),
            'spy.conf':  (EX_TOPIC,  'reino.fada.confirmacao',     'confirmacao'),
            'spy.fan':   (EX_FANOUT, '',                           'fanout'),
        }

        for spy, (ex, rk, _) in spies.items():
            canal.queue_declare(queue=spy, exclusive=False, auto_delete=True, durable=False)
            canal.queue_bind(queue=spy, exchange=ex, routing_key=rk)

        canal.basic_qos(prefetch_count=50)

        def make_cb(fila_sistema):
            def cb(ch, method, props, body):
                evento = processar(body, fila_sistema)
                if evento:
                    asyncio.run_coroutine_threadsafe(_event_queue.put(evento), loop)
            return cb

        for spy, (_, _, fila_sis) in spies.items():
            canal.basic_consume(queue=spy, on_message_callback=make_cb(fila_sis), auto_ack=True)

        logging.info("🐇 Monitor escutando todas as filas...")
        canal.start_consuming()

    except Exception as e:
        logging.error(f"Erro RabbitMQ: {e}")


async def broadcaster():
    global _event_queue
    _event_queue = asyncio.Queue()
    loop = asyncio.get_running_loop()
    threading.Thread(target=rabbit_thread, args=(loop,), daemon=True).start()
    logging.info("📡 Broadcaster iniciado.")
    while True:
        try:
            evento = await asyncio.wait_for(_event_queue.get(), timeout=1.0)
            await manager.broadcast(evento)
        except asyncio.TimeoutError:
            if manager.active:
                await manager.broadcast({"type": "ping", "ts": time.time()})
        except Exception as e:
            logging.error(f"Broadcaster: {e}")


@app.on_event("startup")
async def startup():
    asyncio.create_task(broadcaster())

@app.get("/state")
async def get_state():
    return copy.deepcopy(state)

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await manager.connect(ws)
    try:
        await ws.send_text(json.dumps({"type": "init", "state": copy.deepcopy(state)}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        await manager.disconnect(ws)
    except Exception:
        await manager.disconnect(ws)

if __name__ == "__main__":
    print("=" * 50)
    print("  🧚 Reino das Fadas — Monitor v3")
    print(f"  WebSocket: ws://localhost:{SERVER_PORT}/ws")
    print(f"  Estado:    http://localhost:{SERVER_PORT}/state")
    print("=" * 50)
    uvicorn.run(app, host="0.0.0.0", port=SERVER_PORT, log_level="warning")