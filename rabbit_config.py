"""
rabbit_config.py — Etapa 5
Configurações centrais do RabbitMQ para o Reino das Fadas.

Topologia de filas e exchanges:
  ┌──────────────────────────────────────────────────────────────────┐
  │  EXCHANGES                                                       │
  │  • fadas.direct   (direct)  — comandos ponto-a-ponto            │
  │  • fadas.fanout   (fanout)  — broadcasts (ex: anúncio de líder) │
  │  • fadas.topic    (topic)   — eventos filtráveis por routing key │
  │                                                                  │
  │  FILAS PRINCIPAIS                                                │
  │  • fila.inventario     — Rainha Clarion recebe registros        │
  │  • fila.guardiao       — Guardião recebe pedidos de pó          │
  │  • fila.artesa         — Artesã recebe pedidos de ferramentas   │
  │  • fila.eleicao        — Rainha coordena votações Bully         │
  │  • fila.heartbeat      — Heartbeats UDP → agora assíncronos     │
  │  • fila.reply.<nome>   — Respostas individuais por fada         │
  └──────────────────────────────────────────────────────────────────┘
"""

RABBIT_HOST = 'localhost'
RABBIT_PORT = 5672
RABBIT_USER = 'guest'
RABBIT_PASS = 'guest'

# ── Exchanges ──────────────────────────────────────────────────────────────────
EX_DIRECT = 'fadas.direct'    # comandos diretos (roteamento por chave exata)
EX_FANOUT = 'fadas.fanout'    # broadcast para todos os processos
EX_TOPIC  = 'fadas.topic'     # eventos com routing key hierárquica

# ── Filas ──────────────────────────────────────────────────────────────────────
FILA_INVENTARIO  = 'fila.inventario'    # Rainha Clarion — registros de atividade
FILA_GUARDIAO    = 'fila.guardiao'      # Guardião — pedidos de pó mágico
FILA_ARTESA      = 'fila.artesa'        # Fada Artesã — criação de ferramentas
FILA_ELEICAO     = 'fila.eleicao'       # Rainha — candidaturas ao Bully
FILA_HEARTBEAT   = 'fila.heartbeat'     # heartbeats das fadas de campo
FILA_BROADCAST   = 'fila.broadcast'     # mensagens fanout (anúncios de líder, etc.)

# ── Routing Keys (topic exchange) ──────────────────────────────────────────────
RK_INVENTARIO  = 'reino.inventario.registrar'
RK_PO_PEDIDO   = 'reino.po.pedido'
RK_FERRAMENTA  = 'reino.artesa.ferramenta'
RK_ELEICAO     = 'reino.eleicao.candidatura'
RK_HEARTBEAT   = 'reino.fada.heartbeat'
RK_LIDER       = 'reino.eleicao.lider'       # anúncio de novo líder (fanout)

# ── Lista de processos (para relógios vetoriais) ───────────────────────────────
PROCESSOS = ["Cartografo", "GuardiaoPozinho", "FadaArtesa", "RainhaClarion", "Iridessa", "Silvermist"]