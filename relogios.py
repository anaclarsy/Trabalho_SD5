"""
relogios.py — Etapa 4: Relógios Lógicos do Reino das Fadas

Contém:
  - RelogioLamport : relógio de Lamport para ordenação parcial de eventos
  - RelogioVetorial: relógio vetorial para detecção de causalidade / concorrência
"""

import threading
import logging


# ──────────────────────────────────────────────────────────────────────────────
# Relógio de Lamport
# ──────────────────────────────────────────────────────────────────────────────

class RelogioLamport:
    """
    Relógio lógico escalar de Lamport.

    Regras:
      - Evento interno  → clock += 1
      - Envio de msg    → clock += 1  (antes de enviar; inclui clock na msg)
      - Recepção de msg → clock = max(local, recebido) + 1
    """

    def __init__(self, nome_processo: str):
        self.nome = nome_processo
        self._clock = 0
        self._lock = threading.Lock()

    # --- operações básicas ---------------------------------------------------

    def evento_interno(self) -> int:
        """Registra evento interno e retorna novo valor."""
        with self._lock:
            self._clock += 1
            logging.debug(f"[Lamport][{self.nome}] evento interno → {self._clock}")
            return self._clock

    def enviar(self) -> int:
        """Incrementa antes de enviar; retorna timestamp a ser embutido na msg."""
        with self._lock:
            self._clock += 1
            ts = self._clock
            logging.info(f"[Lamport][{self.nome}] ENVIO → timestamp={ts}")
            return ts

    def receber(self, ts_recebido: int) -> int:
        """Atualiza ao receber msg com timestamp ts_recebido."""
        with self._lock:
            self._clock = max(self._clock, ts_recebido) + 1
            logging.info(
                f"[Lamport][{self.nome}] RECEPÇÃO ts_msg={ts_recebido} → clock={self._clock}"
            )
            return self._clock

    @property
    def valor(self) -> int:
        with self._lock:
            return self._clock


# ──────────────────────────────────────────────────────────────────────────────
# Relógio Vetorial
# ──────────────────────────────────────────────────────────────────────────────

class RelogioVetorial:
    """
    Relógio vetorial.

    Cada processo mantém um vetor V onde V[i] é o número de eventos
    que o processo i conhece (causalmente).

    Regras:
      - Evento interno  → V[self] += 1
      - Envio de msg    → V[self] += 1  (envia cópia do vetor na msg)
      - Recepção de msg → V[self] += 1 ; V[j] = max(V[j], Vm[j]) para todo j ≠ self
    """

    def __init__(self, nome_processo: str, todos_processos: list):
        """
        nome_processo  : identificador deste processo (str)
        todos_processos: lista ordenada com os nomes de TODOS os processos do sistema
        """
        self.nome = nome_processo
        self._processos = list(todos_processos)
        self._idx = self._processos.index(nome_processo)
        self._v = [0] * len(self._processos)
        self._lock = threading.Lock()

    # --- operações básicas ---------------------------------------------------

    def evento_interno(self) -> list:
        with self._lock:
            self._v[self._idx] += 1
            snapshot = list(self._v)
            logging.debug(f"[Vetorial][{self.nome}] evento interno → {snapshot}")
            return snapshot

    def enviar(self) -> list:
        """Incrementa V[self] e retorna cópia do vetor para anexar à msg."""
        with self._lock:
            self._v[self._idx] += 1
            snapshot = list(self._v)
            logging.info(f"[Vetorial][{self.nome}] ENVIO → {snapshot}")
            return snapshot

    def receber(self, vetor_recebido: list) -> list:
        """Atualiza ao receber msg com vetor_recebido."""
        with self._lock:
            self._v[self._idx] += 1
            for j in range(len(self._v)):
                if j != self._idx:
                    self._v[j] = max(self._v[j], vetor_recebido[j])
            snapshot = list(self._v)
            logging.info(
                f"[Vetorial][{self.nome}] RECEPÇÃO vm={vetor_recebido} → {snapshot}"
            )
            return snapshot

    @property
    def valor(self) -> list:
        with self._lock:
            return list(self._v)

    # --- comparações de causalidade -----------------------------------------

    @staticmethod
    def aconteceu_antes(v1: list, v2: list) -> bool:
        """Retorna True se v1 → v2 (v1 aconteceu-antes de v2)."""
        return all(a <= b for a, b in zip(v1, v2)) and any(a < b for a, b in zip(v1, v2))

    @staticmethod
    def sao_concorrentes(v1: list, v2: list) -> bool:
        """Retorna True se v1 ∥ v2 (eventos simultâneos / sem relação causal)."""
        return not RelogioVetorial.aconteceu_antes(v1, v2) \
           and not RelogioVetorial.aconteceu_antes(v2, v1)


# ──────────────────────────────────────────────────────────────────────────────
# Utilitário: injeta timestamps em envelope padrão
# ──────────────────────────────────────────────────────────────────────────────

def adicionar_timestamps(envelope: dict, lamport_ts: int, vetor_ts: list) -> dict:
    """Insere os timestamps lógicos nos metadados do envelope."""
    envelope.setdefault("metadados", {})
    envelope["metadados"]["lamport"] = lamport_ts
    envelope["metadados"]["vetor"]   = vetor_ts
    return envelope


def extrair_timestamps(envelope: dict):
    """Retorna (lamport_ts, vetor_ts) dos metadados; None se ausente."""
    meta = envelope.get("metadados", {})
    return meta.get("lamport"), meta.get("vetor")
