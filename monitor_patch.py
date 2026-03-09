"""
monitor_patch.py — Etapa 5 (versão simplificada)
Versão sem interceptação de canal — o monitor_server.py já lê
diretamente dos exchanges fadas.topic e fadas.fanout.
Esta função existe só para não dar erro de import nos outros arquivos.
"""

import logging
log = logging.getLogger("monitor_patch")

def instalar_monitor(canal):
    """
    Não faz nada — o monitor_server.py já escuta os exchanges diretamente.
    Mantido para compatibilidade com os imports nos outros arquivos.
    """
    log.debug("Monitor patch: modo passivo (monitor lê exchanges diretamente).")
    return canal
