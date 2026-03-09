# Reino das Fadas — Etapa 5: Middleware RabbitMQ

## Visão Geral

Esta etapa integra o **RabbitMQ** como middleware de mensageria ao projeto, substituindo a comunicação direta por soquetes TCP/UDP por um sistema de filas assíncrono e tolerante a falhas.

---

## Arquivos

*rabbit_config.py*  Atua como o ponto central de configuração do middleware. Ele define as constantes globais do sistema, incluindo os nomes das Exchanges, as Queues (filas) e as Routing Keys necessárias para o roteamento correto das mensagens entre as fadas.

*rabbit_utils.py:* Funciona como uma camada de abstração (helper) para a biblioteca pika. Ele centraliza a lógica de abertura de conexões, declaração da topologia (criação de filas e trocas) e as funções genéricas de publicação, evitando repetição de código nos outros arquivos.

*docker-compose.yml:* Define o ambiente de infraestrutura. Ele é responsável por subir o contêiner do Broker RabbitMQ, garantindo que o serviço de mensageria esteja disponível e acessível para todos os outros componentes do sistema.

*requirements.txt:* Documenta as dependências do projeto, com a inclusão obrigatória da biblioteca pika, que é o cliente Python padrão para interagir com o protocolo AMQP do RabbitMQ.

*relogios.py:* Mantém a implementação dos Relógios de Lamport e Vetoriais. Este arquivo permanece inalterado, pois a lógica de ordenação de eventos e causalidade é independente do meio de transporte (seja Sockets ou RabbitMQ).

*cartografo.py:* Responsável pela descoberta de serviços. Ele foi atualizado para operar em modo dual, mantendo suas funções originais, mas agora integrando um consumer RabbitMQ para identificar e registrar novos nós que entram na rede.

*guardiao_pozinho.py:* Gerencia o estoque de pó mágico e a exclusão mútua. A mudança principal foi a implementação de um consumer com a configuração prefetch=1, garantindo que ele processe uma requisição de recurso por vez, preservando a consistência do estoque.

*fada_artesa.py:* Responsável pela produção de ferramentas. Assim como o guardião, agora utiliza um consumer com prefetch=1 para realizar o balanceamento de carga de trabalho, recebendo novas tarefas apenas quando estiver disponível.

*rainha_clarion.py:* O núcleo de coordenação (inventário, eleição de líder e monitoramento de saúde). Houve uma mudança estrutural profunda: as comunicações diretas via TCP/UDP foram totalmente substituídas por trocas de mensagens via RabbitMQ, utilizando filas para heartbeats e eleição.

*fada_especialista.py:* Representa as fadas de campo (como Iridessa e Silvermist). Toda a sua lógica de comunicação foi migrada para o modelo de Publicação/Assinatura, enviando e recebendo dados exclusivamente através das rotas definidas no Broker.
---

## Topologia RabbitMQ

```
EXCHANGES
  fadas.direct (direct)   →  roteamento por chave exata
  fadas.topic  (topic)    →  filtro por padrão hierárquico
  fadas.fanout (fanout)   →  broadcast para todos os consumidores

FILAS E BINDINGS
  fila.inventario   ← fadas.direct  [reino.inventario.registrar]
  fila.guardiao     ← fadas.direct  [reino.po.pedido]
  fila.artesa       ← fadas.direct  [reino.artesa.ferramenta]
  fila.eleicao      ← fadas.direct  [reino.eleicao.candidatura]
  fila.heartbeat    ← fadas.topic   [reino.fada.heartbeat]
  fila.broadcast    ← fadas.fanout  (sem routing key)
  reply.<fada>.<id> ← (exclusiva, auto-delete — padrão RPC over MQ)
```

---

## Como Executar

### Pré-requisitos

```bash
# 1. Instalar dependência Python
pip install -r requirements.txt

# 2. Subir o broker RabbitMQ via Docker
docker-compose up -d

# Aguarde ~10s para o broker estar pronto.
# Interface de gerenciamento: http://localhost:15672 (guest/guest)
```

### Execução (5 terminais)

```bash
# Terminal 1 — Cartógrafo (descoberta de serviços)
python cartografo.py

# Terminal 2 — Guardião do Pó Mágico (estoque + exclusão mútua)
python guardiao_pozinho.py

# Terminal 3 — Fada Artesã (produção de ferramentas)
python fada_artesa.py

# Terminal 4 — Rainha Clarion (inventário + eleição + heartbeats)
python rainha_clarion.py

# Terminal 5 — Fadas de campo (Iridessa + Silvermist concorrentes)
python fada_especialista.py
```

Todos os arquivos devem estar na **mesma pasta**.