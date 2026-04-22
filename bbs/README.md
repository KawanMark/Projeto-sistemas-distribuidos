# BBS - Bulletin Board System (Parte 3)

Sistema distribuido de troca de mensagens desenvolvido para a disciplina de Sistemas Distribuidos.

## Grupo

| Integrante | Linguagem  |
|------------|------------|
| Alexandre  | Go         |
| Gabriel    | Python     |
| Kawan      | TypeScript |

## Como executar

```bash
cd bbs
docker compose up --build
```

Broker Req/Rep, proxy Pub/Sub, servico de referencia e servidores ficam em execucao continua.
Clientes sao bots e executam em loop infinito para facilitar os testes da disciplina.

## Arquitetura

### Req/Rep (controle)

```
Clientes (REQ)  ->  Broker (ROUTER:5555 / DEALER:5556)  ->  Servidores (REP)
```

### Pub/Sub (publicacao)

```
Servidores (PUB)  ->  Proxy Pub/Sub (XSUB:5557 / XPUB:5558)  ->  Clientes (SUB)
```

### Servico de referencia (rank, lista e sincronizacao)

```
Servidores (REQ)  ->  Referencia (REP:5560)
```

Operacoes implementadas no servico de referencia:
- `get_rank`: servidor solicita rank ao iniciar;
- `list_servers`: servidor solicita lista de servidores ativos (nome e rank);
- `heartbeat`: servidor informa liveness e recebe hora de referencia para ajuste de relogio fisico.

### Topologia de containers

- 1 broker Req/Rep (Python/ZMQ)
- 1 proxy Pub/Sub (Python/ZMQ)
- 1 servico de referencia (Python/ZMQ)
- 2 servidores x 3 linguagens = 6 servidores
- 2 clientes x 3 linguagens = 6 clientes
- Total: 15 containers

## Escolhas tecnicas

### Serializacao

**MessagePack** para trafego em rede entre todas as linguagens:
- Python: `msgpack`
- Go: `vmihailenco/msgpack/v5`
- TypeScript: `msgpackr`

### Formato de mensagens (cliente/servidor)

**Request** (cliente -> servidor):

```
{
  version,
  type:"request",
  action,
  timestamp,
  client_id,
  logical_clock,
  [username],
  [channel],
  [message]
}
```

**Response** (servidor -> cliente):

```
{
  version,
  type:"response",
  action,
  timestamp,
  server_id,
  server_rank,
  status:"ok"|"error",
  logical_clock,
  [channels],
  [error_code],
  [error_message]
}
```

### Formato de publicacao (servidor -> subscribers)

Canal e usado como topico Pub/Sub.

**Topico**: `channel`

**Payload**:

```
{
  version,
  type:"publication",
  action:"publish_message",
  timestamp,
  server_id,
  server_rank,
  client_id,
  channel,
  message,
  request_timestamp,
  logical_clock
}
```

### Formato de mensagens com o servico de referencia

**Reference Request** (servidor -> referencia):

```
{
  version,
  type:"reference_request",
  action:"get_rank"|"list_servers"|"heartbeat",
  server_name,
  timestamp,
  logical_clock,
  [server_rank]
}
```

**Reference Response** (referencia -> servidor):

```
{
  version,
  type:"reference_response",
  action,
  status:"ok"|"error",
  timestamp,
  reference_time,
  logical_clock,
  [rank],
  [servers],
  [result],
  [error_code],
  [error_message]
}
```

## Parte 3 - Relogios e heartbeat

### Relogio logico (Lamport)

Implementado em clientes e servidores nas 3 linguagens.

Regras aplicadas:
1. antes de cada envio de mensagem, incrementa o contador local e envia `logical_clock`;
2. no recebimento, atualiza contador local para `max(contador_local, contador_recebido)`.

Todas as mensagens de rede relevantes agora carregam timestamp e relogio logico.

### Sincronizacao do relogio fisico dos servidores

Cada servidor mantem um relogio fisico local com offset ajustavel.

No `get_rank`, `list_servers` e `heartbeat`, o servidor recebe `reference_time` e sincroniza seu offset local.
Assim, o timestamp emitido pelo servidor segue o horario de referencia da arquitetura.

### Heartbeat e disponibilidade

- Heartbeat enviado a cada `10` mensagens de clientes recebidas (`HEARTBEAT_EVERY_MESSAGES=10`);
- Servico de referencia remove servidores sem heartbeat dentro do TTL (`HEARTBEAT_TTL_SECONDS=30`);
- `list_servers` retorna apenas servidores disponiveis no momento.

## Persistencia em disco

Cada servidor mantem armazenamento local no volume `/app/data`:

- `channels.txt`: canais conhecidos (1 por linha)
- `logins.jsonl`: eventos de login
- `requests.jsonl`: requests recebidos via Req/Rep
- `responses.jsonl`: responses enviadas via Req/Rep
- `publications.jsonl`: mensagens publicadas nos canais

Formato JSONL (append-only) para auditoria e recuperacao futura de historico.

## Observacoes de conformidade com o enunciado da Parte 3

- `docker-compose.yaml` atualizado com novo servico `reference`;
- codigo fonte do servico de referencia implementado em `broker/reference_service.py`;
- servidores alterados para relogio logico, heartbeat e sincronizacao de relogio fisico;
- bots alterados para relogio logico;
- broker e proxy mantidos sem mudanca funcional.
