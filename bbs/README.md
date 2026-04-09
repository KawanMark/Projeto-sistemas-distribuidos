# BBS — Bulletin Board System (Parte 2)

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

Os containers sobem automaticamente. Broker de Req/Rep, proxy Pub/Sub e servidores ficam em execucao continua; clientes sao bots e executam em loop infinito para facilitar os testes.

## Arquitetura

### Req/Rep (controle)

```
Clientes (REQ)  ->  Broker (ROUTER:5555 / DEALER:5556)  ->  Servidores (REP)
```

### Pub/Sub (publicacao)

```
Servidores (PUB)  ->  Proxy Pub/Sub (XSUB:5557 / XPUB:5558)  ->  Clientes (SUB)
```

- 1 broker Req/Rep (Python/ZMQ)
- 1 proxy Pub/Sub (Python/ZMQ)
- 2 servidores x 3 linguagens = 6 servidores
- 2 clientes x 3 linguagens = 6 clientes
- Total: 14 containers

## Escolhas tecnicas

### Serializacao

**MessagePack** para trafego em rede entre todas as linguagens:
- Python: `msgpack`
- Go: `vmihailenco/msgpack/v5`
- TypeScript: `msgpackr`

### Formato de mensagens (Req/Rep)

**Request** (cliente -> servidor):

```
{ version, type:"request", action, timestamp, client_id, [username], [channel], [message] }
```

**Response** (servidor -> cliente):

```
{ version, type:"response", action, timestamp, server_id, status:"ok"|"error", [channels], [error_code], [error_message] }
```

### Formato de publicacao (Pub/Sub)

Canal e usado como topico do Pub/Sub.

**Topico**: `channel`

**Payload** (servidor -> subscribers):

```
{
  version,
  type:"publication",
  action:"publish_message",
  timestamp,
  server_id,
  client_id,
  channel,
  message,
  request_timestamp
}
```

O `timestamp` no request e no payload permite rastrear envio e recebimento conforme o enunciado.

## Persistencia em disco

Cada servidor mantem armazenamento local no volume `/app/data`:

- `channels.txt`: canais conhecidos (1 por linha)
- `logins.jsonl`: eventos de login
- `requests.jsonl`: requests recebidos via Req/Rep
- `responses.jsonl`: responses enviadas via Req/Rep
- `publications.jsonl`: mensagens publicadas nos canais

Formato JSONL (append-only) para facilitar auditoria e recuperacao futura de todo historico.

## Funcionamento padronizado dos bots (Parte 2)

Ao conectar, cada bot:

1. faz login;
2. lista canais e, se houver menos de 5, tenta criar um novo canal aleatorio;
3. se estiver inscrito em menos de 3 canais, realiza inscricoes aleatorias ate atingir 3 (ou esgotar opcoes);
4. entra em loop infinito:
   - escolhe um canal aleatorio da lista;
   - envia 10 mensagens aleatorias (`publish_message`) com intervalo de 1 segundo.

Quando recebe publicacoes assinadas, o cliente imprime:

- canal;
- mensagem;
- `sent_at` (timestamp da publicacao);
- `received_at` (timestamp local de recebimento).

## Containers adicionados/atualizados

- Novo container: `pubsub_proxy` usando a imagem de `broker/` e comando `python /app/pubsub_proxy.py`
- Portas internas do proxy:
  - `5557` para `XSUB`
  - `5558` para `XPUB`
- Servidores passam a usar `PUB_ADDR=tcp://pubsub_proxy:5557`
- Clientes passam a usar `SUB_ADDR=tcp://pubsub_proxy:5558`
