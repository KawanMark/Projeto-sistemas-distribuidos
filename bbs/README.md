# BBS — Bulletin Board System (Parte 1)

Sistema distribuído de troca de mensagens desenvolvido para a disciplina de Sistemas Distribuídos.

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

Os containers sobem automaticamente. Clientes são bots que executam e encerram; broker e servidores ficam em execução contínua.

## Arquitetura

```
Clientes (REQ)  →  Broker (ROUTER:5555 / DEALER:5556)  →  Servidores (REP)
```

- 1 broker (Python/ZMQ proxy ROUTER↔DEALER)
- 2 servidores × 3 linguagens = 6 servidores
- 2 clientes × 3 linguagens = 6 clientes
- Total: 13 containers

## Escolhas técnicas

### Serialização
**MessagePack** — formato binário compacto, suportado em Python (`msgpack`), Go (`vmihailenco/msgpack`) e TypeScript (`msgpackr`). Toda mensagem trafegada na rede é serializada em MessagePack; o armazenamento em disco usa texto simples.

### Formato de mensagem

**Request** (cliente → servidor):
```
{ version, type:"request", action, timestamp, client_id, [username], [channel] }
```

**Response** (servidor → cliente):
```
{ version, type:"response", action, timestamp, server_id, status:"ok"|"error", [channels], [error_code], [error_message] }
```

O campo `version` permite evolução do protocolo nas próximas partes sem quebrar compatibilidade.

### Persistência
Cada servidor mantém seu próprio diretório `/app/data` (montado em volume Docker exclusivo):
- `channels.txt` — um canal por linha; inicializado com `geral`
- `logins.jsonl` — append-only, um JSON por linha com `username` e `timestamp`

### Validações definidas pelo grupo
- Username: `^[a-zA-Z0-9_]{3,20}$`
- Canal: `^[a-z0-9_-]{2,30}$`
- Login sem senha (protótipo)
- Canal duplicado: retorna `error` com `error_code: CHANNEL_ALREADY_EXISTS`

### Dependências
| Linguagem  | ZMQ                    | MessagePack              |
|------------|------------------------|--------------------------|
| Python     | pyzmq                  | msgpack                  |
| Go         | pebbe/zmq4             | vmihailenco/msgpack/v5   |
| TypeScript | zeromq (v6 beta)       | msgpackr                 |

### OOP por linguagem
- **Python** — classe `Store` encapsula persistência
- **Go** — struct `Store` com métodos, construtor `NewStore`
- **TypeScript** — classe `Store` com métodos tipados
