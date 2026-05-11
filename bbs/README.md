# BBS - Bulletin Board System (Parte 5)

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
  message_id,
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

## Parte 5 - Consistencia e replicacao

### Metodo escolhido

O metodo escolhido foi **replica ativa com propagacao de operacoes por push**, usando **consistencia eventual**. Esta escolha segue a aula de Consistencia e Replicacao, em que a distribuicao de conteudo pode ser feita por replica ativa, propagando a operacao de atualizacao entre replicas, e a consistencia eventual aceita que as replicas fiquem sincronizadas apos a propagacao das escritas.

No projeto, o servidor que recebe uma mensagem de cliente atua como origem da operacao: valida a requisicao, grava a publicacao em disco e publica a mesma publicacao no topico do canal. Todos os servidores tambem assinam o barramento Pub/Sub e, ao receberem uma publicacao de mensagem, gravam a mesma entrada no proprio `publications.jsonl`.

Este metodo resolve o problema do round-robin do broker porque a mensagem deixa de ficar apenas no servidor que recebeu a requisicao. Depois da difusao, todos os servidores passam a possuir copia da publicacao, entao a parada de um servidor nao remove a unica copia daquela parte do historico.

### Relacao com a aula

- **Replica ativa:** as replicas recebem a operacao `publish_message` e aplicam a mesma atualizacao no armazenamento local.
- **Atualizacao por push:** a propagacao e iniciada pelo servidor que recebeu a escrita, sem esperar que os outros servidores pecam atualizacoes.
- **Consistencia eventual:** durante um pequeno intervalo, um servidor pode ainda nao ter recebido uma publicacao; depois da propagacao pelo Pub/Sub, todos convergem para o mesmo conjunto de publicacoes.
- **Sem sincronizacao global:** nao foi usado bloqueio global nem coordenador para ordenar todas as escritas, porque a aula mostra que garantir ordem forte pode ser custoso e o enunciado exige que todos tenham copia dos dados.

### Implementacao

- Cada publicacao possui `message_id` no formato `<server_id>:<logical_clock>` para identificar unicamente a operacao.
- Cada servidor mantem em memoria os `message_id` ja persistidos e tambem carrega esses IDs do arquivo `publications.jsonl` ao iniciar.
- Quando uma publicacao chega pelo Pub/Sub, o servidor cria o canal localmente se necessario e grava a publicacao apenas se o `message_id` ainda nao existir.
- A deduplicacao evita gravar duas vezes a propria mensagem, ja que o servidor que publicou tambem pode receber a difusao pelo Pub/Sub.
- O topico `servers` da Parte 4 continua sendo usado para anunciar coordenador; as demais mensagens recebidas pelo Subscriber sao tratadas como publicacoes de canais.

### Ajuste em relacao ao metodo teorico

No modelo teorico de replica ativa, todas as replicas executam a mesma operacao. Neste projeto, para manter compatibilidade com o broker em round-robin e com os clientes existentes, apenas o servidor que recebeu a requisicao responde ao cliente. As demais replicas executam a parte persistente da operacao ao receberem a publicacao pelo Pub/Sub. Assim, a replicacao fica eventual e idempotente: se uma publicacao for recebida mais de uma vez, o `message_id` impede duplicidade no historico.

Como o Pub/Sub simples nao confirma recebimento para o publisher, a implementacao assume execucao normal dos containers conectados ao proxy. Isso e coerente com a proposta do projeto, pois o objetivo da Parte 5 e evitar que o round-robin deixe cada servidor com apenas uma parte do historico durante a execucao do sistema.

### Como verificar

1. Execute `docker compose up --build` na pasta `bbs`.
2. Aguarde os bots publicarem mensagens em canais.
3. Observe nos logs dos servidores as entradas `REPL_RECV`, indicando que uma publicacao recebida por um servidor foi gravada por outro.
4. Compare os arquivos `publications.jsonl` nos volumes dos servidores; as mesmas publicacoes devem aparecer em todos, identificadas pelo mesmo `message_id`.

### Conformidade com a Parte 5

- Codigo dos servidores Python, Go e TypeScript atualizado com replica de publicacoes.
- `README.md` atualizado com o metodo escolhido, a relacao com a aula e a explicacao da implementacao.
- Broker, proxy e clientes mantidos sem mudanca funcional.

## Observacoes de conformidade com o enunciado da Parte 3

- `docker-compose.yaml` atualizado com novo servico `reference`;
- codigo fonte do servico de referencia implementado em `broker/reference_service.py`;
- servidores alterados para relogio logico, heartbeat e sincronizacao de relogio fisico;
- bots alterados para relogio logico;
- broker e proxy mantidos sem mudanca funcional.
