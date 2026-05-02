# BBS - Bulletin Board System (Parte 4)

Sistema distribuído de troca de mensagens desenvolvido para a disciplina de Sistemas Distribuídos.

Na **Parte 4**, o foco principal é a **Eleição de Líder** e a **Sincronização de Relógios**, tirando a responsabilidade de gerenciar o tempo do serviço de referência e passando para os próprios servidores.

## Como executar

```bash
cd bbs
docker compose up --build
```

Broker Req/Rep, proxy Pub/Sub, serviço de referência e servidores ficam em execução contínua.
Clientes são bots e executam em loop infinito para facilitar os testes da disciplina.

## O que mudou na Parte 4?

Anteriormente, os servidores pegavam a hora certa com o serviço de referência. Agora, os próprios servidores se organizam para eleger um coordenador que dita a hora para todo mundo.

### 1. Serviço de referência atualizado

O endpoint de `heartbeat` no serviço de referência continua existindo para avisar que o servidor está vivo, mas **não retorna mais a hora correta**. Ele apenas responde **"OK"**.

### 2. Eleição de coordenador

Se um servidor perceber que está sem coordenador (ou o atual caiu), ele inicia uma eleição:

- **Pedido**: envia um `REQ: election` para os outros servidores.
- **Resposta**: os outros respondem com `REP: OK`.
- **Anúncio**: quem vence a eleição avisa todo mundo publicando seu nome no tópico `servers` via Pub/Sub.

### 3. Sincronização de relógio (Berkeley)

Para manter todo mundo na mesma hora, usamos o **Algoritmo de Berkeley**:

- A cada **15 mensagens** trocadas, os servidores pedem a hora para o servidor que foi eleito coordenador.
- **Fluxo**: `Servidor (REQ) -> Coordenador (REP) -> Servidor atualiza seu relógio`.

## Grupo

| Integrante | Linguagem  |
|------------|------------|
| Alexandre  | Go         |
| Gabriel    | Python     |
| Kawan      | TypeScript |
