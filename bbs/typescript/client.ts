import { pack, unpack } from "msgpackr";
import { Request, Subscriber } from "zeromq";

function nowISO(): string {
  return new Date().toISOString().replace(/(\.\d{3})\d*Z/, "$1Z");
}

function envOr(key: string, fallback: string): string {
  return process.env[key] ?? fallback;
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

class LogicalClock {
  private value = 0;

  tick(): number {
    this.value += 1;
    return this.value;
  }

  observe(received: unknown): number {
    const incoming = Number.parseInt(String(received), 10);
    if (Number.isFinite(incoming) && incoming > this.value) {
      this.value = incoming;
    }
    return this.value;
  }
}

function mkRequest(action: string, clientID: string, clock: LogicalClock, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    version: 1,
    type: "request",
    action,
    timestamp: nowISO(),
    client_id: clientID,
    logical_clock: clock.tick(),
    ...extra
  };
}

function randomChannel(clientID: string): string {
  return `ch_${clientID}_${Math.floor(Math.random() * 900) + 100}`;
}

function randomMessage(): string {
  const samples = [
    "bom dia time",
    "deploy concluido",
    "alguem revisa PR",
    "testes passaram",
    "monitoramento estavel",
    "nova issue aberta"
  ];
  return `${samples[Math.floor(Math.random() * samples.length)]} #${Math.floor(Math.random() * 9000) + 1000}`;
}

async function sendRecv(sock: Request, req: Record<string, unknown>, clientID: string, clock: LogicalClock): Promise<Record<string, unknown>> {
  console.log(`[CLIENT:${clientID}] SEND`, req);
  await sock.send(pack(req));
  const [rawRep] = await sock.receive();
  const rep = unpack(rawRep) as Record<string, unknown>;
  clock.observe(rep["logical_clock"]);
  console.log(`[CLIENT:${clientID}] RECV`, rep);
  return rep;
}

function channelsFromResponse(rep: Record<string, unknown>): string[] {
  if (rep["status"] !== "ok") {
    return [];
  }
  const raw = rep["channels"];
  if (!Array.isArray(raw)) {
    return [];
  }
  return raw.map(String);

}

async function subscriberLoop(subSock: Subscriber, clientID: string, subscriptions: Set<string>, clock: LogicalClock) {
  for await (const [topicRaw, payloadRaw] of subSock) {
    const topic = topicRaw.toString();
    if (!subscriptions.has(topic)) {
      continue;
    }
    const payload = unpack(payloadRaw) as Record<string, unknown>;
    const message = String(payload["message"] ?? "");
    const sentAt = String(payload["timestamp"] ?? "");
    const localClock = clock.observe(payload["logical_clock"]);
    const receivedAt = nowISO();
    console.log(`[CLIENT:${clientID}] PUB_RECV channel=${topic} message=${message} sent_at=${sentAt} received_at=${receivedAt} logical_clock=${String(payload["logical_clock"] ?? "")} local_clock=${localClock}`);
  }
}

async function main() {
  const clientID = envOr("CLIENT_ID", "client_ts_1");
  const username = envOr("USERNAME", "bot_typescript");
  const reqAddr = envOr("REQUEST_ADDR", "tcp://broker:5555");
  const subAddr = envOr("SUB_ADDR", "tcp://pubsub_proxy:5558");

  await sleep(3000);

  const reqSock = new Request();
  await reqSock.connect(reqAddr);

  const subSock = new Subscriber();
  await subSock.connect(subAddr);

  console.log(`[CLIENT:${clientID}] connected_req=${reqAddr}`);
  console.log(`[CLIENT:${clientID}] connected_sub=${subAddr}`);

  const logicalClock = new LogicalClock();

  let logged = false;
  for (let i = 1; i <= 5; i++) {
    const rep = await sendRecv(reqSock, mkRequest("login", clientID, logicalClock, { username }), clientID, logicalClock);
    if (rep["status"] === "ok") {
      logged = true;
      break;
    }
    console.log(`[CLIENT:${clientID}] login retry=${i}`);
    await sleep(500);
  }

  if (!logged) {
    console.log(`[CLIENT:${clientID}] login failed after 5 attempts`);
    process.exit(1);
  }

  const subscriptions = new Set<string>();
  void subscriberLoop(subSock, clientID, subscriptions, logicalClock);

  let repList = await sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock), clientID, logicalClock);
  let channels = channelsFromResponse(repList);

  if (channels.length < 5) {
    const createdChannel = randomChannel(clientID);
    const repCreate = await sendRecv(reqSock, mkRequest("create_channel", clientID, logicalClock, { channel: createdChannel }), clientID, logicalClock);
    if (repCreate["status"] === "ok") {
      channels.push(createdChannel);
    }
  }

  while (subscriptions.size < 3) {
    repList = await sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock), clientID, logicalClock);
    channels = channelsFromResponse(repList);
    if (channels.length === 0) {
      break;
    }
    const candidates = channels.filter(c => !subscriptions.has(c));
    if (candidates.length === 0) {
      break;
    }
    const channel = candidates[Math.floor(Math.random() * candidates.length)];
    subSock.subscribe(channel);
    subscriptions.add(channel);
    console.log(`[CLIENT:${clientID}] SUBSCRIBE channel=${channel}`);
    await sleep(200);
  }

  while (true) {
    repList = await sendRecv(reqSock, mkRequest("list_channels", clientID, logicalClock), clientID, logicalClock);
    channels = channelsFromResponse(repList);
    if (channels.length === 0) {
      await sleep(1000);
      continue;
    }

    const channel = channels[Math.floor(Math.random() * channels.length)];
    for (let i = 0; i < 10; i++) {
      const message = randomMessage();
      await sendRecv(reqSock, mkRequest("publish_message", clientID, logicalClock, { channel, message }), clientID, logicalClock);
      await sleep(1000);
    }
  }
}

main().catch(err => { console.error(err); process.exit(1); });
